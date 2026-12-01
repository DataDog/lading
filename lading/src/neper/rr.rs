//! Shared client/server machinery for neper-style request/response workloads.
//!
//! Provides [`run_client`] and [`run_server`] entry points used by `tcp_rr`
//! and `tcp_crr`. The shared code owns the mio event loops, flow lifecycle,
//! control-port synchronization, and per-thread metrics plumbing; per-variant
//! modules build the [`ClientParams`] / [`ServerParams`] and call in. The
//! `tcp_crr` event loops live in [`crate::neper::crr`].

use std::io::{self, ErrorKind, Read, Write};
use std::net::{self, SocketAddr};
use std::num::NonZeroU32;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};
use tokio::sync::mpsc;
use tracing::{error, info, trace, warn};

use crate::neper::bpf;
use crate::neper::crr::{self, CHURN_LEN, ChurnShape};
use crate::neper::flow::{self, Action, Flow, FlowMap};
use crate::neper::metrics::{self, ThreadMetrics};
use crate::neper::thread;

/// Errors produced by [`run_client`] and [`run_server`].
#[derive(thiserror::Error, Debug)]
pub enum Error {
    /// IO error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Failed to bind a listener.
    #[error("Failed to bind TCP listener to {addr}: {source}")]
    Bind {
        /// Binding address.
        addr: SocketAddr,
        /// Underlying IO error.
        #[source]
        source: Box<std::io::Error>,
    },
    /// A socket setup step failed. Names the operation, since a bare OS
    /// message cannot say which of the setup calls went wrong.
    #[error("Failed to {operation} for {addr}: {source}")]
    Socket {
        /// The operation that failed, for instance "set `SO_REUSEADDR` on
        /// listener socket".
        operation: &'static str,
        /// Address the socket serves.
        addr: SocketAddr,
        /// Underlying IO error.
        #[source]
        source: Box<std::io::Error>,
    },
    /// An event loop setup step failed. Named for the same reason as
    /// [`Error::Socket`]: the OS message alone cannot say which call failed.
    #[error("Failed to {operation} for {addr}: {source}")]
    Poll {
        /// The operation that failed, for instance "register a flow with the
        /// poll registry".
        operation: &'static str,
        /// Address the event loop serves.
        addr: SocketAddr,
        /// Underlying IO error.
        #[source]
        source: Box<std::io::Error>,
    },
    /// A worker thread panicked.
    #[error("Worker thread panicked")]
    ThreadPanicked,
    /// Invalid configuration.
    #[error("invalid config: {0}")]
    Config(String),
    /// The shutdown signal arrived before startup finished. Both halves report
    /// this the same way so a stopped run fails identically on either side.
    #[error("Shutdown before {0}")]
    ShutdownDuringStartup(String),
}

/// Parameters for [`run_client`].
///
/// Flow count is *not* a client parameter - it is owned by the server and
/// communicated to the client over the control connection during startup.
pub(crate) struct ClientParams {
    /// Address of the server's data port.
    pub(crate) data_addr: SocketAddr,
    /// Address of the server's control port.
    pub(crate) control_addr: SocketAddr,
    /// Number of OS threads.
    pub(crate) threads: u16,
    /// Bytes per request.
    pub(crate) request_size: usize,
    /// Bytes per response.
    pub(crate) response_size: usize,
    /// Whether to set `TCP_NODELAY`.
    pub(crate) no_delay: bool,
    /// Which workload to run. Must match the server's.
    pub(crate) mode: ClientMode,
}

/// The workload a client runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClientMode {
    /// `tcp_rr`: hold each flow's connection for the whole run.
    Rr,
    /// `tcp_crr`: reconnect each flow per the server's [`ChurnShape`].
    Crr {
        /// Cap on new connections per second across all threads, or `None`
        /// to reconnect as fast as connections finish.
        connections_per_second: Option<NonZeroU32>,
    },
}

/// Parameters for [`run_server`].
pub(crate) struct ServerParams {
    /// Address to bind the data listener on.
    pub(crate) data_addr: SocketAddr,
    /// Address to bind the control listener on.
    pub(crate) control_addr: SocketAddr,
    /// Number of OS server threads.
    pub(crate) threads: u16,
    /// Total number of TCP flows the client should open. Sent to the client
    /// over the control connection during startup.
    pub(crate) flows: u16,
    /// Bytes to read per request.
    pub(crate) request_size: usize,
    /// Bytes to send per response.
    pub(crate) response_size: usize,
    /// Whether to set `TCP_NODELAY` on accepted connections.
    pub(crate) no_delay: bool,
    /// Listener backlog.
    pub(crate) backlog: i32,
    /// `None` for `tcp_rr`. For `tcp_crr`, how each connection ends; sent to
    /// the client over the control connection during startup.
    pub(crate) churn: Option<ChurnShape>,
}

enum ClientState {
    SendRequest,
    RecvResponse,
}

enum ServerState {
    RecvRequest,
    SendResponse,
}

pub(crate) const LISTENER_TOKEN: Token = Token(0);

/// Control-channel handshake: server writes `flows` to the accepted control
/// connection as a 2-byte big-endian `u16`, followed for `tcp_crr` by the
/// encoded [`ChurnShape`], and closes; client reads to EOF after connecting.
/// Internal protocol - no magic / version byte. The length tells the two
/// workloads apart, so a generator pointed at the other kind of blackhole
/// fails instead of running the wrong workload.
const FLOWS_LEN: usize = 2;
/// Length of a `tcp_crr` handshake.
const CRR_HANDSHAKE_LEN: usize = FLOWS_LEN + CHURN_LEN;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the generator waits for the blackhole's control port to appear.
const CONTROL_CONNECT_TIMEOUT: Duration = Duration::from_secs(300);

/// What the server tells the client during the control handshake.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Handshake {
    /// Total flows the client opens.
    pub(crate) flows: u16,
    /// `None` for `tcp_rr`, the connection lifecycle for `tcp_crr`.
    pub(crate) churn: Option<ChurnShape>,
}

impl Handshake {
    /// Encode for the control connection.
    pub(crate) fn encode(self) -> Vec<u8> {
        let mut bytes = self.flows.to_be_bytes().to_vec();
        if let Some(churn) = self.churn {
            bytes.extend_from_slice(&churn.encode());
        }
        bytes
    }

    /// Decode everything the server wrote before closing. Returns `None` for
    /// a length neither workload sends or an invalid [`ChurnShape`].
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        match *bytes {
            [f0, f1] => Some(Self {
                flows: u16::from_be_bytes([f0, f1]),
                churn: None,
            }),
            [f0, f1, c0, c1, c2, c3, c4, c5] => Some(Self {
                flows: u16::from_be_bytes([f0, f1]),
                churn: Some(ChurnShape::decode([c0, c1, c2, c3, c4, c5])?),
            }),
            _ => None,
        }
    }
}

/// Handle to a worker or metrics OS thread. Threads report fatal errors by
/// returning them; [`join_workers`] surfaces the first one.
type WorkerHandle = JoinHandle<Result<(), Error>>;

/// Join every handle, then report the first failure.
///
/// All handles are joined before returning, so no thread is left detached
/// even when an earlier one failed. A panic takes precedence over a returned
/// error because it means the thread's state is unknown.
fn join_workers(handles: Vec<WorkerHandle>) -> Result<(), Error> {
    let results = thread::join_all(handles).map_err(|()| Error::ThreadPanicked)?;
    for result in results {
        result?;
    }
    Ok(())
}

/// Signal shutdown, join every handle, and return `err`.
///
/// Used on error paths so a failure in the async task never leaves worker
/// threads detached. `err` is the root cause and is what gets returned; any
/// error surfaced while unwinding is logged instead, since it is almost
/// always a consequence of the first.
fn shutdown_and_join(err: Error, shutdown_flag: &AtomicBool, handles: Vec<WorkerHandle>) -> Error {
    shutdown_flag.store(true, Relaxed);
    if let Err(join_err) = join_workers(handles) {
        warn!("worker error while shutting down after \"{err}\": {join_err}");
    }
    err
}

/// Wait for either the shutdown signal or the first worker failure.
///
/// Without the failure arm a worker that dies mid-run goes unnoticed until the
/// join after `shutdown` fires, so an experiment that generates no load still
/// burns its full duration before reporting the error. The channel only wakes
/// this task; the error itself still travels back through the `JoinHandle`, so
/// [`join_workers`] remains the single source of truth for what went wrong.
async fn wait_for_shutdown_or_failure(
    shutdown: lading_signal::Watcher,
    fail_rx: &mut mpsc::UnboundedReceiver<()>,
) {
    tokio::select! {
        () = shutdown.recv() => info!("shutdown signal received"),
        msg = fail_rx.recv() => {
            if msg.is_some() {
                error!("worker thread reported a fatal error, aborting run");
            } else {
                error!("all worker threads exited early, aborting run");
            }
        },
    }
}

/// Run the neper-style client (generator side).
///
/// Connects `flows` TCP flows distributed across `threads` OS threads, then
/// runs a request/response loop on each until `shutdown` fires.
///
/// `thread_prefix` is used to name OS threads (`{prefix}-metrics`,
/// `{prefix}-client-{i}`) so multiple variants can coexist in `top -H`.
///
/// # Errors
///
/// Returns an error if configuration is invalid, the blackhole control port is
/// never reachable, shutdown arrives before startup finishes, or a worker
/// thread reports a fatal error or panics.
pub(crate) async fn run_client(
    params: ClientParams,
    metric_labels: Vec<(String, String)>,
    shutdown: lading_signal::Watcher,
    thread_prefix: &'static str,
) -> Result<(), Error> {
    let shutdown_flag = thread::new_shutdown_flag();
    {
        let flag = Arc::clone(&shutdown_flag);
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            shutdown.recv().await;
            flag.store(true, Relaxed);
        });
    }

    let handshake = wait_for_blackhole(params.control_addr, &shutdown_flag)?;
    let flows = handshake.flows;
    let workload = ClientWorkload::resolve(&params, handshake)?;

    if params.threads > flows {
        return Err(Error::Config(format!(
            "threads ({}) must be <= flows received from blackhole ({flows})",
            params.threads
        )));
    }

    let flow_dist = thread::distribute_flows(flows, params.threads);

    let thread_metrics: Arc<[ThreadMetrics]> =
        (0..params.threads).map(|_| ThreadMetrics::new()).collect();

    // The metrics handle goes in first so every later error path joins it
    // along with the workers.
    let mut worker_handles: Vec<WorkerHandle> = Vec::with_capacity(params.threads as usize + 1);
    worker_handles.push({
        let tm = Arc::clone(&thread_metrics);
        let labels = metric_labels.clone();
        let flag = Arc::clone(&shutdown_flag);
        thread::spawn_named(&format!("{thread_prefix}-metrics"), move || {
            metrics::run_metrics_thread(&tm, &labels, &flag);
            Ok(())
        })?
    });

    // Workers announce a fatal error here so the run can be aborted promptly
    // rather than at the join below.
    let (fail_tx, mut fail_rx) = mpsc::unbounded_channel::<()>();

    let data_addr = params.data_addr;
    let request_size = params.request_size;
    let response_size = params.response_size;
    let no_delay = params.no_delay;
    for i in 0..params.threads {
        let thread_flows = flow_dist[i as usize];
        let flag = Arc::clone(&shutdown_flag);
        let tm = Arc::clone(&thread_metrics);
        let fail = fail_tx.clone();
        let workload = workload.clone();
        let spawned = thread::spawn_named(&format!("{thread_prefix}-client-{i}"), move || {
            let result = match workload {
                ClientWorkload::Rr => client_thread_main(
                    data_addr,
                    thread_flows,
                    request_size,
                    response_size,
                    no_delay,
                    &flag,
                    &tm[i as usize],
                ),
                ClientWorkload::Crr { shape, rates } => crr::client_thread_main(
                    &crr::ClientArgs {
                        addr: data_addr,
                        flows: thread_flows,
                        request_size,
                        response_size,
                        no_delay,
                        shape,
                        connections_per_second: rates.map(|r| r[i as usize]),
                    },
                    &flag,
                    &tm[i as usize],
                ),
            };
            if let Err(ref e) = result {
                error!("client thread {i} failed: {e}");
                // Best effort: a closed receiver means the async side is
                // already joining, which surfaces this error anyway.
                let _ = fail.send(());
            }
            result
        });
        match spawned {
            Ok(handle) => worker_handles.push(handle),
            Err(e) => {
                return Err(shutdown_and_join(
                    Error::Io(e),
                    &shutdown_flag,
                    worker_handles,
                ));
            }
        }
    }

    // Drop our own copy so fail_rx reports None once every worker is gone.
    drop(fail_tx);

    wait_for_shutdown_or_failure(shutdown, &mut fail_rx).await;
    shutdown_flag.store(true, Relaxed);

    join_workers(worker_handles)?;

    Ok(())
}

/// What a client thread runs, settled once the handshake is in.
#[derive(Clone)]
enum ClientWorkload {
    Rr,
    Crr {
        shape: ChurnShape,
        /// Per-thread connection rates, indexed by thread.
        rates: Option<Vec<NonZeroU32>>,
    },
}

impl ClientWorkload {
    /// Combine the client's configured mode with what the server sent.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the client and server run different
    /// workloads, or if `connections_per_second` is below the thread count.
    fn resolve(params: &ClientParams, handshake: Handshake) -> Result<Self, Error> {
        match (params.mode, handshake.churn) {
            (ClientMode::Rr, None) => Ok(Self::Rr),
            (
                ClientMode::Crr {
                    connections_per_second,
                },
                Some(shape),
            ) => Ok(Self::Crr {
                shape,
                rates: connections_per_second
                    .map(|total| crr::distribute_rate(total, params.threads))
                    .transpose()?,
            }),
            (mode, churn) => Err(Error::Config(format!(
                "generator runs {} but the blackhole at {} runs {}",
                if mode == ClientMode::Rr {
                    "tcp_rr"
                } else {
                    "tcp_crr"
                },
                params.control_addr,
                if churn.is_none() { "tcp_rr" } else { "tcp_crr" },
            ))),
        }
    }
}

/// Wait for the blackhole to be ready by connecting to its control port, then
/// read the [`Handshake`] over that connection.
///
/// Retries the whole handshake, not the connect alone, until the blackhole
/// appears. Gives up after five minutes or as soon as shutdown fires.
///
/// # Errors
///
/// Returns [`Error::ShutdownDuringStartup`] if shutdown fires first,
/// [`Error::Config`] if the blackhole sends a handshake this version cannot
/// read, or [`Error::Io`] if the handshake does not complete before the
/// deadline.
fn wait_for_blackhole(
    control_addr: SocketAddr,
    shutdown_flag: &AtomicBool,
) -> Result<Handshake, Error> {
    info!("waiting for blackhole control port at {control_addr}");
    let deadline = Instant::now() + CONTROL_CONNECT_TIMEOUT;
    loop {
        if shutdown_flag.load(Relaxed) {
            return Err(Error::ShutdownDuringStartup(format!(
                "blackhole control port {control_addr} became reachable"
            )));
        }
        match try_control_handshake(control_addr) {
            Ok(bytes) => {
                let Some(handshake) = Handshake::decode(&bytes) else {
                    return Err(Error::Config(format!(
                        "unrecognized {}-byte control handshake from blackhole at {control_addr}",
                        bytes.len()
                    )));
                };
                info!("blackhole ready, {} flows to open", handshake.flows);
                return Ok(handshake);
            }
            Err(e) => {
                if Instant::now() >= deadline {
                    return Err(Error::Io(io::Error::new(
                        ErrorKind::TimedOut,
                        format!(
                            "control handshake with blackhole at {control_addr} did not complete within {}s: {e}",
                            CONTROL_CONNECT_TIMEOUT.as_secs()
                        ),
                    )));
                }
                trace!("control handshake attempt failed: {e}");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// Make one attempt at the control handshake: connect to the blackhole, then
/// read what it writes up to its close.
///
/// Connect, timeout and read failures are all transient during startup, so
/// they share one return type and the caller retries every one of them until
/// its deadline. A peer that accepts and then resets before writing the two
/// bytes is the case that matters: the blackhole drops its control listener
/// once any peer completes the handshake, which resets connections still
/// queued behind it.
///
/// # Errors
///
/// Returns the underlying `io::Error` from `connect`, `set_read_timeout` or
/// `read`, or `UnexpectedEof` if the blackhole closed without writing.
fn try_control_handshake(control_addr: SocketAddr) -> io::Result<Vec<u8>> {
    let conn = net::TcpStream::connect(control_addr)?;
    conn.set_read_timeout(Some(HANDSHAKE_TIMEOUT))?;
    let mut bytes = Vec::with_capacity(CRR_HANDSHAKE_LEN);
    // One byte past the longest handshake, so an oversized one fails to
    // decode instead of being truncated into a valid one.
    conn.take(CRR_HANDSHAKE_LEN as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.is_empty() {
        return Err(io::Error::new(
            ErrorKind::UnexpectedEof,
            "blackhole closed the control connection without a handshake",
        ));
    }
    Ok(bytes)
}

fn client_thread_main(
    addr: SocketAddr,
    num_flows: u16,
    request_size: usize,
    response_size: usize,
    no_delay: bool,
    shutdown_flag: &AtomicBool,
    metrics: &ThreadMetrics,
) -> Result<(), Error> {
    let mut poll = Poll::new().map_err(poll_err("create the mio Poll", addr))?;
    let mut events = Events::with_capacity(num_flows as usize);
    let request_buf = vec![0u8; request_size];
    let mut response_buf = vec![0u8; response_size];
    let mut flows: FlowMap<ClientState> = FlowMap::new();
    let mut next_token: usize = 0;

    for _ in 0..num_flows {
        match net::TcpStream::connect(addr) {
            Ok(std_stream) => {
                let _ = std_stream.set_nodelay(no_delay);
                std_stream
                    .set_nonblocking(true)
                    .map_err(socket_err("set O_NONBLOCK on flow socket", addr))?;
                let mut stream = TcpStream::from_std(std_stream);
                let token = Token(next_token);
                next_token += 1;
                poll.registry()
                    .register(&mut stream, token, Interest::WRITABLE)
                    .map_err(poll_err("register a flow with the poll registry", addr))?;
                flows.insert(Flow {
                    stream,
                    token,
                    state: ClientState::SendRequest,
                    xfer: request_size,
                });
            }
            Err(e) => {
                trace!("connection to {addr} failed: {e}");
                metrics.connections_failed.add(1);
            }
        }
    }

    loop {
        let _ = poll.poll(&mut events, Some(Duration::from_millis(100)));
        if shutdown_flag.load(Relaxed) {
            break;
        }
        for event in &events {
            let token = event.token();
            let Some(fl) = flows.get_mut(token) else {
                continue;
            };
            let action = handle_client_event(fl, &request_buf, &mut response_buf, metrics);
            flow::apply_action(action, token, &mut flows, poll.registry())?;
        }
    }

    Ok(())
}

fn handle_client_event(
    flow: &mut Flow<ClientState>,
    request_buf: &[u8],
    response_buf: &mut [u8],
    metrics: &ThreadMetrics,
) -> Action {
    match flow.state {
        ClientState::SendRequest => {
            let offset = request_buf.len() - flow.xfer;
            match flow.stream.write(&request_buf[offset..]) {
                Ok(n) => {
                    flow.xfer -= n;
                    if flow.xfer == 0 {
                        flow.xfer = response_buf.len();
                        flow.state = ClientState::RecvResponse;
                        metrics.requests_sent.add(1);
                        metrics.bytes_written.add(request_buf.len() as u64);
                        Action::Reregister(Interest::READABLE)
                    } else {
                        Action::Continue
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => Action::Continue,
                Err(e) => {
                    trace!("write error: {e}");
                    Action::Remove
                }
            }
        }
        ClientState::RecvResponse => {
            let offset = response_buf.len() - flow.xfer;
            match flow.stream.read(&mut response_buf[offset..]) {
                Ok(0) => Action::Remove,
                Ok(n) => {
                    flow.xfer -= n;
                    if flow.xfer == 0 {
                        flow.xfer = request_buf.len();
                        flow.state = ClientState::SendRequest;
                        metrics.responses_received.add(1);
                        metrics.bytes_read.add(response_buf.len() as u64);
                        Action::Reregister(Interest::WRITABLE)
                    } else {
                        Action::Continue
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => Action::Continue,
                Err(e) => {
                    trace!("read error: {e}");
                    Action::Remove
                }
            }
        }
    }
}

/// Run the neper-style server (blackhole side).
///
/// Binds a data listener (with `SO_REUSEPORT` + reuseport eBPF when
/// `threads > 1`), then accepts and services request/response flows until
/// `shutdown` fires.
///
/// `thread_prefix` is used to name OS threads (`{prefix}-bh-metrics`,
/// `{prefix}-server-{i}`).
///
/// # Errors
///
/// Returns an error if binding fails, if shutdown arrives before the generator
/// connects, if a worker thread reports a fatal error, or if a worker thread
/// panics.
pub(crate) async fn run_server(
    params: ServerParams,
    metric_labels: Vec<(String, String)>,
    shutdown: lading_signal::Watcher,
    thread_prefix: &'static str,
) -> Result<(), Error> {
    let shutdown_flag = thread::new_shutdown_flag();
    let num_threads = params.threads;

    let thread_metrics: Arc<[ThreadMetrics]> =
        (0..num_threads).map(|_| ThreadMetrics::new()).collect();

    // Workers announce a fatal error here so the run can be aborted promptly
    // rather than at the join below.
    let (fail_tx, mut fail_rx) = mpsc::unbounded_channel::<()>();

    // Listeners first: until they are up there is nothing to report on, and
    // nothing to unwind if binding fails.
    let mut handles = prepare_data_listeners(
        &params,
        &shutdown_flag,
        &thread_metrics,
        &fail_tx,
        thread_prefix,
    )
    .await?;
    // Drop our own copy so fail_rx reports None once every worker is gone.
    drop(fail_tx);

    let metrics_spawn = {
        let tm = Arc::clone(&thread_metrics);
        let labels = metric_labels.clone();
        let flag = Arc::clone(&shutdown_flag);
        thread::spawn_named(&format!("{thread_prefix}-bh-metrics"), move || {
            metrics::run_metrics_thread(&tm, &labels, &flag);
            Ok(())
        })
    };
    match metrics_spawn {
        Ok(handle) => handles.push(handle),
        Err(e) => return Err(shutdown_and_join(Error::Io(e), &shutdown_flag, handles)),
    }

    // All data listeners are up. Open control port so the generator can
    // connect and know we're ready. From here on the workers are running, so
    // every error path has to signal and join them before returning.
    let control_addr = params.control_addr;
    let control_listener = match net::TcpListener::bind(control_addr) {
        Ok(listener) => listener,
        Err(source) => {
            let err = Error::Bind {
                addr: control_addr,
                source: Box::new(source),
            };
            return Err(shutdown_and_join(err, &shutdown_flag, handles));
        }
    };
    if let Err(e) = control_listener.set_nonblocking(true) {
        return Err(shutdown_and_join(Error::Io(e), &shutdown_flag, handles));
    }
    info!("control port listening on {control_addr}, waiting for generator");

    let flag = Arc::clone(&shutdown_flag);
    let shutdown_clone = shutdown.clone();
    tokio::spawn(async move {
        shutdown_clone.recv().await;
        flag.store(true, Relaxed);
    });

    let handshake = Handshake {
        flows: params.flows,
        churn: params.churn,
    };
    if let Err(e) =
        wait_for_generator(&control_listener, control_addr, handshake, &shutdown_flag).await
    {
        return Err(shutdown_and_join(e, &shutdown_flag, handles));
    }
    drop(control_listener);

    wait_for_shutdown_or_failure(shutdown, &mut fail_rx).await;
    shutdown_flag.store(true, Relaxed);

    join_workers(handles)?;

    Ok(())
}

/// Spawn the data-listener worker threads and wait until every one has bound
/// its listener.
///
/// Thread 0's listener is built here, before any worker starts, so the
/// reuseport eBPF program is attached to the group before any other thread
/// calls `bind()`. That removes the need for a cross-thread BPF barrier - if
/// bind fails or panics it propagates as an error directly from this task.
///
/// # Errors
///
/// Returns [`Error::ThreadPanicked`] if a worker dies before signalling
/// ready. The remaining workers are signalled and joined before returning.
async fn prepare_data_listeners(
    params: &ServerParams,
    shutdown_flag: &thread::ShutdownFlag,
    thread_metrics: &Arc<[ThreadMetrics]>,
    fail_tx: &mpsc::UnboundedSender<()>,
    thread_prefix: &'static str,
) -> Result<Vec<WorkerHandle>, Error> {
    let num_threads = params.threads;
    let binding_addr = params.data_addr;
    let flows = params.flows;

    let mut thread0_listener = if num_threads > 1 {
        Some(create_listener(
            0,
            num_threads,
            binding_addr,
            params.backlog,
        )?)
    } else {
        None
    };

    // Each thread sends a ready signal via this channel after binding. If a
    // thread panics before signaling, its sender drops; once all senders are
    // gone, recv() returns None and we detect the failure instead of hanging
    // forever.
    let (ready_tx, mut ready_rx) = mpsc::unbounded_channel::<()>();

    let mut handles = Vec::with_capacity(num_threads as usize);
    for i in 0..num_threads {
        let request_size = params.request_size;
        let response_size = params.response_size;
        let no_delay = params.no_delay;
        let backlog = params.backlog;
        let churn = params.churn;
        let flag = Arc::clone(shutdown_flag);
        let tm = Arc::clone(thread_metrics);
        let prebuilt = if i == 0 {
            thread0_listener.take()
        } else {
            None
        };
        let tx = ready_tx.clone();
        let fail = fail_tx.clone();
        let spawned = thread::spawn_named(&format!("{thread_prefix}-server-{i}"), move || {
            let result = server_thread_main(
                i,
                num_threads,
                binding_addr,
                prebuilt,
                backlog,
                flows,
                request_size,
                response_size,
                no_delay,
                churn,
                &flag,
                &tm[i as usize],
                tx,
            );
            if let Err(ref e) = result {
                error!("server thread {i} failed: {e}");
                // Best effort: a closed receiver means the async side is
                // already joining, which surfaces this error anyway.
                let _ = fail.send(());
            }
            result
        });
        match spawned {
            Ok(handle) => handles.push(handle),
            Err(e) => {
                drop(ready_tx);
                return Err(shutdown_and_join(Error::Io(e), shutdown_flag, handles));
            }
        }
    }
    // Drop our own copy so the channel closes when all worker threads exit.
    drop(ready_tx);

    // Wait for each thread to signal ready. A sender that drops without
    // signaling means its thread exited early, so recv() returns None instead
    // of hanging. Joining then recovers why it exited.
    for _ in 0..num_threads {
        if ready_rx.recv().await.is_none() {
            shutdown_flag.store(true, Relaxed);
            join_workers(handles)?;
            return Err(Error::ThreadPanicked);
        }
    }

    Ok(handles)
}

/// Wait for the generator to connect to the control port, then hand it the
/// [`Handshake`] over that connection.
///
/// # Errors
///
/// Returns [`Error::ShutdownDuringStartup`] if shutdown fires before any
/// generator connects, matching how the client reports the same event. Also
/// returns an error if the handshake write fails or `accept` fails for a
/// reason other than `WouldBlock`.
async fn wait_for_generator(
    control_listener: &net::TcpListener,
    control_addr: SocketAddr,
    handshake: Handshake,
    shutdown_flag: &AtomicBool,
) -> Result<(), Error> {
    let handshake_bytes = handshake.encode();
    loop {
        if shutdown_flag.load(Relaxed) {
            return Err(Error::ShutdownDuringStartup(
                "the generator connected to the control port".to_string(),
            ));
        }
        match control_listener.accept() {
            Ok((mut conn, peer)) => {
                // accept(2) on Linux returns a blocking socket regardless of
                // the listener's O_NONBLOCK; a small write_timeout guards
                // against a generator that connects but never reads.
                conn.set_write_timeout(Some(HANDSHAKE_TIMEOUT))?;
                conn.write_all(&handshake_bytes)?;
                info!("generator connected from {peer}, sent {handshake:?}, data threads running");
                return Ok(());
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => {
                return Err(Error::Bind {
                    addr: control_addr,
                    source: Box::new(e),
                });
            }
        }
    }
}

/// Build a `map_err` closure that names the failed socket operation.
fn socket_err(operation: &'static str, addr: SocketAddr) -> impl Fn(io::Error) -> Error {
    move |source| Error::Socket {
        operation,
        addr,
        source: Box::new(source),
    }
}

/// Build a `map_err` closure that names the failed event loop operation.
pub(crate) fn poll_err(operation: &'static str, addr: SocketAddr) -> impl Fn(io::Error) -> Error {
    move |source| Error::Poll {
        operation,
        addr,
        source: Box::new(source),
    }
}

/// Create a listener socket. When `num_threads` > 1, sets `SO_REUSEPORT`
/// and (for thread 0) attaches the reuseport eBPF program.
///
/// # Errors
///
/// Returns [`Error::Bind`] if `binding_addr` cannot be bound, or
/// [`Error::Socket`] if socket creation, any socket option, or `listen`
/// fails. The [`Error::Socket`] message names the operation.
fn create_listener(
    thread_index: u16,
    num_threads: u16,
    binding_addr: SocketAddr,
    backlog: i32,
) -> Result<net::TcpListener, Error> {
    let domain = if binding_addr.is_ipv4() {
        socket2::Domain::IPV4
    } else {
        socket2::Domain::IPV6
    };
    let socket = socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP))
        .map_err(socket_err("create listener socket", binding_addr))?;
    socket.set_nonblocking(true).map_err(socket_err(
        "set O_NONBLOCK on listener socket",
        binding_addr,
    ))?;
    socket.set_cloexec(true).map_err(socket_err(
        "set FD_CLOEXEC on listener socket",
        binding_addr,
    ))?;
    socket.set_reuse_address(true).map_err(socket_err(
        "set SO_REUSEADDR on listener socket",
        binding_addr,
    ))?;

    if num_threads > 1 {
        socket.set_reuse_port(true).map_err(socket_err(
            "set SO_REUSEPORT on listener socket",
            binding_addr,
        ))?;

        if thread_index == 0 {
            match bpf::load_reuseport_ebpf(u32::from(num_threads)) {
                Ok(prog) => {
                    if let Err(e) = bpf::attach_reuseport_ebpf(socket.as_raw_fd(), &prog) {
                        warn!("failed to attach reuseport eBPF: {e}, falling back to kernel hash");
                    }
                }
                Err(e) => {
                    warn!("failed to load reuseport eBPF: {e}, falling back to kernel hash");
                }
            }
        }
    }

    socket
        .bind(&binding_addr.into())
        .map_err(|source| Error::Bind {
            addr: binding_addr,
            source: Box::new(source),
        })?;
    socket
        .listen(backlog)
        .map_err(socket_err("listen on listener socket", binding_addr))?;

    Ok(socket.into())
}

#[allow(clippy::too_many_arguments)]
fn server_thread_main(
    thread_index: u16,
    num_threads: u16,
    binding_addr: SocketAddr,
    prebuilt_listener: Option<net::TcpListener>,
    backlog: i32,
    num_flows: u16,
    request_size: usize,
    response_size: usize,
    no_delay: bool,
    churn: Option<ChurnShape>,
    shutdown_flag: &AtomicBool,
    metrics: &ThreadMetrics,
    ready_tx: mpsc::UnboundedSender<()>,
) -> Result<(), Error> {
    // Thread 0 uses the pre-built listener (with BPF already attached); others
    // bind their own sockets that join the existing reuseport group.
    let std_listener = match prebuilt_listener {
        Some(listener) => listener,
        None => create_listener(thread_index, num_threads, binding_addr, backlog)?,
    };

    let mut listener = TcpListener::from_std(std_listener);
    let mut poll = Poll::new().map_err(poll_err("create the mio Poll", binding_addr))?;
    // Worst case under SO_REUSEPORT: every flow lands on this thread, so size
    // for the total flow count plus the listener token.
    let mut events = Events::with_capacity(num_flows as usize + 1);

    poll.registry()
        .register(&mut listener, LISTENER_TOKEN, Interest::READABLE)
        .map_err(poll_err(
            "register the listener with the poll registry",
            binding_addr,
        ))?;

    // Signal that this thread's listener is bound and ready. If this send
    // fails the receiver has gone away (blackhole is shutting down).
    let _ = ready_tx.send(());
    drop(ready_tx);

    if let Some(shape) = churn {
        let args = crr::ServerArgs {
            binding_addr,
            request_size,
            response_size,
            no_delay,
            shape,
        };
        return crr::server_loop(
            &mut listener,
            &mut poll,
            &mut events,
            &args,
            shutdown_flag,
            metrics,
        );
    }

    let mut request_buf = vec![0u8; request_size];
    let response_buf = vec![0u8; response_size];
    let mut flows: FlowMap<ServerState> = FlowMap::new();
    let mut next_token: usize = 1;

    loop {
        let _ = poll.poll(&mut events, Some(Duration::from_millis(100)));
        if shutdown_flag.load(Relaxed) {
            break;
        }

        let mut attempts = 0;
        for event in &events {
            if event.token() == LISTENER_TOKEN {
                loop {
                    match listener.accept() {
                        Ok((stream, _addr)) => {
                            set_nodelay_mio(&stream, no_delay);
                            let token = Token(next_token);
                            next_token += 1;
                            let mut mio_stream = stream;
                            poll.registry()
                                .register(&mut mio_stream, token, Interest::READABLE)
                                .map_err(poll_err(
                                    "register a flow with the poll registry",
                                    binding_addr,
                                ))?;
                            flows.insert(Flow {
                                stream: mio_stream,
                                token,
                                state: ServerState::RecvRequest,
                                xfer: request_size,
                            });
                            metrics.connections_accepted.add(1);
                        }
                        Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(e) => {
                            if attempts > 2 {
                                break;
                            }
                            warn!("accept error: {e}");
                            attempts += 1;
                            std::thread::sleep(Duration::from_millis(1000));
                        }
                    }
                }
            } else {
                let token = event.token();
                let Some(fl) = flows.get_mut(token) else {
                    continue;
                };
                let action = handle_server_event(fl, &mut request_buf, &response_buf, metrics);
                flow::apply_action(action, token, &mut flows, poll.registry())?;
            }
        }
    }

    Ok(())
}

/// Set `TCP_NODELAY` on a mio [`TcpStream`] via a borrowed `socket2::SockRef`.
fn set_nodelay_mio(stream: &TcpStream, no_delay: bool) {
    let sock = socket2::SockRef::from(stream);
    if let Err(e) = sock.set_tcp_nodelay(no_delay) {
        trace!("failed to set TCP_NODELAY: {e}");
    }
}

fn handle_server_event(
    flow: &mut Flow<ServerState>,
    request_buf: &mut [u8],
    response_buf: &[u8],
    metrics: &ThreadMetrics,
) -> Action {
    match flow.state {
        ServerState::RecvRequest => {
            let offset = request_buf.len() - flow.xfer;
            match flow.stream.read(&mut request_buf[offset..]) {
                Ok(0) => Action::Remove,
                Ok(n) => {
                    flow.xfer -= n;
                    if flow.xfer == 0 {
                        flow.xfer = response_buf.len();
                        flow.state = ServerState::SendResponse;
                        metrics.requests_received.add(1);
                        metrics.bytes_received.add(request_buf.len() as u64);
                        Action::Reregister(Interest::WRITABLE)
                    } else {
                        Action::Continue
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => Action::Continue,
                Err(e) => {
                    trace!("read error: {e}");
                    Action::Remove
                }
            }
        }
        ServerState::SendResponse => {
            let offset = response_buf.len() - flow.xfer;
            match flow.stream.write(&response_buf[offset..]) {
                Ok(n) => {
                    flow.xfer -= n;
                    if flow.xfer == 0 {
                        flow.xfer = request_buf.len();
                        flow.state = ServerState::RecvRequest;
                        metrics.responses_sent.add(1);
                        metrics.bytes_written.add(response_buf.len() as u64);
                        Action::Reregister(Interest::READABLE)
                    } else {
                        Action::Continue
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => Action::Continue,
                Err(e) => {
                    trace!("write error: {e}");
                    Action::Remove
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use proptest::prelude::*;

    use super::*;
    use crate::blackhole::tcp_crr::Closer;

    fn arb_handshake() -> impl Strategy<Value = Handshake> {
        let churn = (
            1u32..,
            prop_oneof![Just(Closer::Client), Just(Closer::Server)],
            any::<bool>(),
        )
            .prop_map(|(r, closer, reset_on_close)| ChurnShape {
                requests_per_connection: NonZeroU32::new(r).unwrap(),
                closer,
                reset_on_close,
            });
        (any::<u16>(), proptest::option::of(churn))
            .prop_map(|(flows, churn)| Handshake { flows, churn })
    }

    proptest! {
        /// For all handshakes h: decode(encode(h)) == Some(h)
        ///
        /// The client reads back exactly the flow count and lifecycle the
        /// server sent, for both workloads.
        #[test]
        fn handshake_round_trips(handshake in arb_handshake()) {
            prop_assert_eq!(Handshake::decode(&handshake.encode()), Some(handshake));
        }

        /// For all byte strings b with len(b) not in {2, 8}: decode(b) == None
        ///
        /// A handshake of any other length, including a truncated or
        /// oversized one, is rejected rather than misread.
        #[test]
        fn handshake_rejects_other_lengths(bytes in proptest::collection::vec(any::<u8>(), 0..32)) {
            prop_assume!(bytes.len() != FLOWS_LEN && bytes.len() != CRR_HANDSHAKE_LEN);
            prop_assert_eq!(Handshake::decode(&bytes), None);
        }
    }
}
