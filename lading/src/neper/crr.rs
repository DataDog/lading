//! Connect/request/response/close event loops for `tcp_crr`.
//!
//! Each flow is a slot that repeatedly opens a TCP connection, runs
//! `requests_per_connection` request/response exchanges on it, closes it and
//! opens the next one. Unlike `tcp_rr`, which holds its connections for the
//! whole run, this exercises the connection lifecycle itself: connect, accept,
//! close, `TIME_WAIT` and port allocation.
//!
//! The server owns the lifecycle ([`ChurnShape`]) and sends it to the client
//! during the control handshake, so the two sides cannot disagree about which
//! of them closes. Startup, threads, listeners and metrics are shared with
//! `tcp_rr` and live in [`crate::neper::rr`].

use std::cmp::{self, Reverse};
use std::collections::BinaryHeap;
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};
use tracing::{trace, warn};

use crate::blackhole::tcp_crr::Closer;
use crate::neper::flow::{self, Action, Flow, FlowMap};
use crate::neper::metrics::{ConnError, ThreadMetrics};
use crate::neper::rr::{Error, LISTENER_TOKEN, poll_err};

/// Encoded length of a [`ChurnShape`] in the control handshake.
pub(crate) const CHURN_LEN: usize = 6;

/// Longest time a client thread sleeps in `poll` when nothing is due.
const MAX_POLL_WAIT: Duration = Duration::from_millis(100);

/// How long a client slot waits before reconnecting after a failed
/// connection. Without it a refused or port-exhausted connect would spin, and
/// each failed connect under port exhaustion scans the whole ephemeral range.
const RETRY_BACKOFF: Duration = Duration::from_millis(10);

/// The most opens a [`Pacer`] lets a thread catch up on after falling behind,
/// expressed as time. `poll` sleeps in whole milliseconds, so the pacer must
/// allow at least that much lag or rates above 1000 per second per thread
/// would be unreachable.
const PACER_MAX_LAG: Duration = Duration::from_millis(10);

/// How a `tcp_crr` connection ends. Owned by the server and sent to the client
/// during the control handshake.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ChurnShape {
    /// Request/response exchanges per connection.
    pub(crate) requests_per_connection: NonZeroU32,
    /// Which side closes first, and so which side holds `TIME_WAIT`.
    pub(crate) closer: Closer,
    /// Whether the closing side sends RST (`SO_LINGER` of zero) instead of FIN.
    pub(crate) reset_on_close: bool,
}

impl ChurnShape {
    /// Encode as requests per connection (big-endian `u32`), closer (0 client,
    /// 1 server) and reset flag (0 or 1).
    pub(crate) fn encode(self) -> [u8; CHURN_LEN] {
        let [r0, r1, r2, r3] = self.requests_per_connection.get().to_be_bytes();
        let closer = match self.closer {
            Closer::Client => 0,
            Closer::Server => 1,
        };
        [r0, r1, r2, r3, closer, u8::from(self.reset_on_close)]
    }

    /// Decode bytes written by [`ChurnShape::encode`]. Returns `None` for a
    /// zero request count or an unknown closer or flag value.
    pub(crate) fn decode(bytes: [u8; CHURN_LEN]) -> Option<Self> {
        let [r0, r1, r2, r3, closer, reset] = bytes;
        let requests_per_connection = NonZeroU32::new(u32::from_be_bytes([r0, r1, r2, r3]))?;
        let closer = match closer {
            0 => Closer::Client,
            1 => Closer::Server,
            _ => return None,
        };
        let reset_on_close = match reset {
            0 => false,
            1 => true,
            _ => return None,
        };
        Some(Self {
            requests_per_connection,
            closer,
            reset_on_close,
        })
    }
}

/// Paces connection opens on one thread to a fixed rate.
///
/// Permits fall due every `interval`. A thread that falls behind may catch up
/// on at most `max_lag` worth of permits, so a stall does not turn into a
/// burst.
#[derive(Debug)]
pub(crate) struct Pacer {
    interval: Duration,
    max_lag: Duration,
    next: Instant,
}

impl Pacer {
    /// Create a pacer issuing `per_second` permits per second, the first due
    /// at `start`.
    pub(crate) fn new(per_second: NonZeroU32, start: Instant) -> Self {
        let interval = Duration::from_nanos(1_000_000_000 / u64::from(per_second.get()))
            .max(Duration::from_nanos(1));
        Self {
            interval,
            max_lag: interval.max(PACER_MAX_LAG),
            next: start,
        }
    }

    /// Take a permit at `now`, or return when the next one falls due.
    ///
    /// # Errors
    ///
    /// Returns the instant the next permit is due if none is due at `now`.
    pub(crate) fn try_acquire(&mut self, now: Instant) -> Result<(), Instant> {
        if now < self.next {
            return Err(self.next);
        }
        let floor = now.checked_sub(self.max_lag).unwrap_or(now);
        self.next = cmp::max(self.next, floor) + self.interval;
        Ok(())
    }
}

/// Split `total` connections per second across `num_threads` threads. Entry
/// `i` is thread `i`'s share; the remainder goes to the first threads.
///
/// # Errors
///
/// Returns [`Error::Config`] if `total < num_threads`, since a thread with a
/// zero share would never connect.
pub(crate) fn distribute_rate(
    total: NonZeroU32,
    num_threads: u16,
) -> Result<Vec<NonZeroU32>, Error> {
    let threads = u32::from(num_threads);
    let base = total.get() / threads.max(1);
    let remainder = total.get() % threads.max(1);
    (0..threads)
        .map(|i| {
            NonZeroU32::new(base + u32::from(i < remainder)).ok_or_else(|| {
                Error::Config(format!(
                    "connections_per_second ({total}) must be >= threads ({num_threads})"
                ))
            })
        })
        .collect()
}

/// What the event loop does with a flow after an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// Keep the flow and its registration.
    Continue,
    /// Keep the flow with a new interest set.
    Reregister(Interest),
    /// The connection finished its exchanges and closed. `reset` is true when
    /// the close was an RST, sent or received.
    Closed { reset: bool },
    /// The connection failed.
    Failed(ConnError),
}

/// Count a finished connection and return the [`Action`] that removes it.
fn finish(step: Step, metrics: &ThreadMetrics) -> Action {
    match step {
        Step::Continue => Action::Continue,
        Step::Reregister(interest) => Action::Reregister(interest),
        Step::Closed { reset } => {
            metrics.connections_closed.add(1);
            if reset {
                metrics.connections_closed_reset.add(1);
            }
            Action::Remove
        }
        Step::Failed(kind) => {
            metrics.record_error(kind);
            Action::Remove
        }
    }
}

/// Make the next close of `stream` send RST instead of FIN.
fn set_reset_on_close(stream: &TcpStream) {
    if let Err(e) = socket2::SockRef::from(stream).set_linger(Some(Duration::ZERO)) {
        trace!("failed to set SO_LINGER: {e}");
    }
}

/// Whether `kind` is how an RST from the peer shows up on read.
fn is_reset(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
    )
}

/// Inputs to [`client_thread_main`].
pub(crate) struct ClientArgs {
    /// Address of the server's data port.
    pub(crate) addr: SocketAddr,
    /// Connection slots on this thread.
    pub(crate) flows: u16,
    /// Bytes per request.
    pub(crate) request_size: usize,
    /// Bytes per response.
    pub(crate) response_size: usize,
    /// Whether to set `TCP_NODELAY`.
    pub(crate) no_delay: bool,
    /// Connection lifecycle received from the server.
    pub(crate) shape: ChurnShape,
    /// This thread's share of `connections_per_second`, or `None` to open
    /// connections as fast as slots free up.
    pub(crate) connections_per_second: Option<NonZeroU32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClientPhase {
    /// Waiting for a non-blocking `connect` to complete.
    Connecting,
    SendRequest,
    RecvResponse,
    /// The server closes: wait for its FIN or RST.
    AwaitClose,
}

struct ClientState {
    phase: ClientPhase,
    requests_done: u32,
}

/// Run one client thread: keep `args.flows` connection slots busy until
/// `shutdown_flag` is set.
///
/// A slot whose connection ends reconnects at once, or after
/// [`RETRY_BACKOFF`] if the connection failed, subject to the pacer when
/// `connections_per_second` is set. Each slot's token is its index, so
/// reconnecting reuses the token and the flow table never grows.
///
/// # Errors
///
/// Returns an error if the poll cannot be created or a socket cannot be
/// registered with it.
pub(crate) fn client_thread_main(
    args: &ClientArgs,
    shutdown_flag: &AtomicBool,
    metrics: &ThreadMetrics,
) -> Result<(), Error> {
    let addr = args.addr;
    let mut poll = Poll::new().map_err(poll_err("create the mio Poll", addr))?;
    let mut events = Events::with_capacity(usize::from(args.flows).max(1));
    let request_buf = vec![0u8; args.request_size];
    let mut response_buf = vec![0u8; args.response_size];
    let mut flows: FlowMap<ClientState> = FlowMap::new();
    let start = Instant::now();
    let mut pacer = args
        .connections_per_second
        .map(|rate| Pacer::new(rate, start));
    // Slots without a connection, keyed by when they may next connect.
    let mut idle: BinaryHeap<Reverse<(Instant, usize)>> = (0..usize::from(args.flows))
        .map(|slot| Reverse((start, slot)))
        .collect();

    loop {
        let now = Instant::now();
        let wake = open_due_slots(
            &mut idle,
            pacer.as_mut(),
            now,
            args,
            &mut flows,
            &poll,
            metrics,
        )?;
        let timeout = wake.map_or(MAX_POLL_WAIT, |at| {
            at.saturating_duration_since(now).min(MAX_POLL_WAIT)
        });
        let _ = poll.poll(&mut events, Some(timeout));
        if shutdown_flag.load(Relaxed) {
            break;
        }
        for event in &events {
            let token = event.token();
            let Some(fl) = flows.get_mut(token) else {
                continue;
            };
            let step =
                handle_client_event(fl, args.shape, &request_buf, &mut response_buf, metrics);
            let retry_at = match step {
                Step::Closed { .. } => Some(Instant::now()),
                Step::Failed(_) => Some(Instant::now() + RETRY_BACKOFF),
                Step::Continue | Step::Reregister(_) => None,
            };
            flow::apply_action(finish(step, metrics), token, &mut flows, poll.registry())?;
            if let Some(at) = retry_at {
                idle.push(Reverse((at, token.0)));
            }
        }
    }

    Ok(())
}

/// Start connections on every idle slot that is due, as far as the pacer
/// allows.
///
/// Returns when the loop next has work here: the next idle slot's due time or
/// the next pacer permit, whichever binds, or `None` if no slot is idle.
fn open_due_slots(
    idle: &mut BinaryHeap<Reverse<(Instant, usize)>>,
    mut pacer: Option<&mut Pacer>,
    now: Instant,
    args: &ClientArgs,
    flows: &mut FlowMap<ClientState>,
    poll: &Poll,
    metrics: &ThreadMetrics,
) -> Result<Option<Instant>, Error> {
    while let Some(&Reverse((due, slot))) = idle.peek() {
        if due > now {
            return Ok(Some(due));
        }
        if let Some(p) = pacer.as_deref_mut()
            && let Err(next) = p.try_acquire(now)
        {
            return Ok(Some(next));
        }
        idle.pop();
        metrics.connections_initiated.add(1);
        match TcpStream::connect(args.addr) {
            Ok(mut stream) => {
                if let Err(e) = stream.set_nodelay(args.no_delay) {
                    trace!("failed to set TCP_NODELAY: {e}");
                }
                let token = Token(slot);
                poll.registry()
                    .register(&mut stream, token, Interest::WRITABLE)
                    .map_err(poll_err(
                        "register a flow with the poll registry",
                        args.addr,
                    ))?;
                flows.insert(Flow {
                    stream,
                    token,
                    state: ClientState {
                        phase: ClientPhase::Connecting,
                        requests_done: 0,
                    },
                    xfer: args.request_size,
                });
            }
            Err(e) => {
                trace!("connect to {} failed: {e}", args.addr);
                metrics.record_error(ConnError::classify(&e));
                idle.push(Reverse((now + RETRY_BACKOFF, slot)));
            }
        }
    }
    Ok(None)
}

fn handle_client_event(
    flow: &mut Flow<ClientState>,
    shape: ChurnShape,
    request_buf: &[u8],
    response_buf: &mut [u8],
    metrics: &ThreadMetrics,
) -> Step {
    match flow.state.phase {
        ClientPhase::Connecting => {
            // A writable event on a connecting socket means the connect
            // finished, one way or the other.
            match flow.stream.take_error() {
                Ok(Some(e)) | Err(e) => return Step::Failed(ConnError::classify(&e)),
                Ok(None) => {}
            }
            match flow.stream.peer_addr() {
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::NotConnected => return Step::Continue,
                Err(e) => return Step::Failed(ConnError::classify(&e)),
            }
            metrics.connections_opened.add(1);
            flow.state.phase = ClientPhase::SendRequest;
            flow.xfer = request_buf.len();
            send_request(flow, request_buf, response_buf.len(), metrics)
        }
        ClientPhase::SendRequest => send_request(flow, request_buf, response_buf.len(), metrics),
        ClientPhase::RecvResponse => {
            let offset = response_buf.len() - flow.xfer;
            match flow.stream.read(&mut response_buf[offset..]) {
                Ok(0) => Step::Failed(ConnError::Other),
                Ok(n) => {
                    flow.xfer -= n;
                    if flow.xfer > 0 {
                        return Step::Continue;
                    }
                    metrics.responses_received.add(1);
                    metrics.bytes_read.add(response_buf.len() as u64);
                    flow.state.requests_done += 1;
                    if flow.state.requests_done < shape.requests_per_connection.get() {
                        flow.xfer = request_buf.len();
                        flow.state.phase = ClientPhase::SendRequest;
                        return Step::Reregister(Interest::WRITABLE);
                    }
                    match shape.closer {
                        Closer::Client => {
                            if shape.reset_on_close {
                                set_reset_on_close(&flow.stream);
                            }
                            Step::Closed {
                                reset: shape.reset_on_close,
                            }
                        }
                        Closer::Server => {
                            flow.state.phase = ClientPhase::AwaitClose;
                            Step::Reregister(Interest::READABLE)
                        }
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => Step::Continue,
                Err(e) => Step::Failed(ConnError::classify(&e)),
            }
        }
        ClientPhase::AwaitClose => {
            match flow.stream.read(response_buf) {
                Ok(0) => Step::Closed { reset: false },
                // The server sends nothing after its last response.
                Ok(_) => Step::Failed(ConnError::Other),
                Err(e) if e.kind() == ErrorKind::WouldBlock => Step::Continue,
                Err(e) if shape.reset_on_close && is_reset(e.kind()) => {
                    Step::Closed { reset: true }
                }
                Err(e) => Step::Failed(ConnError::classify(&e)),
            }
        }
    }
}

fn send_request(
    flow: &mut Flow<ClientState>,
    request_buf: &[u8],
    response_size: usize,
    metrics: &ThreadMetrics,
) -> Step {
    let offset = request_buf.len() - flow.xfer;
    match flow.stream.write(&request_buf[offset..]) {
        Ok(n) => {
            flow.xfer -= n;
            if flow.xfer > 0 {
                return Step::Continue;
            }
            flow.xfer = response_size;
            flow.state.phase = ClientPhase::RecvResponse;
            metrics.requests_sent.add(1);
            metrics.bytes_written.add(request_buf.len() as u64);
            Step::Reregister(Interest::READABLE)
        }
        Err(e) if e.kind() == ErrorKind::WouldBlock => Step::Continue,
        Err(e) => Step::Failed(ConnError::classify(&e)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ServerPhase {
    RecvRequest,
    SendResponse,
}

struct ServerState {
    phase: ServerPhase,
    requests_done: u32,
}

/// Inputs to [`server_loop`].
pub(crate) struct ServerArgs {
    /// Address the listener is bound to, for error messages.
    pub(crate) binding_addr: SocketAddr,
    /// Bytes per request.
    pub(crate) request_size: usize,
    /// Bytes per response.
    pub(crate) response_size: usize,
    /// Whether to set `TCP_NODELAY` on accepted connections.
    pub(crate) no_delay: bool,
    /// Connection lifecycle, as sent to the client.
    pub(crate) shape: ChurnShape,
}

/// Run one server thread's event loop on a listener already registered with
/// `poll` under [`LISTENER_TOKEN`], until `shutdown_flag` is set.
///
/// Tokens of closed connections are reused, so the flow table stays as large
/// as the most connections ever open at once rather than growing with every
/// connection served.
///
/// # Errors
///
/// Returns an error if an accepted connection cannot be registered with
/// `poll`.
pub(crate) fn server_loop(
    listener: &mut TcpListener,
    poll: &mut Poll,
    events: &mut Events,
    args: &ServerArgs,
    shutdown_flag: &AtomicBool,
    metrics: &ThreadMetrics,
) -> Result<(), Error> {
    let mut request_buf = vec![0u8; args.request_size];
    let response_buf = vec![0u8; args.response_size];
    let mut flows: FlowMap<ServerState> = FlowMap::new();
    let mut free_tokens: Vec<usize> = Vec::new();
    let mut next_token: usize = LISTENER_TOKEN.0 + 1;

    loop {
        let _ = poll.poll(events, Some(MAX_POLL_WAIT));
        if shutdown_flag.load(Relaxed) {
            break;
        }
        for event in &*events {
            if event.token() == LISTENER_TOKEN {
                accept_all(
                    listener,
                    poll,
                    args,
                    &mut flows,
                    &mut free_tokens,
                    &mut next_token,
                    metrics,
                )?;
                continue;
            }
            let token = event.token();
            let Some(fl) = flows.get_mut(token) else {
                continue;
            };
            let step =
                handle_server_event(fl, args.shape, &mut request_buf, &response_buf, metrics);
            let action = finish(step, metrics);
            flow::apply_action(action, token, &mut flows, poll.registry())?;
            if matches!(action, Action::Remove) {
                free_tokens.push(token.0);
            }
        }
    }

    Ok(())
}

/// Accept every pending connection. The listener is edge-triggered, so
/// stopping before `WouldBlock` would strand queued connections until the next
/// one arrives.
fn accept_all(
    listener: &mut TcpListener,
    poll: &Poll,
    args: &ServerArgs,
    flows: &mut FlowMap<ServerState>,
    free_tokens: &mut Vec<usize>,
    next_token: &mut usize,
    metrics: &ThreadMetrics,
) -> Result<(), Error> {
    loop {
        match listener.accept() {
            Ok((mut stream, _peer)) => {
                if let Err(e) = stream.set_nodelay(args.no_delay) {
                    trace!("failed to set TCP_NODELAY: {e}");
                }
                let token = Token(free_tokens.pop().unwrap_or_else(|| {
                    let t = *next_token;
                    *next_token += 1;
                    t
                }));
                poll.registry()
                    .register(&mut stream, token, Interest::READABLE)
                    .map_err(poll_err(
                        "register a flow with the poll registry",
                        args.binding_addr,
                    ))?;
                flows.insert(Flow {
                    stream,
                    token,
                    state: ServerState {
                        phase: ServerPhase::RecvRequest,
                        requests_done: 0,
                    },
                    xfer: args.request_size,
                });
                metrics.connections_accepted.add(1);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(()),
            // The client gave up before we accepted. Nothing to serve, keep
            // draining the queue.
            Err(e) if e.kind() == ErrorKind::ConnectionAborted => {
                metrics.record_error(ConnError::Reset);
            }
            Err(e) => {
                // Typically EMFILE. Retrying at once would spin, so leave the
                // rest of the queue for the next event.
                warn!("accept error: {e}");
                metrics.record_error(ConnError::classify(&e));
                return Ok(());
            }
        }
    }
}

fn handle_server_event(
    flow: &mut Flow<ServerState>,
    shape: ChurnShape,
    request_buf: &mut [u8],
    response_buf: &[u8],
    metrics: &ThreadMetrics,
) -> Step {
    match flow.state.phase {
        ServerPhase::RecvRequest => {
            // The client closes only after its last exchange, so a close is
            // clean only at that request boundary.
            let at_expected_close = shape.closer == Closer::Client
                && flow.state.requests_done == shape.requests_per_connection.get()
                && flow.xfer == request_buf.len();
            let offset = request_buf.len() - flow.xfer;
            match flow.stream.read(&mut request_buf[offset..]) {
                Ok(0) if at_expected_close => Step::Closed { reset: false },
                Ok(0) => Step::Failed(ConnError::Other),
                Ok(n) => {
                    flow.xfer -= n;
                    if flow.xfer > 0 {
                        return Step::Continue;
                    }
                    if flow.state.requests_done == shape.requests_per_connection.get() {
                        // More requests than the shape allows.
                        return Step::Failed(ConnError::Other);
                    }
                    flow.xfer = response_buf.len();
                    flow.state.phase = ServerPhase::SendResponse;
                    metrics.requests_received.add(1);
                    metrics.bytes_received.add(request_buf.len() as u64);
                    Step::Reregister(Interest::WRITABLE)
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => Step::Continue,
                Err(e) if at_expected_close && shape.reset_on_close && is_reset(e.kind()) => {
                    Step::Closed { reset: true }
                }
                Err(e) => Step::Failed(ConnError::classify(&e)),
            }
        }
        ServerPhase::SendResponse => {
            let offset = response_buf.len() - flow.xfer;
            match flow.stream.write(&response_buf[offset..]) {
                Ok(n) => {
                    flow.xfer -= n;
                    if flow.xfer > 0 {
                        return Step::Continue;
                    }
                    metrics.responses_sent.add(1);
                    metrics.bytes_written.add(response_buf.len() as u64);
                    flow.state.requests_done += 1;
                    let last = flow.state.requests_done == shape.requests_per_connection.get();
                    if last && shape.closer == Closer::Server {
                        if shape.reset_on_close {
                            set_reset_on_close(&flow.stream);
                        }
                        return Step::Closed {
                            reset: shape.reset_on_close,
                        };
                    }
                    flow.xfer = request_buf.len();
                    flow.state.phase = ServerPhase::RecvRequest;
                    Step::Reregister(Interest::READABLE)
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => Step::Continue,
                Err(e) => Step::Failed(ConnError::classify(&e)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::net::{self, IpAddr, Ipv4Addr};
    use std::sync::Arc;
    use std::thread;

    use proptest::prelude::*;

    use super::*;

    fn arb_closer() -> impl Strategy<Value = Closer> {
        prop_oneof![Just(Closer::Client), Just(Closer::Server)]
    }

    fn arb_shape() -> impl Strategy<Value = ChurnShape> {
        (1u32.., arb_closer(), any::<bool>()).prop_map(|(r, closer, reset_on_close)| ChurnShape {
            requests_per_connection: NonZeroU32::new(r).unwrap(),
            closer,
            reset_on_close,
        })
    }

    proptest! {
        /// For all shapes s: decode(encode(s)) == Some(s)
        ///
        /// The client sees exactly the lifecycle the server configured.
        #[test]
        fn shape_round_trips(shape in arb_shape()) {
            prop_assert_eq!(ChurnShape::decode(shape.encode()), Some(shape));
        }

        /// For all byte strings b: decode(b) == Some(s) implies encode(s) == b
        ///
        /// Decoding never accepts a byte string that is not a valid encoding,
        /// so a corrupt or foreign handshake is rejected, not misread.
        #[test]
        fn decode_accepts_only_canonical_encodings(bytes in any::<[u8; CHURN_LEN]>()) {
            if let Some(shape) = ChurnShape::decode(bytes) {
                prop_assert_eq!(shape.encode(), bytes);
            }
        }

        /// For all rates r, nondecreasing query offsets q_0..q_n within a
        /// window of length T: successes <= T / interval + max_lag / interval + 1
        ///
        /// A pacer never opens more connections than its rate allows, beyond
        /// the bounded catch-up after a stall.
        #[test]
        fn pacer_never_exceeds_rate(
            rate in 1u32..1_000_000,
            mut offsets in proptest::collection::vec(0u64..2_000_000_000, 1..500),
        ) {
            offsets.sort_unstable();
            let start = Instant::now();
            let mut pacer = Pacer::new(NonZeroU32::new(rate).unwrap(), start);
            let mut granted: u64 = 0;
            for off in &offsets {
                if pacer.try_acquire(start + Duration::from_nanos(*off)).is_ok() {
                    granted += 1;
                }
            }
            let window = u128::from(*offsets.last().unwrap());
            let interval = pacer.interval.as_nanos();
            let bound = window / interval + pacer.max_lag.as_nanos() / interval + 1;
            prop_assert!(u128::from(granted) <= bound, "granted {granted} > bound {bound}");
        }

        /// For all pacers p and instants t: p.try_acquire(t) == Err(n) implies
        /// t < n, and p.try_acquire(n) == Ok(())
        ///
        /// A refusal names a future instant, and a permit is due then, so the
        /// event loop neither busy-waits nor sleeps past its next connection.
        #[test]
        fn pacer_refusal_names_next_permit(
            rate in 1u32..1_000_000,
            first in 0u64..1_000_000_000,
            gap in 0u64..1_000_000_000,
        ) {
            let start = Instant::now();
            let mut pacer = Pacer::new(NonZeroU32::new(rate).unwrap(), start);
            let t0 = start + Duration::from_nanos(first);
            prop_assert!(pacer.try_acquire(t0).is_ok());
            let t1 = t0 + Duration::from_nanos(gap);
            if let Err(next) = pacer.try_acquire(t1) {
                prop_assert!(t1 < next);
                prop_assert!(pacer.try_acquire(next).is_ok());
            }
        }

        /// For all totals t >= threads n: distribute_rate(t, n) sums to t and
        /// no two shares differ by more than one.
        #[test]
        fn distribute_rate_is_exact_and_even(threads in 1u16..64, extra in 0u32..100_000) {
            let total = NonZeroU32::new(u32::from(threads) + extra).unwrap();
            let shares = distribute_rate(total, threads).unwrap();
            prop_assert_eq!(shares.len(), usize::from(threads));
            let sum: u32 = shares.iter().map(|s| s.get()).sum();
            prop_assert_eq!(sum, total.get());
            let max = shares.iter().map(|s| s.get()).max().unwrap();
            let min = shares.iter().map(|s| s.get()).min().unwrap();
            prop_assert!(max - min <= 1);
        }
    }

    #[test]
    fn distribute_rate_rejects_fewer_connections_than_threads() {
        assert!(distribute_rate(NonZeroU32::new(3).unwrap(), 4).is_err());
    }

    #[test]
    fn classify_maps_error_kinds() {
        let cases = [
            (ErrorKind::ConnectionRefused, ConnError::Refused),
            (ErrorKind::ConnectionReset, ConnError::Reset),
            (ErrorKind::BrokenPipe, ConnError::Reset),
            (ErrorKind::TimedOut, ConnError::Timeout),
            (ErrorKind::AddrNotAvailable, ConnError::AddrUnavailable),
            (ErrorKind::AddrInUse, ConnError::AddrUnavailable),
            (ErrorKind::InvalidData, ConnError::Other),
        ];
        for (kind, expected) in cases {
            assert_eq!(
                ConnError::classify(&io::Error::from(kind)),
                expected,
                "{kind:?}"
            );
        }
    }

    /// What a loopback run counted on each side.
    struct Counts {
        client: Arc<ThreadMetrics>,
        server: Arc<ThreadMetrics>,
    }

    /// Run one client thread against one server thread over loopback for
    /// `duration`, then stop both and return their counters.
    fn run_loopback(
        shape: ChurnShape,
        flows: u16,
        connections_per_second: Option<u32>,
        duration: Duration,
    ) -> Counts {
        let std_listener = net::TcpListener::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let addr = std_listener.local_addr().unwrap();

        let shutdown = Arc::new(AtomicBool::new(false));
        let client = Arc::new(ThreadMetrics::new());
        let server = Arc::new(ThreadMetrics::new());

        let server_thread = {
            let shutdown = Arc::clone(&shutdown);
            let server = Arc::clone(&server);
            thread::spawn(move || {
                let mut listener = TcpListener::from_std(std_listener);
                let mut poll = Poll::new().unwrap();
                let mut events = Events::with_capacity(1024);
                poll.registry()
                    .register(&mut listener, LISTENER_TOKEN, Interest::READABLE)
                    .unwrap();
                let args = ServerArgs {
                    binding_addr: addr,
                    request_size: 64,
                    response_size: 128,
                    no_delay: true,
                    shape,
                };
                server_loop(
                    &mut listener,
                    &mut poll,
                    &mut events,
                    &args,
                    &shutdown,
                    &server,
                )
                .unwrap();
            })
        };
        let client_thread = {
            let shutdown = Arc::clone(&shutdown);
            let client = Arc::clone(&client);
            thread::spawn(move || {
                let args = ClientArgs {
                    addr,
                    flows,
                    request_size: 64,
                    response_size: 128,
                    no_delay: true,
                    shape,
                    connections_per_second: connections_per_second
                        .map(|r| NonZeroU32::new(r).unwrap()),
                };
                client_thread_main(&args, &shutdown, &client).unwrap();
            })
        };

        thread::sleep(duration);
        shutdown.store(true, Relaxed);
        client_thread.join().unwrap();
        server_thread.join().unwrap();
        Counts { client, server }
    }

    /// Assert the invariants every healthy run satisfies: connections churn,
    /// each one carries exactly `requests_per_connection` exchanges, and the
    /// RST counter is non-zero exactly when `reset_on_close` is set.
    fn assert_healthy(shape: ChurnShape, counts: &Counts) {
        let c = &counts.client;
        let s = &counts.server;
        let rpc = u64::from(shape.requests_per_connection.get());
        let closed = c.connections_closed.get();
        assert!(closed > 10, "client closed only {closed} connections");
        assert!(
            s.connections_closed.get() > 10,
            "server closed only {} connections",
            s.connections_closed.get()
        );
        assert_eq!(c.connections_failed.get(), 0, "client failures");
        assert_eq!(s.connections_failed.get(), 0, "server failures");
        // Every closed connection ran exactly rpc exchanges, give or take the
        // connections still open when the run stopped.
        let opened = c.connections_opened.get();
        let responses = c.responses_received.get();
        assert!(
            responses >= closed * rpc,
            "{responses} responses < {closed} closed * {rpc}"
        );
        assert!(
            responses <= opened * rpc,
            "{responses} responses > {opened} opened * {rpc}"
        );
        assert!(s.connections_accepted.get() >= s.connections_closed.get());
        let (closing_side, peer_side) = match shape.closer {
            Closer::Client => (c, s),
            Closer::Server => (s, c),
        };
        if shape.reset_on_close {
            assert_eq!(
                closing_side.connections_closed_reset.get(),
                closing_side.connections_closed.get()
            );
            assert!(
                peer_side.connections_closed_reset.get() > 0,
                "peer saw no RST"
            );
        } else {
            assert_eq!(closing_side.connections_closed_reset.get(), 0);
            assert_eq!(peer_side.connections_closed_reset.get(), 0);
        }
    }

    fn shape(closer: Closer, requests_per_connection: u32, reset_on_close: bool) -> ChurnShape {
        ChurnShape {
            requests_per_connection: NonZeroU32::new(requests_per_connection).unwrap(),
            closer,
            reset_on_close,
        }
    }

    // The loopback tests below use reset_on_close or a connection rate for
    // the client-closer cases, since an unpaced client closing with FIN parks
    // every connection in TIME_WAIT and can exhaust the test host's ephemeral
    // ports.

    #[test]
    fn loopback_client_closes_with_fin() {
        let s = shape(Closer::Client, 1, false);
        let counts = run_loopback(s, 4, Some(500), Duration::from_millis(500));
        assert_healthy(s, &counts);
    }

    #[test]
    fn loopback_client_closes_with_rst() {
        let s = shape(Closer::Client, 3, true);
        let counts = run_loopback(s, 8, None, Duration::from_millis(500));
        assert_healthy(s, &counts);
    }

    #[test]
    fn loopback_server_closes_with_fin() {
        let s = shape(Closer::Server, 2, false);
        let counts = run_loopback(s, 8, None, Duration::from_millis(500));
        assert_healthy(s, &counts);
    }

    #[test]
    fn loopback_server_closes_with_rst() {
        let s = shape(Closer::Server, 1, true);
        let counts = run_loopback(s, 8, None, Duration::from_millis(500));
        assert_healthy(s, &counts);
    }

    #[test]
    fn loopback_rate_limit_caps_connections() {
        let s = shape(Closer::Client, 1, true);
        let duration = Duration::from_millis(1000);
        let counts = run_loopback(s, 8, Some(200), duration);
        let initiated = counts.client.connections_initiated.get();
        // 200/s for one second, plus the pacer's bounded catch-up.
        assert!(
            initiated <= 200 + 3,
            "initiated {initiated} connections at 200/s"
        );
        assert!(
            initiated >= 100,
            "initiated only {initiated} connections at 200/s"
        );
    }

    #[test]
    fn loopback_refused_connections_are_counted() {
        // Bind then drop a listener to get a port with nothing behind it.
        let addr = net::TcpListener::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .unwrap()
            .local_addr()
            .unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let metrics = Arc::new(ThreadMetrics::new());
        let handle = {
            let shutdown = Arc::clone(&shutdown);
            let metrics = Arc::clone(&metrics);
            thread::spawn(move || {
                let args = ClientArgs {
                    addr,
                    flows: 2,
                    request_size: 1,
                    response_size: 1,
                    no_delay: true,
                    shape: shape(Closer::Client, 1, false),
                    connections_per_second: None,
                };
                client_thread_main(&args, &shutdown, &metrics).unwrap();
            })
        };
        thread::sleep(Duration::from_millis(300));
        shutdown.store(true, Relaxed);
        handle.join().unwrap();
        let refused = metrics.errors(ConnError::Refused);
        assert!(refused > 0, "no refused connections counted");
        assert_eq!(metrics.connections_failed.get(), refused);
        assert_eq!(metrics.connections_opened.get(), 0);
        // RETRY_BACKOFF keeps two slots from spinning: at most one attempt
        // per slot per backoff period, plus the first.
        let max_attempts = 2 * (300 / u64::try_from(RETRY_BACKOFF.as_millis()).unwrap() + 2);
        assert!(metrics.connections_initiated.get() <= max_attempts);
    }
}
