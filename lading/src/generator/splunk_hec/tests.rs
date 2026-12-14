use std::{
    convert::Infallible,
    error,
    future::Future,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Response, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use lading_payload::{block::CacheMethod, splunk_hec::Encoding};
use proptest::{prelude::*, test_runner::TestCaseError};
use tokio::{net::TcpListener, runtime::Builder, sync::Semaphore, time::timeout};

use super::{Config, General, SplunkHec};

type TestError = Box<dyn error::Error + Send + Sync>;

/// Concurrency observations recorded by a test server.
#[derive(Default)]
struct Observed {
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    requests: AtomicUsize,
}

/// Serve every connection concurrently with a valid HEC success body, holding
/// each request open briefly so the generator's connection limit is the only
/// bound on in-flight requests.
async fn serve(listener: TcpListener, observed: Arc<Observed>) -> Result<(), TestError> {
    loop {
        let (socket, _) = listener.accept().await?;
        let observed = Arc::clone(&observed);
        tokio::spawn(async move {
            let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                let observed = Arc::clone(&observed);
                async move {
                    let now = observed.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    observed.max_in_flight.fetch_max(now, Ordering::SeqCst);
                    let _ = request.into_body().collect().await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    observed.in_flight.fetch_sub(1, Ordering::SeqCst);
                    observed.requests.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                        br#"{"text":"Success","code":0}"#,
                    ))))
                }
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(socket), service)
                .await;
        });
    }
}

fn config(addr: SocketAddr, seed: u8, parallel_connections: u16) -> Result<Config, TestError> {
    Ok(Config {
        seed: [seed; 32],
        target_uri: format!("http://{addr}/").parse()?,
        format: Encoding::Json,
        token: "test-token".to_string(),
        acknowledgements: None,
        maximum_prebuild_cache_size_bytes: byte_unit::Byte::from_u64(1_048_576),
        maximum_block_size: byte_unit::Byte::from_u64(1_024),
        block_cache_method: CacheMethod::Fixed,
        bytes_per_second: Some(byte_unit::Byte::from_u64(104_857_600)),
        parallel_connections,
        throttle: None,
    })
}

/// Run `f` to completion on a fresh multi-threaded runtime, converting its
/// error into a proptest failure.
fn run<F>(f: F) -> Result<(), TestCaseError>
where
    F: Future<Output = Result<(), TestError>>,
{
    let runtime = Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .map_err(|err| TestCaseError::fail(err.to_string()))?;
    runtime
        .block_on(f)
        .map_err(|err| TestCaseError::fail(err.to_string()))
}

/// Poll `done` every few milliseconds until it holds, failing after ten
/// seconds.
async fn wait_for(mut done: impl FnMut() -> bool) -> Result<(), TestError> {
    timeout(Duration::from_secs(10), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await?;
    Ok(())
}

/// Spin two generators with limits `limits` against their own targets until
/// each target has seen its generator's full limit in flight, then check that
/// no target ever saw more.
async fn independent_limits(limits: [u16; 2], seed: u8) -> Result<(), TestError> {
    let (shutdown_watcher, shutdown_broadcaster) = lading_signal::signal();

    let mut servers = Vec::new();
    let mut generators = Vec::new();
    for (index, limit) in limits.iter().enumerate() {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let observed = Arc::new(Observed::default());
        servers.push((
            tokio::spawn(serve(listener, Arc::clone(&observed))),
            observed,
        ));
        let seed = seed.wrapping_add(u8::try_from(index)?);
        generators.push(SplunkHec::new(
            General {
                id: Some(format!("splunk-hec-{index}")),
            },
            config(addr, seed, *limit)?,
            shutdown_watcher.clone(),
        )?);
    }

    let handles: Vec<_> = generators
        .into_iter()
        .map(|generator| tokio::spawn(generator.spin()))
        .collect();

    wait_for(|| {
        servers.iter().zip(limits).all(|((_, observed), limit)| {
            observed.max_in_flight.load(Ordering::SeqCst) >= usize::from(limit)
        })
    })
    .await?;
    // Keep load on a little longer so an over-limit generator would show it.
    tokio::time::sleep(Duration::from_millis(40)).await;
    shutdown_broadcaster.signal();

    for handle in handles {
        timeout(Duration::from_secs(10), handle).await???;
    }

    for ((server, observed), limit) in servers.iter().zip(limits) {
        server.abort();
        let max = observed.max_in_flight.load(Ordering::SeqCst);
        if max != usize::from(limit) {
            return Err(format!("target saw {max} in flight, limit {limit}").into());
        }
    }
    Ok(())
}

proptest! {
    /// For all limits L1, L2 in [1, 4] with L1 != L2 and all seeds s: two Splunk HEC
    /// generators g1, g2 built in one process with limits L1, L2 both construct
    /// successfully, and max in-flight requests observed at gi's target equals
    /// Li.
    ///
    /// A process-global semaphore would either panic on the second
    /// construction or make both generators share one limit.
    #[test]
    fn two_generators_enforce_independent_limits(
        first in 1..=4_u16,
        offset in 1..=3_u16,
        seed: u8,
    ) {
        let second = (first - 1 + offset) % 4 + 1;
        run(independent_limits([first, second], seed))?;
    }

    /// For all limits L in [1, 4] and all seeds s: when a Splunk HEC generator
    /// with limit L has all L permits held open at its target and receives a
    /// shutdown signal, it exits without dispatching any post-shutdown
    /// requests, so max in-flight requests observed at the target equals L and
    /// total requests observed equals L.
    #[test]
    fn shutdown_while_saturated_sends_no_extra_requests(
        limit in 1..=4_u16,
        seed: u8,
    ) {
        run(shutdown_saturated(limit, seed))?;
    }
}

/// Server state for the saturated-shutdown test: the first `hold_count`
/// requests are held open until `gate` is released, and any later requests are
/// answered immediately.
struct Gated {
    observed: Observed,
    held: AtomicUsize,
    hold_count: usize,
    gate: Semaphore,
}

async fn serve_gated(listener: TcpListener, gated: Arc<Gated>) -> Result<(), TestError> {
    loop {
        let (socket, _) = listener.accept().await?;
        let gated = Arc::clone(&gated);
        tokio::spawn(async move {
            let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                let gated = Arc::clone(&gated);
                async move {
                    let now = gated.observed.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    gated
                        .observed
                        .max_in_flight
                        .fetch_max(now, Ordering::SeqCst);
                    let request_index = gated.observed.requests.fetch_add(1, Ordering::SeqCst);
                    let _ = request.into_body().collect().await;
                    if request_index < gated.hold_count {
                        gated.held.fetch_add(1, Ordering::SeqCst);
                        if let Ok(permit) = gated.gate.acquire().await {
                            permit.forget();
                        }
                        gated.held.fetch_sub(1, Ordering::SeqCst);
                    }
                    gated.observed.in_flight.fetch_sub(1, Ordering::SeqCst);
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                        br#"{"text":"Success","code":0}"#,
                    ))))
                }
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(socket), service)
                .await;
        });
    }
}

/// Hold all `limit` requests open at the target so the generator is saturated
/// on its connection semaphore, then signal shutdown and assert no extra
/// request is sent.
async fn shutdown_saturated(limit: u16, seed: u8) -> Result<(), TestError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let limit_usize = usize::from(limit);
    let gated = Arc::new(Gated {
        observed: Observed::default(),
        held: AtomicUsize::new(0),
        hold_count: limit_usize,
        gate: Semaphore::new(0),
    });
    let server = tokio::spawn(serve_gated(listener, Arc::clone(&gated)));
    let (watcher, broadcaster) = lading_signal::signal();
    let generator = SplunkHec::new(
        General {
            id: Some("splunk-hec-saturated".to_string()),
        },
        config(addr, seed, limit)?,
        watcher,
    )?;
    let handle = tokio::spawn(generator.spin());

    wait_for(|| gated.held.load(Ordering::SeqCst) == limit_usize).await?;
    // Allow the spin loop to advance past throttle and park on permit acquisition.
    tokio::time::sleep(Duration::from_millis(10)).await;

    broadcaster.signal();
    timeout(Duration::from_secs(10), handle).await???;
    // Allow any erroneously spawned post-shutdown task to reach the target.
    tokio::time::sleep(Duration::from_millis(10)).await;

    let max = gated.observed.max_in_flight.load(Ordering::SeqCst);
    let requests = gated.observed.requests.load(Ordering::SeqCst);
    gated.gate.add_permits(limit_usize);
    server.abort();

    if max != limit_usize {
        return Err(format!("target saw {max} in flight, limit {limit}").into());
    }
    if requests != limit_usize {
        return Err(format!("target saw {requests} requests, expected {limit}").into());
    }
    Ok(())
}
