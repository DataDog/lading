//! Per-thread metrics for neper-style workloads.
//!
//! Each OS thread owns a [`ThreadMetrics`] struct containing `AtomicU64`
//! counters. Workers increment via [`ThreadCounter::add`] with `Relaxed`
//! ordering. A dedicated metrics thread periodically snapshots all counters,
//! computes deltas, and submits aggregated values to the `metrics` crate
//! via `counter!()`.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use metrics::counter;

/// Name of the counter that [`ConnError`] breakdowns are submitted under. Each
/// kind is a separate series with a `kind` label.
const CONNECTION_ERRORS: &str = "connection_errors";

/// Why a connection failed, as reported in the `connection_errors` counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnError {
    /// The peer refused the connection (`ECONNREFUSED`).
    Refused,
    /// The peer reset or aborted the connection outside an expected close.
    Reset,
    /// The kernel gave up on the connection (`ETIMEDOUT`).
    Timeout,
    /// No local address or port was available (`EADDRNOTAVAIL`,
    /// `EADDRINUSE`), most often ephemeral port exhaustion.
    AddrUnavailable,
    /// Anything else, including a peer that closed mid-exchange.
    Other,
}

impl ConnError {
    /// Number of kinds, the length of [`ThreadMetrics::connection_errors`].
    pub(crate) const COUNT: usize = 5;
    /// Every kind, in [`ConnError::index`] order.
    const ALL: [Self; Self::COUNT] = [
        Self::Refused,
        Self::Reset,
        Self::Timeout,
        Self::AddrUnavailable,
        Self::Other,
    ];

    /// Classify an I/O error.
    pub(crate) fn classify(err: &io::Error) -> Self {
        match err.kind() {
            io::ErrorKind::ConnectionRefused => Self::Refused,
            io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe => Self::Reset,
            io::ErrorKind::TimedOut => Self::Timeout,
            io::ErrorKind::AddrNotAvailable | io::ErrorKind::AddrInUse => Self::AddrUnavailable,
            _ => Self::Other,
        }
    }

    /// The value of the `kind` label.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Reset => "reset",
            Self::Timeout => "timeout",
            Self::AddrUnavailable => "addr_unavailable",
            Self::Other => "other",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Refused => 0,
            Self::Reset => 1,
            Self::Timeout => 2,
            Self::AddrUnavailable => 3,
            Self::Other => 4,
        }
    }
}

/// A per-thread atomic counter.
#[repr(C, align(8))]
pub(crate) struct ThreadCounter {
    value: AtomicU64,
}

impl ThreadCounter {
    pub(crate) const fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
        }
    }

    /// Increment the counter.
    #[inline]
    pub(crate) fn add(&self, n: u64) {
        self.value.fetch_add(n, Relaxed);
    }

    /// Read current value.
    #[inline]
    pub(crate) fn get(&self) -> u64 {
        self.value.load(Relaxed)
    }
}

/// Defines [`ThreadMetrics`], the field-name array, and the `read_all` helper
/// from a single list of field names. Add new metrics below to the macro call.
macro_rules! define_thread_metrics {
    ($($name:ident),* $(,)?) => {
        /// Per-thread counters.
        /// Fields are a superset used across all modes - unused fields stay at 0.
        #[repr(C, align(128))]
        pub(crate) struct ThreadMetrics {
            $(pub(crate) $name: ThreadCounter,)*
            /// Failed connections by [`ConnError`], indexed by
            /// [`ConnError::index`]. Use [`ThreadMetrics::record_error`].
            connection_errors: [ThreadCounter; ConnError::COUNT],
        }

        impl ThreadMetrics {
            pub(crate) const fn new() -> Self {
                Self {
                    $($name: ThreadCounter::new(),)*
                    connection_errors: [const { ThreadCounter::new() }; ConnError::COUNT],
                }
            }
        }

        const FIELD_NAMES: &[&str] = &[$(stringify!($name),)*];

        /// Read every plain field, then every `connection_errors` kind.
        fn read_all(tm: &ThreadMetrics) -> Vec<u64> {
            let mut values = vec![$(tm.$name.get(),)*];
            values.extend(tm.connection_errors.iter().map(ThreadCounter::get));
            values
        }
    };
}

define_thread_metrics! {
    requests_sent,
    responses_received,
    bytes_written,
    bytes_read,
    connections_initiated,
    connections_failed,
    connections_accepted,
    connections_closed,
    requests_received,
    responses_sent,
    bytes_received,
    connections_opened,
    connections_closed_reset,
}

impl ThreadMetrics {
    /// Count one failed connection: `connections_failed` plus its kind in
    /// `connection_errors`.
    pub(crate) fn record_error(&self, kind: ConnError) {
        self.connections_failed.add(1);
        self.connection_errors[kind.index()].add(1);
    }

    #[cfg(test)]
    pub(crate) fn errors(&self, kind: ConnError) -> u64 {
        self.connection_errors[kind.index()].get()
    }
}

/// Number of values [`read_all`] returns.
const NUM_VALUES: usize = FIELD_NAMES.len() + ConnError::COUNT;

/// Tracks previous snapshot values and computes deltas.
struct MetricsSnapshot {
    prev: Vec<Vec<u64>>,
    /// `labels` plus a `kind` label, one set per [`ConnError`]. Built once so
    /// snapshots do not allocate them.
    error_labels: Vec<Vec<(String, String)>>,
}

impl MetricsSnapshot {
    fn new(num_threads: usize, labels: &[(String, String)]) -> Self {
        let error_labels = ConnError::ALL
            .iter()
            .map(|kind| {
                let mut l = labels.to_vec();
                l.push(("kind".to_string(), kind.label().to_string()));
                l
            })
            .collect();
        Self {
            prev: vec![vec![0u64; NUM_VALUES]; num_threads],
            error_labels,
        }
    }

    fn snapshot_and_submit(
        &mut self,
        thread_metrics: &[ThreadMetrics],
        labels: &[(String, String)],
    ) {
        let mut totals = [0u64; NUM_VALUES];
        for (i, tm) in thread_metrics.iter().enumerate() {
            let curr = read_all(tm);
            for f in 0..NUM_VALUES {
                let delta = curr[f].wrapping_sub(self.prev[i][f]);
                totals[f] += delta;
            }
            self.prev[i] = curr;
        }
        let (fields, errors) = totals.split_at(FIELD_NAMES.len());
        for (name, total) in FIELD_NAMES.iter().zip(fields) {
            if *total > 0 {
                counter!(*name, labels).increment(*total);
                // Like the other blackholes, also feed the unlabeled
                // aggregate that SMP's egress throughput goal reads. Only the
                // server side counts `bytes_received`.
                if *name == "bytes_received" {
                    counter!("total_bytes_received").increment(*total);
                }
            }
        }
        for (error_labels, total) in self.error_labels.iter().zip(errors) {
            if *total > 0 {
                counter!(CONNECTION_ERRORS, error_labels).increment(*total);
            }
        }
    }
}

/// Run the metrics snapshot loop on the current thread.
///
/// Blocks until `shutdown` is set. Performs a final snapshot before returning
/// to flush any remaining deltas.
pub(crate) fn run_metrics_thread(
    thread_metrics: &[ThreadMetrics],
    labels: &[(String, String)],
    shutdown: &AtomicBool,
) {
    let mut snapshot = MetricsSnapshot::new(thread_metrics.len(), labels);

    let interval = Duration::from_secs(5);
    let mut total_snapshot_ns: u64 = 0;
    let mut snapshot_count: u64 = 0;

    while !shutdown.load(Relaxed) {
        std::thread::sleep(interval);
        let start = Instant::now();
        snapshot.snapshot_and_submit(thread_metrics, labels);
        total_snapshot_ns += u64::from(start.elapsed().subsec_nanos());
        snapshot_count += 1;
    }
    // Final snapshot to capture remaining deltas.
    snapshot.snapshot_and_submit(thread_metrics, labels);

    if snapshot_count > 0 {
        let avg_ns = total_snapshot_ns / snapshot_count;
        tracing::info!(
            avg_snapshot_ns = avg_ns,
            snapshots = snapshot_count,
            "metrics snapshot average: {avg_ns}ns over {snapshot_count} snapshots"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    fn counter_value(
        snapshot: &[(
            metrics_util::CompositeKey,
            Option<metrics::Unit>,
            Option<metrics::SharedString>,
            DebugValue,
        )],
        name: &str,
    ) -> Option<u64> {
        snapshot
            .iter()
            .filter(|(k, ..)| k.key().name() == name)
            .map(|(.., v)| match v {
                DebugValue::Counter(c) => *c,
                _ => panic!("{name} is not a counter"),
            })
            .reduce(|a, b| a + b)
    }

    #[test]
    fn total_bytes_received_tracks_bytes_received_only() {
        let dr = DebuggingRecorder::new();
        let snapshotter = dr.snapshotter();
        let labels = vec![("component".to_string(), "blackhole".to_string())];
        let threads = [ThreadMetrics::new(), ThreadMetrics::new()];
        threads[0].bytes_received.add(100);
        threads[1].bytes_received.add(28);
        threads[0].bytes_read.add(7);

        metrics::with_local_recorder(&dr, || {
            let mut snap = MetricsSnapshot::new(threads.len(), &labels);
            snap.snapshot_and_submit(&threads, &labels);
            threads[1].bytes_received.add(2);
            snap.snapshot_and_submit(&threads, &labels);
        });

        let snapshot = snapshotter.snapshot().into_vec();
        assert_eq!(counter_value(&snapshot, "bytes_received"), Some(130));
        assert_eq!(counter_value(&snapshot, "total_bytes_received"), Some(130));
        // The client side's response bytes don't feed the aggregate.
        assert_eq!(counter_value(&snapshot, "bytes_read"), Some(7));
    }

    #[test]
    fn no_total_bytes_received_without_server_bytes() {
        let dr = DebuggingRecorder::new();
        let snapshotter = dr.snapshotter();
        let labels = Vec::new();
        let threads = [ThreadMetrics::new()];
        threads[0].bytes_written.add(64);
        threads[0].bytes_read.add(64);

        metrics::with_local_recorder(&dr, || {
            MetricsSnapshot::new(threads.len(), &labels).snapshot_and_submit(&threads, &labels);
        });

        let snapshot = snapshotter.snapshot().into_vec();
        assert_eq!(counter_value(&snapshot, "total_bytes_received"), None);
    }
}
