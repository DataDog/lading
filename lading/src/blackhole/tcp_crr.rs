//! TCP connect/request/response (`tcp_crr`) blackhole - the server side.
//! Based on <https://github.com/google/neper>
//!
//! Accepts connections and, on each, reads a fixed-size request then writes a
//! fixed-size response `requests_per_connection` times, then the connection
//! closes. Which side closes first, and whether with FIN or RST, is set by
//! `closer` and `reset_on_close`.
//!
//! This blackhole owns the flow count and the connection lifecycle and sends
//! them to the `tcp_crr` generator over the control port at startup, so the
//! two sides always agree on who closes.
//!
//! The event loops live in [`crate::neper::crr`]; this module is a thin
//! wrapper that supplies configuration.
//!
//! ## Metrics
//!
//! `connections_accepted`: Incoming connections accepted
//! `connections_closed`: Connections that ran every exchange and closed
//! `connections_closed_reset`: Closed connections that ended in RST
//! `connections_failed`: Connections that ended in an error
//! `connection_errors`: `connections_failed` by `kind` label: `refused`,
//! `reset`, `timeout`, `addr_unavailable` or `other`
//! `requests_received`: Completed request reads
//! `responses_sent`: Completed response writes
//! `bytes_received`: Request bytes read
//! `total_bytes_received`: Request bytes read, aggregated across all blackhole types
//! `bytes_written`: Response bytes sent

use std::net::{IpAddr, SocketAddr};
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};

use serde::{Deserialize, Serialize};

use super::General;
use crate::neper::crr::ChurnShape;
use crate::neper::rr::{self, ServerParams};

fn default_nonzero_u16() -> NonZeroU16 {
    NonZeroU16::new(1).expect("1 is nonzero")
}

fn default_nonzero_u32() -> NonZeroU32 {
    NonZeroU32::new(1).expect("1 is nonzero")
}

fn default_nonzero_usize() -> NonZeroUsize {
    NonZeroUsize::new(1).expect("1 is nonzero")
}

fn default_control_port() -> u16 {
    12866
}

fn default_data_port() -> u16 {
    12867
}

fn default_backlog() -> i32 {
    1024
}

const fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
/// Which side of a `tcp_crr` connection closes first.
///
/// The side that closes first with FIN holds the connection in `TIME_WAIT`.
pub enum Closer {
    /// The generator closes after reading its last response, as neper does.
    #[default]
    Client,
    /// The blackhole closes after writing its last response.
    Server,
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
/// Configuration for the `tcp_crr` blackhole.
pub struct Config {
    /// IP address to bind on.
    pub addr: IpAddr,
    /// Data port for flow connections. Default 12867.
    #[serde(default = "default_data_port")]
    pub data_port: u16,
    /// Control port for startup synchronization with the generator. Default 12866.
    #[serde(default = "default_control_port")]
    pub control_port: u16,
    /// Number of OS server threads. Default 1. When > 1, uses `SO_REUSEPORT`
    /// with an eBPF program for load balancing.
    #[serde(default = "default_nonzero_u16")]
    pub threads: NonZeroU16,
    /// Number of concurrent connection slots the generator keeps busy.
    /// Default 1. Sent to the generator over the control connection at
    /// startup; the generator does not configure this independently.
    #[serde(default = "default_nonzero_u16")]
    pub flows: NonZeroU16,
    /// Request/response exchanges on each connection before it closes.
    /// Default 1. Sent to the generator at startup.
    #[serde(default = "default_nonzero_u32")]
    pub requests_per_connection: NonZeroU32,
    /// Which side closes first. Default `client`. Sent to the generator at
    /// startup.
    #[serde(default)]
    pub closer: Closer,
    /// Whether the closing side sets `SO_LINGER` to zero so its close sends
    /// RST instead of FIN, leaving no `TIME_WAIT` on either side. Default
    /// false. Sent to the generator at startup.
    #[serde(default)]
    pub reset_on_close: bool,
    /// Bytes to read per request. Default 1.
    #[serde(default = "default_nonzero_usize")]
    pub request_size: NonZeroUsize,
    /// Bytes to send per response. Default 1.
    #[serde(default = "default_nonzero_usize")]
    pub response_size: NonZeroUsize,
    /// Whether to set `TCP_NODELAY` on accepted connections. Default true.
    #[serde(default = "default_true")]
    pub no_delay: bool,
    /// Listener backlog (pending-connection queue length) passed to `listen(2)`.
    /// Default 1024.
    #[serde(default = "default_backlog")]
    pub backlog: i32,
}

#[derive(thiserror::Error, Debug)]
/// Errors produced by [`TcpCrr`].
pub enum Error {
    /// Shared neper-style request/response error.
    #[error(transparent)]
    Rr(#[from] rr::Error),
}

#[derive(Debug)]
/// The `tcp_crr` blackhole (server side).
pub struct TcpCrr {
    config: Config,
    metric_labels: Vec<(String, String)>,
    shutdown: lading_signal::Watcher,
}

impl TcpCrr {
    /// Create a new [`TcpCrr`] blackhole instance.
    #[must_use]
    pub fn new(general: General, config: &Config, shutdown: lading_signal::Watcher) -> Self {
        let mut metric_labels = vec![
            ("component".to_string(), "blackhole".to_string()),
            ("component_name".to_string(), "tcp_crr".to_string()),
        ];
        if let Some(id) = general.id {
            metric_labels.push(("id".to_string(), id));
        }
        Self {
            config: *config,
            metric_labels,
            shutdown,
        }
    }

    /// Run the blackhole to completion or until a shutdown signal is received.
    ///
    /// # Errors
    ///
    /// Returns an error if binding fails or a worker thread fails or panics.
    pub async fn run(self) -> Result<(), Error> {
        let params = ServerParams {
            data_addr: SocketAddr::new(self.config.addr, self.config.data_port),
            control_addr: SocketAddr::new(self.config.addr, self.config.control_port),
            threads: self.config.threads.get(),
            flows: self.config.flows.get(),
            request_size: self.config.request_size.get(),
            response_size: self.config.response_size.get(),
            no_delay: self.config.no_delay,
            backlog: self.config.backlog,
            churn: Some(ChurnShape {
                requests_per_connection: self.config.requests_per_connection,
                closer: self.config.closer,
                reset_on_close: self.config.reset_on_close,
            }),
        };
        rr::run_server(params, self.metric_labels, self.shutdown, "tcp_crr").await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::net;
    use std::time::Duration;

    use super::*;
    use crate::blackhole::tcp_rr;
    use crate::generator::tcp_crr;
    use crate::{blackhole, generator};

    #[test]
    fn minimal_config_uses_defaults() {
        let config: Config = serde_yaml::from_str("addr: 127.0.0.1").unwrap();
        assert_eq!(config.flows.get(), 1);
        assert_eq!(config.requests_per_connection.get(), 1);
        assert_eq!(config.closer, Closer::Client);
        assert!(!config.reset_on_close);
        assert_eq!(config.backlog, 1024);
    }

    #[test]
    fn closer_parses_both_sides() {
        let config: Config = serde_yaml::from_str("addr: 127.0.0.1\ncloser: server").unwrap();
        assert_eq!(config.closer, Closer::Server);
        assert!(serde_yaml::from_str::<Config>("addr: 127.0.0.1\ncloser: both").is_err());
        assert!(
            serde_yaml::from_str::<Config>("addr: 127.0.0.1\nrequests_per_connection: 0").is_err()
        );
    }

    /// Pick two distinct ports that were free a moment ago.
    fn free_ports() -> (u16, u16) {
        let a = net::TcpListener::bind("127.0.0.1:0").unwrap();
        let b = net::TcpListener::bind("127.0.0.1:0").unwrap();
        (
            a.local_addr().unwrap().port(),
            b.local_addr().unwrap().port(),
        )
    }

    /// Run the public generator and blackhole against each other over
    /// loopback until shutdown, through the same control handshake as a real
    /// run, and check both stop cleanly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn generator_and_blackhole_run_end_to_end() {
        let (data_port, control_port) = free_ports();
        let bh_config: Config = serde_yaml::from_str(&format!(
            "addr: 127.0.0.1\ndata_port: {data_port}\ncontrol_port: {control_port}\nflows: 4\nthreads: 2\nrequests_per_connection: 2\nreset_on_close: true"
        ))
        .unwrap();
        let gen_config: tcp_crr::Config = serde_yaml::from_str(&format!(
            "addr: 127.0.0.1\ndata_port: {data_port}\ncontrol_port: {control_port}\nthreads: 2"
        ))
        .unwrap();

        let (watcher, broadcaster) = lading_signal::signal();
        let bh = TcpCrr::new(blackhole::General { id: None }, &bh_config, watcher.clone());
        let generator = tcp_crr::TcpCrr::new(generator::General { id: None }, &gen_config, watcher);
        let bh_task = tokio::spawn(bh.run());
        let gen_task = tokio::spawn(generator.spin());

        tokio::time::sleep(Duration::from_millis(500)).await;
        broadcaster.signal();
        bh_task.await.unwrap().unwrap();
        gen_task.await.unwrap().unwrap();
    }

    /// A `tcp_crr` generator pointed at a `tcp_rr` blackhole refuses to run
    /// rather than silently running the wrong workload.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn generator_rejects_tcp_rr_blackhole() {
        let (data_port, control_port) = free_ports();
        let bh_config: tcp_rr::Config = serde_yaml::from_str(&format!(
            "addr: 127.0.0.1\ndata_port: {data_port}\ncontrol_port: {control_port}"
        ))
        .unwrap();
        let gen_config: tcp_crr::Config = serde_yaml::from_str(&format!(
            "addr: 127.0.0.1\ndata_port: {data_port}\ncontrol_port: {control_port}"
        ))
        .unwrap();

        let (watcher, broadcaster) = lading_signal::signal();
        let bh = tcp_rr::TcpRr::new(blackhole::General { id: None }, &bh_config, watcher.clone());
        let generator = tcp_crr::TcpCrr::new(generator::General { id: None }, &gen_config, watcher);
        let bh_task = tokio::spawn(bh.run());
        let result = tokio::time::timeout(Duration::from_secs(10), generator.spin())
            .await
            .expect("generator did not fail fast");
        assert!(
            matches!(result, Err(tcp_crr::Error::Rr(rr::Error::Config(_)))),
            "{result:?}"
        );
        broadcaster.signal();
        let _ = bh_task.await;
    }
}
