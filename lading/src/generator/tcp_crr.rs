//! TCP connect/request/response (`tcp_crr`) generator - the client side.
//! Based on <https://github.com/google/neper>
//!
//! Implements neper's `tcp_crr` protocol: each flow connects, sends a
//! fixed-size request, reads a fixed-size response, repeats
//! `requests_per_connection` times, then the connection closes and the flow
//! opens a new one. Where `tcp_rr` loads the data path, this loads connection
//! setup and teardown.
//!
//! The flow count and connection lifecycle (`requests_per_connection`,
//! `closer`, `reset_on_close`) are owned by the `tcp_crr` blackhole and
//! communicated to the generator over the control port during startup.
//!
//! The event loops live in [`crate::neper::crr`]; this module is a thin
//! wrapper that supplies configuration.
//!
//! ## Metrics
//!
//! `connections_initiated`: Connection attempts started
//! `connections_opened`: Connection attempts that completed
//! `connections_closed`: Connections that ran every exchange and closed
//! `connections_closed_reset`: Closed connections that ended in RST
//! `connections_failed`: Connections that ended in an error
//! `connection_errors`: `connections_failed` by `kind` label: `refused`,
//! `reset`, `timeout`, `addr_unavailable` (ephemeral port exhaustion) or
//! `other`
//! `requests_sent`: Completed request writes
//! `responses_received`: Completed response reads
//! `bytes_written`: Request bytes sent
//! `bytes_read`: Response bytes received

use std::net::{IpAddr, SocketAddr};
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};

use serde::{Deserialize, Serialize};

use super::General;
use crate::generator::common::MetricsBuilder;
use crate::neper::rr::{self, ClientMode, ClientParams};

fn default_nonzero_u16() -> NonZeroU16 {
    NonZeroU16::new(1).expect("1 is nonzero")
}

fn default_nonzero_usize() -> NonZeroUsize {
    NonZeroUsize::new(1).expect("1 is nonzero")
}

const fn default_true() -> bool {
    true
}

fn default_control_port() -> u16 {
    12866
}

fn default_data_port() -> u16 {
    12867
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
/// Configuration for the `tcp_crr` generator.
///
/// Flow count and connection lifecycle are *not* configured here - they are
/// owned by the `tcp_crr` blackhole and communicated to the generator over the
/// control port during startup.
pub struct Config {
    /// The IP address of the `tcp_crr` server.
    pub addr: String,
    /// Data port for flow connections. Default 12867.
    #[serde(default = "default_data_port")]
    pub data_port: u16,
    /// Control port for startup synchronization with the blackhole. Default 12866.
    #[serde(default = "default_control_port")]
    pub control_port: u16,
    /// Number of OS threads (neper -T). Default 1.
    #[serde(default = "default_nonzero_u16")]
    pub threads: NonZeroU16,
    /// Bytes per request. Default 1.
    #[serde(default = "default_nonzero_usize")]
    pub request_size: NonZeroUsize,
    /// Bytes per response to read back. Default 1.
    #[serde(default = "default_nonzero_usize")]
    pub response_size: NonZeroUsize,
    /// Whether to set `TCP_NODELAY` on connections. Default true.
    #[serde(default = "default_true")]
    pub no_delay: bool,
    /// Cap on new connections per second, split evenly across threads. Must
    /// be at least `threads`. Absent by default: each flow reconnects as soon
    /// as its previous connection closes.
    #[serde(default)]
    pub connections_per_second: Option<NonZeroU32>,
}

#[derive(thiserror::Error, Debug)]
/// Errors produced by [`TcpCrr`].
pub enum Error {
    /// Shared neper-style request/response error.
    #[error(transparent)]
    Rr(#[from] rr::Error),
    /// `addr` is not an IP address.
    #[error("invalid addr {addr:?}: {source}")]
    Addr {
        /// The configured address.
        addr: String,
        /// Parse failure.
        #[source]
        source: std::net::AddrParseError,
    },
}

#[derive(Debug)]
/// The `tcp_crr` generator (client side).
pub struct TcpCrr {
    config: Config,
    metric_labels: Vec<(String, String)>,
    shutdown: lading_signal::Watcher,
}

impl TcpCrr {
    /// Create a new [`TcpCrr`] generator instance.
    #[must_use]
    pub fn new(general: General, config: &Config, shutdown: lading_signal::Watcher) -> Self {
        let metric_labels = MetricsBuilder::new("tcp_crr").with_id(general.id).build();
        Self {
            config: config.clone(),
            metric_labels,
            shutdown,
        }
    }

    /// Run the generator to completion or until a shutdown signal is received.
    ///
    /// # Errors
    ///
    /// Returns an error if `addr` is not an IP address, the configuration is
    /// invalid, the blackhole is not a `tcp_crr` blackhole, or a worker
    /// thread fails or panics.
    pub async fn spin(self) -> Result<(), Error> {
        let ip: IpAddr = self.config.addr.parse().map_err(|source| Error::Addr {
            addr: self.config.addr.clone(),
            source,
        })?;
        let params = ClientParams {
            data_addr: SocketAddr::new(ip, self.config.data_port),
            control_addr: SocketAddr::new(ip, self.config.control_port),
            threads: self.config.threads.get(),
            request_size: self.config.request_size.get(),
            response_size: self.config.response_size.get(),
            no_delay: self.config.no_delay,
            mode: ClientMode::Crr {
                connections_per_second: self.config.connections_per_second,
            },
        };
        rr::run_client(params, self.metric_labels, self.shutdown, "tcp_crr").await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minimal_config_uses_defaults() {
        let config: Config = serde_yaml::from_str("addr: 127.0.0.1").unwrap();
        assert_eq!(config.data_port, 12867);
        assert_eq!(config.control_port, 12866);
        assert_eq!(config.threads.get(), 1);
        assert_eq!(config.request_size.get(), 1);
        assert_eq!(config.response_size.get(), 1);
        assert!(config.no_delay);
        assert_eq!(config.connections_per_second, None);
    }

    #[test]
    fn lifecycle_fields_belong_to_the_blackhole() {
        for field in [
            "flows: 2",
            "closer: server",
            "requests_per_connection: 2",
            "reset_on_close: true",
        ] {
            let yaml = format!("addr: 127.0.0.1\n{field}");
            assert!(
                serde_yaml::from_str::<Config>(&yaml).is_err(),
                "{field} accepted"
            );
        }
    }

    #[test]
    fn zero_connection_rate_is_rejected() {
        assert!(
            serde_yaml::from_str::<Config>("addr: 127.0.0.1\nconnections_per_second: 0").is_err()
        );
    }
}
