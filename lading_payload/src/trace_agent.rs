//! Datadog Trace Agent payload generators.
//!
//! This module provides payload generators for different versions of the Datadog Trace Agent
//! protocol. Each version has specific format requirements and encoding schemes.
//!
//! The implementation follows lading's core principles:
//! - Pre-computation of all strings at initialization
//! - Dynamic string pools instead of static hardcoded data
//! - Performance-optimized generation suitable for load testing
//! - Deterministic output for reproducible testing
//!
//! See the individual module documentation for version-specific details.

use std::collections::BTreeSet;

use rand::Rng;
use serde::{Deserialize, Serialize};

use crate::{Error, common::strings::RandomStringPool};

pub mod agent_payload;
pub mod json;
mod msgpack;
pub mod v04;
pub mod v05;
pub mod v07;
pub mod v1;

/// The Agent's `PriorityNone` (`math.MinInt8`): the chunk carries no sampling decision.
const PRIORITY_NONE: i32 = -128;
/// Redraws allowed when a drawn identity string is already in use.
const MAX_UNIQUE_ATTEMPTS: usize = 64;

/// Configuration for trace agent payload generation by version.
///
/// Each version has different format requirements and performance characteristics.
/// This allows users to specify which trace agent protocol version to target.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum Config {
    /// Version 0.1: JSON array of spans, the spans of every trace in one list
    #[serde(rename = "v0.1")]
    V01(v04::Config),
    /// Version 0.4: msgpack array of arrays of spans
    #[serde(rename = "v0.4")]
    V04(v04::Config),
    /// Version 0.4, JSON encoded: JSON array of arrays of spans, as accepted
    /// by `/v0.2/traces`, `/v0.3/traces` and `/v0.4/traces`
    #[serde(rename = "v0.4_json")]
    V04Json(v04::Config),
    /// Version 0.5: msgpack string dictionary and array of arrays of
    /// dictionary-encoded spans
    #[serde(rename = "v0.5")]
    V05(v04::Config),
    /// Version 0.7: msgpack tracer payload with trace chunks
    #[serde(rename = "v0.7")]
    V07(v07::Config),
    /// Version 1.0: msgpack `idx`/ETP tracer payload, with streaming string table
    #[serde(rename = "v1.0")]
    V1(v1::Config),
    /// Agent-to-intake protobuf payloads, with configurable host and tracer identities.
    AgentPayload(agent_payload::Config),
}

impl Config {
    #[must_use]
    /// Return the stringy version number of the config.
    pub fn version(&self) -> &'static str {
        match self {
            Self::V01(_) => "v0.1",
            Self::V04(_) => "v0.4",
            Self::V04Json(_) => "v0.4_json",
            Self::V05(_) => "v0.5",
            Self::V07(_) => "v0.7",
            Self::V1(_) => "v1.0",
            Self::AgentPayload(_) => "agent_payload",
        }
    }

    #[must_use]
    /// Return the API endpoint path for this trace agent version.
    pub fn endpoint_path(&self) -> &'static str {
        match self {
            Self::V01(_) => "/v0.1/spans",
            Self::V04(_) | Self::V04Json(_) => "/v0.4/traces",
            Self::V05(_) => "/v0.5/traces",
            Self::V07(_) => "/v0.7/traces",
            Self::V1(_) => "/v1.0/traces",
            Self::AgentPayload(_) => "/api/v0.2/traces",
        }
    }

    /// Return the media type of the selected payload encoding.
    #[must_use]
    pub fn content_type(&self) -> &'static str {
        match self {
            Self::V01(_) | Self::V04Json(_) => "application/json",
            Self::V04(_) | Self::V05(_) | Self::V07(_) | Self::V1(_) => "application/msgpack",
            Self::AgentPayload(_) => "application/x-protobuf",
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Config::V04(v04::Config::default())
    }
}

impl Config {
    /// Validate the configuration
    /// # Errors
    /// Returns an error if the configuration is invalid
    pub fn valid(&self) -> Result<(), String> {
        match self {
            Config::V01(config)
            | Config::V04(config)
            | Config::V04Json(config)
            | Config::V05(config) => config
                .valid()
                .map_err(|e| format!("invalid configuration: {e:?}")),
            Config::V07(config) => config
                .valid()
                .map_err(|e| format!("invalid configuration: {e:?}")),
            Config::AgentPayload(config) => config
                .valid()
                .map_err(|e| format!("invalid configuration: {e:?}")),
            Config::V1(config) => config
                .valid()
                .map_err(|e| format!("invalid configuration: {e}")),
        }
    }
}

/// A version-dispatched trace payload serializer.
///
/// The protocol variants generate different payload types, so a single enum lets the block
/// cache hold any variant without monomorphizing its construction logic per version.
#[derive(Debug)]
pub enum Serializer {
    /// Version 0.1: JSON array of spans.
    V01(json::V01),
    /// Version 0.4: msgpack array of arrays of spans.
    V04(v04::V04),
    /// Version 0.4, JSON encoded: JSON array of arrays of spans.
    V04Json(json::V04Json),
    /// Version 0.5: msgpack string dictionary and dictionary-encoded spans.
    V05(v05::V05),
    /// Version 0.7: msgpack tracer payload.
    V07(v07::V07),
    /// Version 1.0: msgpack `idx`/ETP tracer payload.
    V1(v1::V1),
    /// Agent-to-intake protobuf payload.
    AgentPayload(agent_payload::AgentPayload),
}

impl Serializer {
    /// Create the serializer that `config` selects.
    ///
    /// # Errors
    ///
    /// Returns an error if the selected generator cannot be created.
    pub fn with_config<R>(config: &Config, rng: &mut R) -> Result<Self, Error>
    where
        R: Rng,
    {
        Ok(match config {
            Config::V01(config) => Self::V01(json::V01::with_config(config.clone(), rng)?),
            Config::V04(config) => Self::V04(v04::V04::with_config(config.clone(), rng)?),
            Config::V04Json(config) => {
                Self::V04Json(json::V04Json::with_config(config.clone(), rng)?)
            }
            Config::V05(config) => Self::V05(v05::V05::with_config(config.clone(), rng)?),
            Config::V07(config) => Self::V07(v07::V07::with_config(config.clone(), rng)?),
            Config::V1(config) => Self::V1(v1::V1::with_config(config.clone(), rng)?),
            Config::AgentPayload(config) => Self::AgentPayload(
                agent_payload::AgentPayload::with_config(config.clone(), rng)?,
            ),
        })
    }
}

impl crate::Serialize for Serializer {
    fn to_bytes<W, R>(
        &mut self,
        rng: R,
        max_bytes: usize,
        writer: &mut W,
    ) -> Result<(), crate::Error>
    where
        W: std::io::Write,
        R: rand::Rng + Sized,
    {
        match self {
            Serializer::V01(ser) => ser.to_bytes(rng, max_bytes, writer),
            Serializer::V04(ser) => ser.to_bytes(rng, max_bytes, writer),
            Serializer::V04Json(ser) => ser.to_bytes(rng, max_bytes, writer),
            Serializer::V05(ser) => ser.to_bytes(rng, max_bytes, writer),
            Serializer::V07(ser) => ser.to_bytes(rng, max_bytes, writer),
            Serializer::V1(ser) => ser.to_bytes(rng, max_bytes, writer),
            Serializer::AgentPayload(ser) => ser.to_bytes(rng, max_bytes, writer),
        }
    }

    fn data_points_generated(&self) -> Option<u64> {
        match self {
            Serializer::V01(ser) => ser.data_points_generated(),
            Serializer::V04(ser) => ser.data_points_generated(),
            Serializer::V04Json(ser) => ser.data_points_generated(),
            Serializer::V05(ser) => ser.data_points_generated(),
            Serializer::V07(ser) => ser.data_points_generated(),
            Serializer::V1(ser) => ser.data_points_generated(),
            Serializer::AgentPayload(ser) => ser.data_points_generated(),
        }
    }
}

/// Return the sampling priority that a trace chunk carries.
///
/// v0.4 sets the priority as a metric of the root span, which the v0.4 generator places first.
/// Chunk-based formats carry it on the chunk instead, or `PRIORITY_NONE` when the root span has
/// none.
#[expect(
    clippy::cast_possible_truncation,
    reason = "priority metrics originate from i32 weights"
)]
fn root_priority(spans: &[v04::Span<'_>]) -> i32 {
    spans
        .first()
        .and_then(|span| span.metrics.get(v04::SAMPLING_PRIORITY_KEY))
        .map_or(PRIORITY_NONE, |priority| *priority as i32)
}

/// Draw an owned string of `length` bytes from `pool`.
fn text<R: Rng + ?Sized>(
    pool: &RandomStringPool,
    rng: &mut R,
    length: usize,
) -> Result<String, Error> {
    pool.of_size(rng, length)
        .map(str::to_owned)
        .ok_or(Error::StringGenerate)
}

/// Draw a string of `length` not already in `seen`, redrawing on collision.
fn unique_text<R: Rng + ?Sized>(
    pool: &RandomStringPool,
    rng: &mut R,
    length: usize,
    seen: &mut BTreeSet<String>,
) -> Result<String, Error> {
    for _ in 0..MAX_UNIQUE_ATTEMPTS {
        let candidate = text(pool, rng, length)?;
        if seen.insert(candidate.clone()) {
            return Ok(candidate);
        }
    }
    Err(Error::StringGenerate)
}
