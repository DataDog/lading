//! Datadog Trace Agent v0.7 endpoint payload implementation.
//!
//! This module generates payloads compatible with the `/v0.7/traces`
//! endpoint. A v0.7 payload is one `MessagePack` `TracerPayload` map, as
//! `tracer_payload.proto` defines it: the identity of the tracer that sent it
//! (`container_id`, language, tracer and application versions, `runtime_id`,
//! `env`, `hostname` and `tags`) and the trace chunks. Each chunk carries one
//! trace's spans with its sampling `priority`, `origin`, `tags` and
//! `dropped_trace` flag.
//!
//! Spans come from the v0.4 generator and take its configuration, which is
//! nested under `traces`. This module then adds the span fields that v0.4
//! generation leaves empty: `meta_struct`, `span_links` and `span_events`.
//!
//! Implemented with reference to `tracer_payload.proto`, `span.proto` and
//! their `msgp` codecs at Agent version
//! 8470ce76a1e42170c268fa721f357ab41addadde.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
};

use rand::{Rng, RngExt};
use serde::{Deserialize, Serialize};

use super::{msgpack, root_priority, text, unique_text, v04};
use crate::{Error, Generator, common::config::ConfRange};

/// Upper bound on `tracers`, keeping precomputed identities small.
const MAX_TRACERS: u32 = 100_000;

// Identity string lengths. Receivers act on cardinality, not length, so these
// are fixed.
const CONTAINER_ID_LENGTH: usize = 64;
const RUNTIME_ID_LENGTH: usize = 36;
const LANGUAGE_LENGTH: usize = 8;
const VERSION_LENGTH: usize = 8;
const ENV_LENGTH: usize = 8;
const HOST_NAME_LENGTH: usize = 16;

/// Upper bound on the length of chunk origins, W3C tracestates and span event
/// names.
const MAX_SHORT_TEXT_LENGTH: usize = 32;
/// Upper bound on the number of elements of an array span event attribute.
const MAX_ARRAY_ATTRIBUTE_LENGTH: usize = 3;
/// Bit 31 of W3C trace flags, which `span.proto` requires when flags are set.
const FLAGS_SET_BIT: u32 = 1 << 31;
/// Number of fields of the encoded `TracerPayload` map.
const TRACER_PAYLOAD_FIELDS: usize = 10;

/// Configuration validation error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    /// The nested span configuration is invalid.
    Traces(v04::ConfigError),
    /// A range is invalid (min > max).
    InvalidRange,
    /// `tracers` may be zero.
    ZeroValue,
    /// `tracers` exceeds the maximum allowed value.
    TooManyTracers,
    /// `dropped_trace_rate` is not finite or outside [0.0, 1.0].
    InvalidDroppedTraceRate,
}

/// Configuration for v0.7 trace payload generation.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Number of distinct tracer identities. Each payload comes from one
    /// tracer.
    pub tracers: ConfRange<u32>,
    /// Number of tags of each tracer, set as the payload `tags`.
    pub tags_per_payload: ConfRange<u8>,
    /// Number of tags of each trace chunk.
    pub tags_per_chunk: ConfRange<u8>,
    /// Probability of a chunk having `dropped_trace` set, which marks a trace
    /// that the tracer sent only for its statistics.
    pub dropped_trace_rate: f32,
    /// Number of `meta_struct` entries per span.
    pub meta_struct_per_span: ConfRange<u8>,
    /// Number of span links per span.
    pub span_links_per_span: ConfRange<u8>,
    /// Number of span events per span.
    pub span_events_per_span: ConfRange<u8>,
    /// Number of attributes of each span link and span event.
    pub attributes_per_link_and_event: ConfRange<u8>,
    /// Span settings, shared with the v0.4 variant.
    pub traces: v04::Config,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            tracers: ConfRange::Inclusive { min: 1, max: 10 },
            tags_per_payload: ConfRange::Inclusive { min: 0, max: 4 },
            tags_per_chunk: ConfRange::Inclusive { min: 0, max: 2 },
            dropped_trace_rate: 0.0,
            meta_struct_per_span: ConfRange::Inclusive { min: 0, max: 1 },
            span_links_per_span: ConfRange::Inclusive { min: 0, max: 1 },
            span_events_per_span: ConfRange::Inclusive { min: 0, max: 2 },
            attributes_per_link_and_event: ConfRange::Inclusive { min: 0, max: 4 },
            traces: v04::Config::default(),
        }
    }
}

impl Config {
    /// Validate configuration parameters.
    ///
    /// # Errors
    ///
    /// Returns a `ConfigError` if the span configuration, a range, `tracers`
    /// or `dropped_trace_rate` is invalid.
    pub fn valid(&self) -> Result<(), ConfigError> {
        self.traces.valid().map_err(ConfigError::Traces)?;
        if !self.tracers.valid().0 {
            return Err(ConfigError::InvalidRange);
        }
        if self.tracers.start() == 0 {
            return Err(ConfigError::ZeroValue);
        }
        if self.tracers.end() > MAX_TRACERS {
            return Err(ConfigError::TooManyTracers);
        }
        let ranges = [
            &self.tags_per_payload,
            &self.tags_per_chunk,
            &self.meta_struct_per_span,
            &self.span_links_per_span,
            &self.span_events_per_span,
            &self.attributes_per_link_and_event,
        ];
        for range in ranges {
            if !range.valid().0 {
                return Err(ConfigError::InvalidRange);
            }
        }
        if !self.dropped_trace_rate.is_finite() || !(0.0..=1.0).contains(&self.dropped_trace_rate) {
            return Err(ConfigError::InvalidDroppedTraceRate);
        }
        Ok(())
    }
}

/// A trace chunk, matching `TraceChunk` in `tracer_payload.proto`.
#[derive(Debug, Serialize)]
struct TraceChunk<'a> {
    priority: i32,
    origin: &'a str,
    spans: Vec<v04::Span<'a>>,
    tags: BTreeMap<&'a str, &'a str>,
    dropped_trace: bool,
}

/// A precomputed tracer identity, encoded around the chunks array.
#[derive(Debug, Clone)]
struct Tracer {
    /// The map header, the identity fields that precede `chunks`, and the
    /// `chunks` key.
    prefix: Vec<u8>,
    /// The fields that follow `chunks`.
    suffix: Vec<u8>,
}

/// v0.7 payload generator.
#[derive(Debug, Clone)]
pub struct V07 {
    config: Config,
    traces: v04::V04,
    tracers: Vec<Tracer>,
    last_span_count: u64,
}

impl V07 {
    /// Create a new v0.7 payload generator, precomputing its tracer
    /// identities.
    ///
    /// # Errors
    ///
    /// Returns error if configuration validation or string generation fails.
    pub fn with_config<R>(config: Config, rng: &mut R) -> Result<Self, Error>
    where
        R: Rng,
    {
        config
            .valid()
            .map_err(|error| Error::Validation(format!("invalid v0.7 configuration: {error:?}")))?;
        let traces = v04::V04::with_config(config.traces.clone(), rng)?;

        let tracer_count = config.tracers.sample(rng) as usize;
        // Container and runtime IDs identify a tracer, so they are distinct;
        // otherwise the configured cardinality would not be met.
        let mut container_ids = BTreeSet::new();
        let mut runtime_ids = BTreeSet::new();
        let mut identities = Vec::with_capacity(tracer_count);
        for _ in 0..tracer_count {
            let pool = traces.string_pool();
            let container_id = unique_text(pool, rng, CONTAINER_ID_LENGTH, &mut container_ids)?;
            let language_name = text(pool, rng, LANGUAGE_LENGTH)?;
            let language_version = text(pool, rng, VERSION_LENGTH)?;
            let tracer_version = text(pool, rng, VERSION_LENGTH)?;
            let runtime_id = unique_text(pool, rng, RUNTIME_ID_LENGTH, &mut runtime_ids)?;
            let tag_count = config.tags_per_payload.sample(rng);
            let tags: BTreeMap<&str, &str> = (0..tag_count).map(|_| traces.tag(rng)).collect();
            let env = text(pool, rng, ENV_LENGTH)?;
            let hostname = text(pool, rng, HOST_NAME_LENGTH)?;
            let app_version = text(pool, rng, VERSION_LENGTH)?;

            // Fields follow the order of the agent's own encoder.
            let mut prefix = Vec::new();
            msgpack::write_map_len(&mut prefix, TRACER_PAYLOAD_FIELDS)?;
            write_field(&mut prefix, "container_id", &container_id)?;
            write_field(&mut prefix, "language_name", &language_name)?;
            write_field(&mut prefix, "language_version", &language_version)?;
            write_field(&mut prefix, "tracer_version", &tracer_version)?;
            write_field(&mut prefix, "runtime_id", &runtime_id)?;
            msgpack::write_str(&mut prefix, "chunks")?;

            let mut suffix = Vec::new();
            msgpack::write_str(&mut suffix, "tags")?;
            msgpack::write_map_len(&mut suffix, tags.len())?;
            for (key, value) in &tags {
                msgpack::write_str(&mut suffix, key)?;
                msgpack::write_str(&mut suffix, value)?;
            }
            write_field(&mut suffix, "env", &env)?;
            write_field(&mut suffix, "hostname", &hostname)?;
            write_field(&mut suffix, "app_version", &app_version)?;

            identities.push(Tracer { prefix, suffix });
        }

        Ok(Self {
            config,
            traces,
            tracers: identities,
            last_span_count: 0,
        })
    }

    /// Add `meta_struct` entries, span links and span events to `spans`.
    fn extend_spans<'a, R>(&'a self, rng: &mut R, spans: &mut [v04::Span<'a>]) -> Result<(), Error>
    where
        R: Rng + ?Sized,
    {
        for span in spans {
            for _ in 0..self.config.meta_struct_per_span.sample(rng) {
                // Tracers encode `meta_struct` values as MessagePack, so
                // consumers that decode them accept these.
                let (key, value) = self.traces.tag(rng);
                let mut encoded = Vec::with_capacity(msgpack::str_len(value.len()));
                msgpack::write_str(&mut encoded, value)?;
                span.meta_struct.insert(key, encoded);
            }

            for _ in 0..self.config.span_links_per_span.sample(rng) {
                let trace_id = rng.random();
                let trace_id_high = if rng.random() { rng.random() } else { 0 };
                let span_id = rng.random();
                let attributes = self.string_attributes(rng);
                let tracestate = self.short_text(rng);
                let flags = if rng.random() {
                    rng.random::<u32>() | FLAGS_SET_BIT
                } else {
                    0
                };
                span.span_links.push(v04::SpanLink {
                    trace_id,
                    trace_id_high,
                    span_id,
                    attributes,
                    tracestate,
                    flags,
                });
            }

            for _ in 0..self.config.span_events_per_span.sample(rng) {
                // Events happen during their span. The v0.4 generator keeps
                // `start + duration` within `i64`, and `start` positive.
                let offset = rng.random_range(0..=span.duration.max(0));
                let time_unix_nano = span.start.saturating_add(offset).unsigned_abs();
                let name = self.short_text(rng);
                let mut attributes = BTreeMap::new();
                for _ in 0..self.config.attributes_per_link_and_event.sample(rng) {
                    let (key, value) = self.traces.tag(rng);
                    attributes.insert(key, self.any_value(rng, value));
                }
                span.span_events.push(v04::SpanEvent {
                    time_unix_nano,
                    name,
                    attributes,
                });
            }
        }
        Ok(())
    }

    /// Draw string attributes for a span link.
    fn string_attributes<'a, R>(&'a self, rng: &mut R) -> BTreeMap<&'a str, &'a str>
    where
        R: Rng + ?Sized,
    {
        (0..self.config.attributes_per_link_and_event.sample(rng))
            .map(|_| self.traces.tag(rng))
            .collect()
    }

    /// Draw a span event attribute of any type. String values are `text`.
    fn any_value<'a, R>(&'a self, rng: &mut R, text: &'a str) -> v04::AttributeValue<'a>
    where
        R: Rng + ?Sized,
    {
        let kind = rng.random_range(0..=4);
        if kind < 4 {
            return scalar_value(rng, kind, text);
        }
        let element_kind = rng.random_range(0..=3);
        let length = rng.random_range(1..=MAX_ARRAY_ATTRIBUTE_LENGTH);
        let values = (0..length)
            .map(|_| {
                let (_, text) = self.traces.tag(rng);
                scalar_value(rng, element_kind, text)
            })
            .collect();
        v04::AttributeValue {
            kind,
            array_value: Some(v04::AttributeArray { values }),
            ..v04::AttributeValue::default()
        }
    }

    /// Draw a string of up to `MAX_SHORT_TEXT_LENGTH` bytes, possibly empty.
    fn short_text<'a, R>(&'a self, rng: &mut R) -> &'a str
    where
        R: Rng + ?Sized,
    {
        let length = rng.random_range(0..=MAX_SHORT_TEXT_LENGTH);
        self.traces.string_pool().of_size(rng, length).unwrap_or("")
    }
}

/// Draw a scalar span event attribute of `kind`: 0 string, 1 bool, 2 int, 3
/// double. String values are `text`.
fn scalar_value<'a, R>(rng: &mut R, kind: u8, text: &'a str) -> v04::AttributeValue<'a>
where
    R: Rng + ?Sized,
{
    let mut value = v04::AttributeValue {
        kind,
        ..v04::AttributeValue::default()
    };
    match kind {
        0 => value.string_value = Some(text),
        1 => value.bool_value = Some(rng.random()),
        2 => value.int_value = Some(rng.random()),
        _ => value.double_value = Some(rng.random()),
    }
    value
}

/// Write a string-valued map entry.
fn write_field(out: &mut Vec<u8>, key: &str, value: &str) -> Result<(), Error> {
    msgpack::write_str(out, key)?;
    msgpack::write_str(out, value)
}

impl crate::Serialize for V07 {
    fn to_bytes<W, R>(&mut self, mut rng: R, max_bytes: usize, writer: &mut W) -> Result<(), Error>
    where
        R: Rng + Sized,
        W: Write,
    {
        self.last_span_count = 0;
        if max_bytes == 0 {
            return Ok(());
        }

        let tracer = &self.tracers[rng.random_range(0..self.tracers.len())];
        let identity_len = tracer.prefix.len() + tracer.suffix.len();

        // Encode chunks one at a time, keeping a chunk only if the whole
        // payload still fits. The identity is precomputed and chunks are
        // independent, so the exact size is known without re-encoding.
        let mut chunks = Vec::with_capacity(max_bytes);
        let mut chunk_count = 0;
        let mut span_count = 0;
        loop {
            let mut trace = self.traces.generate(&mut rng)?;
            self.extend_spans(&mut rng, &mut trace.spans)?;
            let priority = root_priority(&trace.spans);
            let origin = self.short_text(&mut rng);
            let tags = (0..self.config.tags_per_chunk.sample(&mut rng))
                .map(|_| self.traces.tag(&mut rng))
                .collect();
            let dropped_trace = rng.random::<f32>() < self.config.dropped_trace_rate;
            let chunk = TraceChunk {
                priority,
                origin,
                spans: trace.spans,
                tags,
                dropped_trace,
            };

            let mark = chunks.len();
            chunk.serialize(&mut rmp_serde::Serializer::new(&mut chunks).with_struct_map())?;
            let total = identity_len + msgpack::array_header_len(chunk_count + 1) + chunks.len();
            if total > max_bytes {
                chunks.truncate(mark);
                break;
            }
            chunk_count += 1;
            span_count += chunk.spans.len() as u64;
        }

        // A budget smaller than one complete trace produces no block, not an
        // empty payload that could be mistaken for useful traffic.
        if chunk_count == 0 {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(max_bytes);
        buf.extend_from_slice(&tracer.prefix);
        msgpack::write_array_len(&mut buf, chunk_count)?;
        buf.extend_from_slice(&chunks);
        buf.extend_from_slice(&tracer.suffix);
        writer.write_all(&buf)?;
        self.last_span_count = span_count;
        Ok(())
    }

    fn data_points_generated(&self) -> Option<u64> {
        Some(self.last_span_count)
    }
}

#[cfg(test)]
mod test;
