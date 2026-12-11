//! Invariants for v0.7 configuration and serialization.
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU32,
};

use proptest::prelude::*;
use rand::{SeedableRng, rngs::SmallRng};
use serde::{Deserialize, de};
use serde_yaml::with::singleton_map_recursive;

use super::{Config, ConfigError, FLAGS_SET_BIT, V07};
use crate::{
    Serialize,
    block::Cache,
    common::config::ConfRange,
    trace_agent::{self, PRIORITY_NONE, v04},
};

/// A decoded `TracerPayload`. Unknown fields fail decoding, so every field the
/// generator writes is checked against `tracer_payload.proto`'s names.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TracerPayload {
    container_id: String,
    language_name: String,
    language_version: String,
    tracer_version: String,
    runtime_id: String,
    chunks: Vec<TraceChunk>,
    tags: BTreeMap<String, String>,
    env: String,
    hostname: String,
    app_version: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TraceChunk {
    priority: i32,
    origin: String,
    spans: Vec<Span>,
    tags: BTreeMap<String, String>,
    dropped_trace: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_field_names,
    reason = "field names match span.proto exactly"
)]
struct Span {
    service: String,
    name: String,
    resource: String,
    trace_id: u64,
    span_id: u64,
    parent_id: u64,
    start: i64,
    duration: i64,
    error: i32,
    #[serde(default)]
    meta: BTreeMap<String, String>,
    #[serde(default)]
    metrics: BTreeMap<String, f64>,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    meta_struct: BTreeMap<String, Bin>,
    #[serde(default)]
    span_links: Vec<SpanLink>,
    #[serde(default)]
    span_events: Vec<SpanEvent>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpanLink {
    #[expect(dead_code, reason = "decoded to check the field name")]
    trace_id: u64,
    #[serde(default)]
    #[expect(dead_code, reason = "decoded to check the field name")]
    trace_id_high: u64,
    #[expect(dead_code, reason = "decoded to check the field name")]
    span_id: u64,
    #[serde(default)]
    attributes: BTreeMap<String, String>,
    #[serde(default)]
    tracestate: String,
    #[serde(default)]
    flags: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpanEvent {
    time_unix_nano: u64,
    #[expect(dead_code, reason = "decoded to check the field name")]
    name: String,
    attributes: BTreeMap<String, AnyValue>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AnyValue {
    #[serde(rename = "type")]
    kind: u8,
    string_value: Option<String>,
    bool_value: Option<bool>,
    int_value: Option<i64>,
    double_value: Option<f64>,
    array_value: Option<AnyArray>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AnyArray {
    values: Vec<AnyValue>,
}

/// A `MessagePack` `bin` value. Decoding fails on any other type, such as the
/// array of integers serde writes for a plain `Vec<u8>`.
#[derive(Debug)]
struct Bin(Vec<u8>);

impl<'de> Deserialize<'de> for Bin {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        struct Visitor;
        impl de::Visitor<'_> for Visitor {
            type Value = Bin;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("MessagePack bin")
            }
            fn visit_bytes<E>(self, bytes: &[u8]) -> Result<Bin, E> {
                Ok(Bin(bytes.to_vec()))
            }
        }
        deserializer.deserialize_bytes(Visitor)
    }
}

impl AnyValue {
    /// Return true if exactly the value field that `kind` selects is set.
    fn is_well_typed(&self) -> bool {
        let set = [
            self.string_value.is_some(),
            self.bool_value.is_some(),
            self.int_value.is_some(),
            self.double_value.is_some(),
            self.array_value.is_some(),
        ];
        set.iter().filter(|set| **set).count() == 1
            && set.get(usize::from(self.kind)) == Some(&true)
    }
}

fn config(tracers: u32, extras: u8) -> Config {
    Config {
        tracers: ConfRange::Constant(tracers),
        tags_per_payload: ConfRange::Inclusive { min: 0, max: 3 },
        tags_per_chunk: ConfRange::Inclusive { min: 0, max: 3 },
        dropped_trace_rate: 0.5,
        meta_struct_per_span: ConfRange::Inclusive {
            min: 0,
            max: extras,
        },
        span_links_per_span: ConfRange::Inclusive {
            min: 0,
            max: extras,
        },
        span_events_per_span: ConfRange::Inclusive {
            min: 0,
            max: extras,
        },
        attributes_per_link_and_event: ConfRange::Inclusive { min: 0, max: 4 },
        traces: v04::Config {
            contexts: ConfRange::Constant(4),
            spans_per_trace: ConfRange::Inclusive { min: 1, max: 8 },
            tags_per_span: ConfRange::Inclusive { min: 0, max: 4 },
            metrics_per_span: ConfRange::Inclusive { min: 0, max: 2 },
            tag_key_length: ConfRange::Inclusive { min: 1, max: 16 },
            tag_value_length: ConfRange::Inclusive { min: 0, max: 16 },
            ..v04::Config::default()
        },
    }
}

proptest! {
    /// For all seeds and budgets: the payload is at most `max_bytes`.
    #[test]
    fn payload_not_exceed_max_bytes(seed: u64, max_bytes: u16) {
        let max_bytes = max_bytes as usize;
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut generator = V07::with_config(Config::default(), &mut rng)?;

        let mut bytes = Vec::with_capacity(max_bytes);
        generator.to_bytes(&mut rng, max_bytes, &mut bytes)?;
        prop_assert!(bytes.len() <= max_bytes);
    }

    /// For all seeds and budgets: identical configuration and RNG state
    /// produce identical bytes.
    #[test]
    fn payloads_are_deterministic(seed: u64, max_bytes in 0usize..32_768) {
        let mut first_rng = SmallRng::seed_from_u64(seed);
        let mut second_rng = SmallRng::seed_from_u64(seed);
        let mut first = V07::with_config(config(3, 2), &mut first_rng)?;
        let mut second = V07::with_config(config(3, 2), &mut second_rng)?;
        let mut first_bytes = Vec::new();
        let mut second_bytes = Vec::new();
        first.to_bytes(&mut first_rng, max_bytes, &mut first_bytes)?;
        second.to_bytes(&mut second_rng, max_bytes, &mut second_bytes)?;
        prop_assert_eq!(first_bytes, second_bytes);
    }

    /// For all seeds, budgets and priorities: the payload decodes as a v0.7
    /// `TracerPayload` in which every chunk is one complete trace carrying the
    /// root span's priority, every span's extra fields are within the
    /// configured counts and well formed, and the reported data points equal
    /// the decoded spans.
    #[test]
    fn payload_decodes_with_well_formed_chunks(
        seed: u64,
        max_bytes in 0usize..65_536,
        extras in 0u8..3,
        priority in prop::option::of(-1i32..3),
    ) {
        let mut configuration = config(3, extras);
        configuration.traces.priority_weights = priority.map(|priority| BTreeMap::from([(priority, 1)]));
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut generator = V07::with_config(configuration, &mut rng)?;
        let mut bytes = Vec::new();
        generator.to_bytes(&mut rng, max_bytes, &mut bytes)?;
        prop_assert!(bytes.len() <= max_bytes);
        if bytes.is_empty() {
            prop_assert_eq!(generator.data_points_generated(), Some(0));
            return Ok(());
        }

        let payload: TracerPayload = rmp_serde::from_slice(&bytes)?;
        prop_assert_eq!(payload.container_id.len(), super::CONTAINER_ID_LENGTH);
        prop_assert_eq!(payload.runtime_id.len(), super::RUNTIME_ID_LENGTH);
        prop_assert_eq!(payload.language_name.len(), super::LANGUAGE_LENGTH);
        prop_assert_eq!(payload.language_version.len(), super::VERSION_LENGTH);
        prop_assert_eq!(payload.tracer_version.len(), super::VERSION_LENGTH);
        prop_assert_eq!(payload.env.len(), super::ENV_LENGTH);
        prop_assert_eq!(payload.hostname.len(), super::HOST_NAME_LENGTH);
        prop_assert_eq!(payload.app_version.len(), super::VERSION_LENGTH);
        prop_assert!(payload.tags.len() <= 3);
        prop_assert!(!payload.chunks.is_empty());

        let mut span_count = 0;
        for chunk in &payload.chunks {
            prop_assert_eq!(chunk.priority, priority.unwrap_or(PRIORITY_NONE));
            prop_assert!(chunk.origin.len() <= super::MAX_SHORT_TEXT_LENGTH);
            prop_assert!(chunk.tags.len() <= 3);
            prop_assert_eq!(chunk.spans.iter().filter(|span| span.parent_id == 0).count(), 1);
            let trace_id = chunk.spans[0].trace_id;
            for span in &chunk.spans {
                prop_assert_eq!(span.trace_id, trace_id);
                prop_assert!(span.parent_id == 0 || chunk.spans.iter().any(|parent| parent.span_id == span.parent_id));
                for value in [&span.service, &span.name, &span.resource, &span.kind] {
                    prop_assert!(value.len() <= 128);
                }
                prop_assert!(span.error == 0 || span.error == 1);
                prop_assert!(span.start.checked_add(span.duration).is_some());
                prop_assert!(span.meta.len() <= 4);
                // Two metrics, and the root span's priority.
                prop_assert!(span.metrics.len() <= 3);

                prop_assert!(span.meta_struct.len() <= usize::from(extras));
                for value in span.meta_struct.values() {
                    let decoded: String = rmp_serde::from_slice(&value.0)?;
                    prop_assert!(decoded.len() <= 16);
                }

                prop_assert!(span.span_links.len() <= usize::from(extras));
                for link in &span.span_links {
                    prop_assert!(link.flags == 0 || link.flags & FLAGS_SET_BIT != 0);
                    prop_assert!(link.attributes.len() <= 4);
                    prop_assert!(link.tracestate.len() <= super::MAX_SHORT_TEXT_LENGTH);
                }

                prop_assert!(span.span_events.len() <= usize::from(extras));
                for event in &span.span_events {
                    let start = span.start.unsigned_abs();
                    prop_assert!(event.time_unix_nano >= start);
                    prop_assert!(event.time_unix_nano <= start + span.duration.unsigned_abs());
                    prop_assert!(event.attributes.len() <= 4);
                    for value in event.attributes.values() {
                        prop_assert!(value.is_well_typed());
                        if let Some(array) = &value.array_value {
                            prop_assert!(!array.values.is_empty());
                            prop_assert!(array.values.len() <= super::MAX_ARRAY_ATTRIBUTE_LENGTH);
                            let element_kind = array.values[0].kind;
                            for element in &array.values {
                                prop_assert!(element.kind < 4);
                                prop_assert_eq!(element.kind, element_kind);
                                prop_assert!(element.is_well_typed());
                            }
                        }
                    }
                }
                span_count += 1;
            }
        }
        prop_assert_eq!(generator.data_points_generated(), Some(span_count));
    }

    /// For all seeds and tracer counts n: payloads come from at most n
    /// distinct tracer identities.
    #[test]
    fn tracer_identities_are_bounded(seed: u64, tracers in 1u32..6) {
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut generator = V07::with_config(config(tracers, 0), &mut rng)?;
        let mut identities = BTreeSet::new();
        for _ in 0..32 {
            let mut bytes = Vec::new();
            generator.to_bytes(&mut rng, 4096, &mut bytes)?;
            if !bytes.is_empty() {
                let payload: TracerPayload = rmp_serde::from_slice(&bytes)?;
                identities.insert((payload.container_id, payload.runtime_id));
            }
        }
        prop_assert!(identities.len() <= tracers as usize);
    }
}

#[test]
fn dropped_trace_follows_its_rate() {
    for dropped in [false, true] {
        let mut configuration = config(1, 0);
        configuration.dropped_trace_rate = if dropped { 1.0 } else { 0.0 };
        let mut rng = SmallRng::seed_from_u64(3);
        let mut generator = V07::with_config(configuration, &mut rng).unwrap();
        let mut bytes = Vec::new();
        generator.to_bytes(&mut rng, 65_536, &mut bytes).unwrap();
        let payload: TracerPayload = rmp_serde::from_slice(&bytes).unwrap();
        assert!(
            payload
                .chunks
                .iter()
                .all(|chunk| chunk.dropped_trace == dropped)
        );
    }
}

#[test]
fn extras_are_absent_when_configured_to_zero() {
    let mut rng = SmallRng::seed_from_u64(7);
    let mut generator = V07::with_config(config(1, 0), &mut rng).unwrap();
    let mut bytes = Vec::new();
    generator.to_bytes(&mut rng, 65_536, &mut bytes).unwrap();
    let payload: TracerPayload = rmp_serde::from_slice(&bytes).unwrap();
    for span in payload.chunks.iter().flat_map(|chunk| &chunk.spans) {
        assert!(span.meta_struct.is_empty());
        assert!(span.span_links.is_empty());
        assert!(span.span_events.is_empty());
    }
}

#[test]
fn config_validation_rejects_invalid_values() {
    let invalid = [
        (
            Config {
                tracers: ConfRange::Constant(0),
                ..Config::default()
            },
            ConfigError::ZeroValue,
        ),
        (
            Config {
                tracers: ConfRange::Constant(super::MAX_TRACERS + 1),
                ..Config::default()
            },
            ConfigError::TooManyTracers,
        ),
        (
            Config {
                span_links_per_span: ConfRange::Inclusive { min: 2, max: 1 },
                ..Config::default()
            },
            ConfigError::InvalidRange,
        ),
        (
            Config {
                dropped_trace_rate: 1.5,
                ..Config::default()
            },
            ConfigError::InvalidDroppedTraceRate,
        ),
        (
            Config {
                dropped_trace_rate: f32::NAN,
                ..Config::default()
            },
            ConfigError::InvalidDroppedTraceRate,
        ),
    ];
    for (config, error) in invalid {
        assert_eq!(config.valid(), Err(error));
    }
    assert_eq!(Config::default().valid(), Ok(()));
}

#[test]
fn yaml_config_selects_v07_with_its_endpoint() {
    // lading reads its configuration with `singleton_map_recursive`.
    let config: trace_agent::Config =
        singleton_map_recursive::deserialize(serde_yaml::Deserializer::from_str(
            "v0.7:\n  tracers:\n    constant: 2\n  traces:\n    contexts:\n      constant: 10\n",
        ))
        .unwrap();
    assert_eq!(config.endpoint_path(), "/v0.7/traces");
    assert_eq!(config.content_type(), "application/msgpack");
    assert!(config.valid().is_ok());
}

#[test]
fn block_cache_builds_v07_blocks() {
    let mut rng = SmallRng::seed_from_u64(11);
    let cache = Cache::fixed_with_max_overhead(
        &mut rng,
        NonZeroU32::new(256 * 1024).unwrap(),
        64 * 1024,
        &crate::Config::TraceAgent(trace_agent::Config::V07(config(2, 1))),
        0,
    )
    .unwrap();
    let mut handle = cache.handle();
    let block = cache.advance(&mut handle);
    let payload: TracerPayload = rmp_serde::from_slice(&block.bytes).unwrap();
    assert!(!payload.chunks.is_empty());
}
