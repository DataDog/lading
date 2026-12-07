//! Datadog Trace Agent v0.5 endpoint payload implementation.
//!
//! This module generates payloads compatible with the `/v0.5/traces`
//! endpoint. A v0.5 payload is a two-element `MessagePack` array: a dictionary
//! of strings, then the traces. Each span is a 12-element array in which every
//! string is an index into the dictionary:
//!
//! ```text
//! [service, name, resource, trace_id, span_id, parent_id, start, duration,
//!  error, {meta key: meta value}, {metric key: f64}, type]
//! ```
//!
//! The dictionary holds each distinct string once, in order of first use, so
//! payloads are smaller the more strings repeat. Spans come from the v0.4
//! generator and take its configuration. Set its `*_cardinality` fields to
//! make tag and metric keys repeat as they do for real tracers. v0.5 has no
//! place for `meta_struct`, span links or span events.
//!
//! Implemented with reference to `decoder_v05.go` and `version.go` at Agent
//! version 8470ce76a1e42170c268fa721f357ab41addadde.

use std::{collections::BTreeMap, io::Write};

use rand::Rng;

use super::{msgpack, v04};
use crate::{Error, Generator};

/// Number of elements in a v0.5 span array.
const SPAN_FIELDS: usize = 12;

/// v0.5 payload generator.
#[derive(Debug, Clone)]
pub struct V05 {
    traces: v04::V04,
    last_span_count: u64,
}

impl V05 {
    /// Create a new v0.5 payload generator with the v0.4 span configuration.
    ///
    /// # Errors
    ///
    /// Returns error if string generation from the string pool fails.
    pub fn with_config<R>(config: v04::Config, rng: &mut R) -> Result<Self, Error>
    where
        R: Rng,
    {
        Ok(Self {
            traces: v04::V04::with_config(config, rng)?,
            last_span_count: 0,
        })
    }
}

/// The v0.5 string dictionary, in order of first use.
#[derive(Debug, Default)]
struct Dictionary<'a> {
    strings: Vec<&'a str>,
    indexes: BTreeMap<&'a str, u32>,
    /// Encoded size of `strings`, headers included.
    encoded_len: usize,
}

impl<'a> Dictionary<'a> {
    /// Return the index of `value`, adding it if it is new.
    fn intern(&mut self, value: &'a str) -> Result<u32, Error> {
        if let Some(index) = self.indexes.get(value) {
            return Ok(*index);
        }
        let index = u32::try_from(self.strings.len()).map_err(|_| Error::Serialize)?;
        self.strings.push(value);
        self.indexes.insert(value, index);
        self.encoded_len += msgpack::str_len(value.len());
        Ok(index)
    }

    /// Drop every string added after the dictionary held `len` strings.
    fn truncate(&mut self, len: usize) {
        for value in self.strings.drain(len..) {
            self.indexes.remove(value);
            self.encoded_len -= msgpack::str_len(value.len());
        }
    }

    /// Return the encoded size of the dictionary array.
    fn array_len(&self) -> usize {
        msgpack::array_header_len(self.strings.len()) + self.encoded_len
    }
}

/// Append `spans` to `out` as a v0.5 trace, interning its strings.
fn encode_trace<'a>(
    dictionary: &mut Dictionary<'a>,
    spans: &[v04::Span<'a>],
    out: &mut Vec<u8>,
) -> Result<(), Error> {
    msgpack::write_array_len(out, spans.len())?;
    for span in spans {
        msgpack::write_array_len(out, SPAN_FIELDS)?;
        for value in [span.service, span.name, span.resource] {
            msgpack::write_uint(out, u64::from(dictionary.intern(value)?))?;
        }
        msgpack::write_uint(out, span.trace_id)?;
        msgpack::write_uint(out, span.span_id)?;
        msgpack::write_uint(out, span.parent_id)?;
        msgpack::write_sint(out, span.start)?;
        msgpack::write_sint(out, span.duration)?;
        msgpack::write_sint(out, i64::from(span.error))?;
        msgpack::write_map_len(out, span.meta.len())?;
        for (key, value) in &span.meta {
            msgpack::write_uint(out, u64::from(dictionary.intern(key)?))?;
            msgpack::write_uint(out, u64::from(dictionary.intern(value)?))?;
        }
        msgpack::write_map_len(out, span.metrics.len())?;
        for (key, value) in &span.metrics {
            msgpack::write_uint(out, u64::from(dictionary.intern(key)?))?;
            msgpack::write_f64(out, *value)?;
        }
        msgpack::write_uint(out, u64::from(dictionary.intern(span.kind)?))?;
    }
    Ok(())
}

impl crate::Serialize for V05 {
    fn to_bytes<W, R>(&mut self, mut rng: R, max_bytes: usize, writer: &mut W) -> Result<(), Error>
    where
        R: Rng + Sized,
        W: Write,
    {
        self.last_span_count = 0;
        if max_bytes == 0 {
            return Ok(());
        }

        // Encode traces one at a time, keeping a trace only if the whole
        // payload still fits. The dictionary and the traces array grow
        // together, so the exact size is known without re-encoding.
        let mut dictionary = Dictionary::default();
        let mut body = Vec::with_capacity(max_bytes);
        let mut trace_count = 0;
        let mut span_count = 0;
        loop {
            let trace = self.traces.generate(&mut rng)?;
            let dictionary_mark = dictionary.strings.len();
            let body_mark = body.len();
            encode_trace(&mut dictionary, &trace.spans, &mut body)?;
            let total = msgpack::array_header_len(2)
                + dictionary.array_len()
                + msgpack::array_header_len(trace_count + 1)
                + body.len();
            if total > max_bytes {
                dictionary.truncate(dictionary_mark);
                body.truncate(body_mark);
                break;
            }
            trace_count += 1;
            span_count += trace.spans.len() as u64;
        }

        // A budget smaller than one complete trace produces no block, not an
        // empty payload that could be mistaken for useful traffic.
        if trace_count == 0 {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(max_bytes);
        msgpack::write_array_len(&mut buf, 2)?;
        msgpack::write_array_len(&mut buf, dictionary.strings.len())?;
        for value in &dictionary.strings {
            msgpack::write_str(&mut buf, value)?;
        }
        msgpack::write_array_len(&mut buf, trace_count)?;
        buf.extend_from_slice(&body);
        writer.write_all(&buf)?;
        self.last_span_count = span_count;
        Ok(())
    }

    fn data_points_generated(&self) -> Option<u64> {
        Some(self.last_span_count)
    }
}

#[cfg(test)]
mod test {
    use std::collections::{BTreeMap, BTreeSet};

    use proptest::prelude::*;
    use rand::{SeedableRng, rngs::SmallRng};

    use super::V05;
    use crate::{Generator, Serialize, common::config::ConfRange, trace_agent::v04};

    /// A decoded v0.5 span: dictionary references and values, by position.
    type Span = (
        u32,
        u32,
        u32,
        u64,
        u64,
        u64,
        i64,
        i64,
        i32,
        BTreeMap<u32, u32>,
        BTreeMap<u32, f64>,
        u32,
    );

    fn config(cardinality: Option<u32>) -> v04::Config {
        v04::Config {
            contexts: ConfRange::Constant(4),
            spans_per_trace: ConfRange::Inclusive { min: 1, max: 8 },
            tags_per_span: ConfRange::Inclusive { min: 0, max: 6 },
            metrics_per_span: ConfRange::Inclusive { min: 0, max: 3 },
            tag_key_cardinality: cardinality,
            tag_value_cardinality: cardinality,
            metric_key_cardinality: cardinality,
            ..v04::Config::default()
        }
    }

    proptest! {
        /// For all seeds and budgets: the payload is at most `max_bytes`.
        #[test]
        fn payload_not_exceed_max_bytes(seed: u64, max_bytes: u16) {
            let max_bytes = max_bytes as usize;
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut generator = V05::with_config(v04::Config::default(), &mut rng)?;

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
            let mut first = V05::with_config(config(Some(8)), &mut first_rng)?;
            let mut second = V05::with_config(config(Some(8)), &mut second_rng)?;
            let mut first_bytes = Vec::new();
            let mut second_bytes = Vec::new();
            first.to_bytes(&mut first_rng, max_bytes, &mut first_bytes)?;
            second.to_bytes(&mut second_rng, max_bytes, &mut second_bytes)?;
            prop_assert_eq!(first_bytes, second_bytes);
        }

        /// For all seeds and budgets: the payload decodes as v0.5, every
        /// dictionary string is distinct, every reference is in the
        /// dictionary, and resolving the references yields exactly the spans
        /// the v0.4 generator produces from the same seed.
        #[test]
        fn payload_round_trips_to_v04_spans(
            seed: u64,
            max_bytes in 0usize..32_768,
            cardinality in prop::option::of(1u32..16),
        ) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut generator = V05::with_config(config(cardinality), &mut rng)?;
            let mut bytes = Vec::new();
            generator.to_bytes(&mut rng, max_bytes, &mut bytes)?;
            prop_assert!(bytes.len() <= max_bytes);
            if bytes.is_empty() {
                prop_assert_eq!(generator.data_points_generated(), Some(0));
                return Ok(());
            }

            let (dictionary, traces): (Vec<String>, Vec<Vec<Span>>) = rmp_serde::from_slice(&bytes)?;
            let distinct: BTreeSet<&String> = dictionary.iter().collect();
            prop_assert_eq!(distinct.len(), dictionary.len());
            let resolve = |index: u32| -> Result<&str, TestCaseError> {
                dictionary
                    .get(index as usize)
                    .map(String::as_str)
                    .ok_or_else(|| TestCaseError::fail(format!("reference {index} is outside the dictionary")))
            };

            let mut expected_rng = SmallRng::seed_from_u64(seed);
            let expected = v04::V04::with_config(config(cardinality), &mut expected_rng)?;
            let mut span_count = 0;
            for trace in &traces {
                let expected_trace = expected.generate(&mut expected_rng)?;
                prop_assert_eq!(trace.len(), expected_trace.spans.len());
                for (span, expected_span) in trace.iter().zip(&expected_trace.spans) {
                    prop_assert_eq!(resolve(span.0)?, expected_span.service);
                    prop_assert_eq!(resolve(span.1)?, expected_span.name);
                    prop_assert_eq!(resolve(span.2)?, expected_span.resource);
                    prop_assert_eq!(span.3, expected_span.trace_id);
                    prop_assert_eq!(span.4, expected_span.span_id);
                    prop_assert_eq!(span.5, expected_span.parent_id);
                    prop_assert_eq!(span.6, expected_span.start);
                    prop_assert_eq!(span.7, expected_span.duration);
                    prop_assert_eq!(span.8, expected_span.error);
                    let meta = span
                        .9
                        .iter()
                        .map(|(key, value)| Ok((resolve(*key)?, resolve(*value)?)))
                        .collect::<Result<BTreeMap<_, _>, TestCaseError>>()?;
                    prop_assert_eq!(&meta, &expected_span.meta);
                    let metrics = span
                        .10
                        .iter()
                        .map(|(key, value)| Ok((resolve(*key)?, *value)))
                        .collect::<Result<BTreeMap<_, _>, TestCaseError>>()?;
                    prop_assert_eq!(&metrics, &expected_span.metrics);
                    prop_assert_eq!(resolve(span.11)?, expected_span.kind);
                    span_count += 1;
                }
            }
            prop_assert_eq!(generator.data_points_generated(), Some(span_count));
        }

        /// For all seeds: with a fixed tag and metric cardinality c and
        /// `contexts` = 4, the dictionary holds at most 4 * 4 + 3 * c strings,
        /// however many spans the payload carries.
        #[test]
        fn dictionary_is_bounded_by_cardinality(seed: u64, cardinality in 1u32..16) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut generator = V05::with_config(config(Some(cardinality)), &mut rng)?;
            let mut bytes = Vec::new();
            generator.to_bytes(&mut rng, 65_536, &mut bytes)?;
            let (dictionary, _): (Vec<String>, Vec<Vec<Span>>) = rmp_serde::from_slice(&bytes)?;
            prop_assert!(dictionary.len() <= (16 + 3 * cardinality) as usize);
        }
    }
}
