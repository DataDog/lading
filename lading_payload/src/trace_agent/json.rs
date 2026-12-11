//! Datadog Trace Agent JSON endpoint payload implementations.
//!
//! Tracing libraries may send JSON instead of `MessagePack`. The agent accepts
//! two JSON shapes:
//!
//! - [`V04Json`]: an array of traces, each an array of spans, as `/v0.2/traces`,
//!   `/v0.3/traces` and `/v0.4/traces` accept with `Content-Type:
//!   application/json`.
//! - [`V01`]: a flat array of spans, as `/v0.1/spans` and `/spans` accept. The
//!   agent groups the spans into traces by trace ID.
//!
//! Spans come from the v0.4 generator and take its configuration. A trace is
//! never split across payloads, so a v0.1 payload holds every span of each
//! trace it carries.
//!
//! Implemented with reference to `api.go` and `version.go` at Agent version
//! 8470ce76a1e42170c268fa721f357ab41addadde.

use std::io::Write;

use rand::Rng;

use super::v04;
use crate::{Error, Generator};

/// Generator of JSON `[][]Span` payloads.
#[derive(Debug, Clone)]
pub struct V04Json {
    traces: v04::V04,
    last_span_count: u64,
}

/// Generator of JSON `[]Span` payloads.
#[derive(Debug, Clone)]
pub struct V01 {
    traces: v04::V04,
    last_span_count: u64,
}

impl V04Json {
    /// Create a new JSON `[][]Span` payload generator with the v0.4 span
    /// configuration.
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

impl V01 {
    /// Create a new JSON `[]Span` payload generator with the v0.4 span
    /// configuration.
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

/// How a trace becomes elements of the payload's top-level JSON array.
#[derive(Debug, Clone, Copy)]
enum Layout {
    /// The trace is one element: an array of spans.
    Nested,
    /// Each span of the trace is one element.
    Flat,
}

/// Fill a top-level JSON array with whole traces, up to `max_bytes`.
///
/// Writes nothing if not even one trace fits. Returns the number of spans
/// written.
fn write_traces<R, W>(
    generator: &v04::V04,
    layout: Layout,
    rng: &mut R,
    max_bytes: usize,
    writer: &mut W,
) -> Result<u64, Error>
where
    R: Rng + ?Sized,
    W: Write,
{
    if max_bytes == 0 {
        return Ok(0);
    }

    let mut buf = Vec::with_capacity(max_bytes);
    buf.push(b'[');
    let mut span_count = 0;
    loop {
        let trace = generator.generate(rng)?;
        let mark = buf.len();
        match layout {
            Layout::Nested => {
                push_separator(&mut buf);
                serde_json::to_writer(&mut buf, &trace.spans)?;
            }
            Layout::Flat => {
                for span in &trace.spans {
                    push_separator(&mut buf);
                    serde_json::to_writer(&mut buf, span)?;
                }
            }
        }
        // Leave room for the closing bracket.
        if buf.len() + 1 > max_bytes {
            buf.truncate(mark);
            break;
        }
        span_count += trace.spans.len() as u64;
    }

    // A budget smaller than one complete trace produces no block, not an
    // empty array that could be mistaken for useful traffic.
    if span_count == 0 {
        return Ok(0);
    }
    buf.push(b']');
    writer.write_all(&buf)?;
    Ok(span_count)
}

/// Separate a new array element from the previous one, if any.
fn push_separator(buf: &mut Vec<u8>) {
    if buf.len() > 1 {
        buf.push(b',');
    }
}

impl crate::Serialize for V04Json {
    fn to_bytes<W, R>(&mut self, mut rng: R, max_bytes: usize, writer: &mut W) -> Result<(), Error>
    where
        R: Rng + Sized,
        W: Write,
    {
        self.last_span_count = 0;
        self.last_span_count =
            write_traces(&self.traces, Layout::Nested, &mut rng, max_bytes, writer)?;
        Ok(())
    }

    fn data_points_generated(&self) -> Option<u64> {
        Some(self.last_span_count)
    }
}

impl crate::Serialize for V01 {
    fn to_bytes<W, R>(&mut self, mut rng: R, max_bytes: usize, writer: &mut W) -> Result<(), Error>
    where
        R: Rng + Sized,
        W: Write,
    {
        self.last_span_count = 0;
        self.last_span_count =
            write_traces(&self.traces, Layout::Flat, &mut rng, max_bytes, writer)?;
        Ok(())
    }

    fn data_points_generated(&self) -> Option<u64> {
        Some(self.last_span_count)
    }
}

#[cfg(test)]
mod test {
    use proptest::prelude::*;
    use rand::{SeedableRng, rngs::SmallRng};
    use serde_json::Value;

    use super::{V01, V04Json};
    use crate::{Generator, Serialize, common::config::ConfRange, trace_agent::v04};

    fn config() -> v04::Config {
        v04::Config {
            contexts: ConfRange::Constant(4),
            spans_per_trace: ConfRange::Inclusive { min: 1, max: 8 },
            tags_per_span: ConfRange::Inclusive { min: 0, max: 6 },
            metrics_per_span: ConfRange::Inclusive { min: 0, max: 3 },
            ..v04::Config::default()
        }
    }

    /// A generated block and its reported data points.
    type Block = (Vec<u8>, Option<u64>);

    /// Generate one block with each JSON generator from the same seed.
    fn payloads(seed: u64, max_bytes: usize) -> Result<[Block; 2], TestCaseError> {
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut nested = V04Json::with_config(config(), &mut rng)?;
        let mut nested_bytes = Vec::new();
        nested.to_bytes(&mut rng, max_bytes, &mut nested_bytes)?;

        let mut rng = SmallRng::seed_from_u64(seed);
        let mut flat = V01::with_config(config(), &mut rng)?;
        let mut flat_bytes = Vec::new();
        flat.to_bytes(&mut rng, max_bytes, &mut flat_bytes)?;

        Ok([
            (nested_bytes, nested.data_points_generated()),
            (flat_bytes, flat.data_points_generated()),
        ])
    }

    /// Encode the first `count` traces of the v0.4 generator with `serde_json`,
    /// nested or flattened.
    fn expected_json(seed: u64, count: usize, flat: bool) -> Result<Vec<u8>, TestCaseError> {
        let mut rng = SmallRng::seed_from_u64(seed);
        let generator = v04::V04::with_config(config(), &mut rng)?;
        let traces = (0..count)
            .map(|_| Ok(generator.generate(&mut rng)?.spans))
            .collect::<Result<Vec<_>, TestCaseError>>()?;
        Ok(if flat {
            serde_json::to_vec(&traces.iter().flatten().collect::<Vec<_>>())?
        } else {
            serde_json::to_vec(&traces)?
        })
    }

    proptest! {
        /// For all seeds and budgets: each payload is at most `max_bytes`.
        #[test]
        fn payload_not_exceed_max_bytes(seed: u64, max_bytes: u16) {
            for (bytes, _) in payloads(seed, max_bytes as usize)? {
                prop_assert!(bytes.len() <= max_bytes as usize);
            }
        }

        /// For all seeds and budgets: identical configuration and RNG state
        /// produce identical bytes.
        #[test]
        fn payloads_are_deterministic(seed: u64, max_bytes in 0usize..32_768) {
            prop_assert_eq!(payloads(seed, max_bytes)?, payloads(seed, max_bytes)?);
        }

        /// For all seeds and budgets: the `[][]Span` payload is byte for byte
        /// the `serde_json` encoding of the first traces that the v0.4 generator
        /// produces from the same seed, and the `[]Span` payload that of the
        /// same spans, flattened.
        #[test]
        fn payloads_round_trip_to_v04_spans(seed: u64, max_bytes in 0usize..32_768) {
            let [(nested, nested_count), (flat, flat_count)] = payloads(seed, max_bytes)?;

            if nested.is_empty() {
                prop_assert_eq!(nested_count, Some(0));
            } else {
                let traces: Vec<Vec<Value>> = serde_json::from_slice(&nested)?;
                prop_assert_eq!(&nested, &expected_json(seed, traces.len(), false)?);
                let spans: usize = traces.iter().map(Vec::len).sum();
                prop_assert_eq!(nested_count, Some(spans as u64));
            }

            if flat.is_empty() {
                prop_assert_eq!(flat_count, Some(0));
            } else {
                let spans: Vec<Value> = serde_json::from_slice(&flat)?;
                // A trace never crosses payloads, so some prefix of whole
                // traces encodes to exactly this payload.
                let mut traces = 0;
                let mut expected = Vec::new();
                while expected.len() < flat.len() {
                    traces += 1;
                    expected = expected_json(seed, traces, true)?;
                }
                prop_assert_eq!(&flat, &expected);
                prop_assert_eq!(flat_count, Some(spans.len() as u64));
            }
        }
    }
}
