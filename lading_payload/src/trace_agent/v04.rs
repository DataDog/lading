//! Datadog Trace Agent v0.4 endpoint payload implementation.
//!
//! This module generates payloads compatible with the `/v0.4/traces`
//! endpoint. Implemented with reference to Agent version
//! 8cc5eb3e024ee54283efad4614175a065642bd9c.
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    rc::Rc,
};

use rand::{
    Rng, RngExt,
    distr::weighted::{self, WeightedIndex},
    seq::IndexedRandom,
};
use rmp_serde::Serializer;
use serde::Serialize;

use crate::{
    Error, Generator,
    common::{
        config::ConfRange,
        strings::{self, Pool},
    },
};

// A v0.4 Trace is a Vec<Span> that obeys the following properties:
//
// - Spans within a trace share the same trace-id
// - Spans within a trace have the same service name
// - Exactly one span has parent_id = 0 (the root span)
// - All other spans within a trace have parent_id pointing to another span
//   within the trace
// - Each span has a unique span_id within the trace

/// Configuration validation error
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    /// Configuration range is invalid (min > max)
    InvalidRange,
    /// Configuration value cannot be zero
    ZeroValue,
    /// Error rate is not finite or outside [0.0, 1.0]
    InvalidErrorRate,
    /// Context count exceeds maximum allowed value
    TooManyContexts,
    /// A tag or metric cardinality exceeds the maximum allowed value
    TooManyStrings,
    /// A tag or metric cardinality exceeds the number of distinct strings
    /// its length range allows
    CardinalityExceedsLength,
    /// See [`weighted::Error`]
    Weights(weighted::Error),
}

const STRING_POOL_SIZE: usize = 1_000_000;
const MAX_TRACE_DEPTH: usize = 8;
const MAX_CONTEXTS: u32 = 1_000_000;
/// Upper bound on `tag_key_cardinality`, `tag_value_cardinality` and
/// `metric_key_cardinality`, keeping precomputed string sets small.
///
/// Kept below `62^3`, so the string pool, which holds far more than `62^3`
/// substrings of any length, does not limit the distinct strings available.
const MAX_CARDINALITY: u32 = 100_000;
/// Attempts per requested string when drawing a set of distinct strings.
///
/// Drawing near the configured length's capacity is a coupon collector
/// problem. With this budget the chance of missing a string that exists is
/// negligible, while the draw count stays bounded.
const DRAWS_PER_DISTINCT_STRING: u64 = 64;

/// Minimum valid start timestamp for trace-agent (Year 2000 in nanoseconds
/// since `UNIX_EPOCH`).
///
/// Via datadog-agent/pkg/trace/agent/normalizer.go:39
const YEAR_2000_NANOS: i64 = 946_684_800_000_000_000;

/// Upper bound on a generated span's duration, in nanoseconds. Ten seconds.
///
/// Durations near `i64::MAX` are unrealistic, and a few of them overflow the span duration sums in the
/// trace-agent's APM stats.
const MAX_SPAN_DURATION_NANOS: i64 = 10_000_000_000;

/// Span metric from which the trace-agent reads a trace's sampling priority.
pub(super) const SAMPLING_PRIORITY_KEY: &str = "_sampling_priority_v1";

/// Configuration for v0.4 trace payload generation.
///
/// Focuses on parameters that affect trace-agent scaling performance:
/// cardinality (service variety), payload structure (spans per trace), and
/// string variety (tags/metrics per span).
#[derive(Debug, serde::Deserialize, serde::Serialize, Clone, PartialEq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Number of unique services to generate across all traces.
    /// Each trace gets one service, but different traces can have different services.
    pub contexts: ConfRange<u32>,
    /// Number of spans per trace.
    pub spans_per_trace: ConfRange<u8>,
    /// Number of tags per span.
    pub tags_per_span: ConfRange<u8>,
    /// Number of metrics per span.
    pub metrics_per_span: ConfRange<u8>,
    /// Probability of a span having an error.
    pub error_rate: f32,
    /// Length range for service names
    pub service_name_length: ConfRange<u8>,
    /// Length range for operation names
    pub operation_name_length: ConfRange<u8>,
    /// Length range for resource names
    pub resource_name_length: ConfRange<u8>,
    /// Length range for span type names
    pub span_type_length: ConfRange<u8>,
    /// Length range for tag keys
    pub tag_key_length: ConfRange<u8>,
    /// Length range for tag values
    pub tag_value_length: ConfRange<u8>,
    /// Length range for metric keys
    pub metric_key_length: ConfRange<u8>,
    /// Relative weights of the sampling priorities to set on root spans.
    ///
    /// Maps each sampling priority to its relative weight. For every trace,
    /// one priority is drawn according to these weights and set as the
    /// `_sampling_priority_v1` metric of the root span. When `None`, no
    /// priority is set and no randomness is drawn.
    ///
    /// Example:
    /// `priority_weights` = { 0: 1, 1: 2, 2: 1}
    ///   - 25% chance of getting priority 0
    ///   - 50% chance of getting priority 1
    ///   - 25% chance of getting priority 2
    pub priority_weights: Option<BTreeMap<i32, u32>>,
    /// Number of distinct tag keys across all spans.
    ///
    /// Tracers set the same few tag keys on most spans, so encodings that
    /// deduplicate strings, such as v0.5's dictionary, depend on how often
    /// keys repeat. When set, tag keys are drawn from a fixed set of this many
    /// strings. When `None`, every tag key is a fresh draw from the string
    /// pool.
    pub tag_key_cardinality: Option<u32>,
    /// Number of distinct tag values across all spans. Behaves as
    /// `tag_key_cardinality` does, for tag values.
    pub tag_value_cardinality: Option<u32>,
    /// Number of distinct metric keys across all spans. Behaves as
    /// `tag_key_cardinality` does, for metric keys.
    pub metric_key_cardinality: Option<u32>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            // All defaults arbitrarily chosen to be "large, but not too
            // large". A nice way of saying these values are all guesses.
            contexts: ConfRange::Inclusive {
                min: 5_000,
                max: 10_000,
            },
            spans_per_trace: ConfRange::Inclusive { min: 1, max: 50 },
            tags_per_span: ConfRange::Inclusive { min: 2, max: 20 },
            metrics_per_span: ConfRange::Inclusive { min: 0, max: 5 },
            error_rate: 0.01, // 1% error rate
            service_name_length: ConfRange::Inclusive { min: 0, max: 128 },
            operation_name_length: ConfRange::Inclusive { min: 0, max: 128 },
            resource_name_length: ConfRange::Inclusive { min: 0, max: 128 },
            span_type_length: ConfRange::Inclusive { min: 0, max: 128 },
            tag_key_length: ConfRange::Inclusive { min: 0, max: 128 },
            tag_value_length: ConfRange::Inclusive { min: 0, max: 128 },
            metric_key_length: ConfRange::Inclusive { min: 0, max: 128 },
            priority_weights: None,
            tag_key_cardinality: None,
            tag_value_cardinality: None,
            metric_key_cardinality: None,
        }
    }
}

impl Config {
    /// Validate configuration parameters
    ///
    /// # Errors
    ///
    /// Returns a `ConfigError` if configuration is invalid
    pub fn valid(&self) -> Result<(), ConfigError> {
        if !self.contexts.valid().0 {
            return Err(ConfigError::InvalidRange);
        }
        if self.contexts.start() == 0 {
            return Err(ConfigError::ZeroValue);
        }
        if self.contexts.end() > MAX_CONTEXTS {
            return Err(ConfigError::TooManyContexts);
        }

        if !self.spans_per_trace.valid().0 {
            return Err(ConfigError::InvalidRange);
        }
        if self.spans_per_trace.start() == 0 {
            return Err(ConfigError::ZeroValue);
        }

        if !self.tags_per_span.valid().0 {
            return Err(ConfigError::InvalidRange);
        }

        if !self.metrics_per_span.valid().0 {
            return Err(ConfigError::InvalidRange);
        }

        if !self.error_rate.is_finite() || !(0.0..=1.0).contains(&self.error_rate) {
            return Err(ConfigError::InvalidErrorRate);
        }

        let ranges = [
            &self.service_name_length,
            &self.operation_name_length,
            &self.resource_name_length,
            &self.span_type_length,
            &self.tag_key_length,
            &self.tag_value_length,
            &self.metric_key_length,
        ];

        for range in ranges {
            if !range.valid().0 {
                return Err(ConfigError::InvalidRange);
            }
        }

        if let Some(weights) = &self.priority_weights {
            let _ = WeightedIndex::new(weights.values()).map_err(ConfigError::Weights)?;
        }

        let cardinalities = [
            (self.tag_key_cardinality, self.tag_key_length),
            (self.tag_value_cardinality, self.tag_value_length),
            (self.metric_key_cardinality, self.metric_key_length),
        ];
        for (cardinality, length) in cardinalities {
            let Some(cardinality) = cardinality else {
                continue;
            };
            if cardinality == 0 {
                return Err(ConfigError::ZeroValue);
            }
            if cardinality > MAX_CARDINALITY {
                return Err(ConfigError::TooManyStrings);
            }
            if u64::from(cardinality) > distinct_strings(length) {
                return Err(ConfigError::CardinalityExceedsLength);
            }
        }

        Ok(())
    }
}

/// V0.4 span structure matching protobuf definition with `MessagePack`
/// encoding.
///
/// This struct corresponds exactly to the Span message in
/// `pkg/proto/datadog/trace/span.proto` (lines 101-147). The v0.4 generator
/// leaves `meta_struct`, `span_links` and `span_events` empty. Formats that
/// carry them, such as v0.7, fill them in. The protobuf uses
/// `@gotags: msg:"field_name"` annotations to generate `MessagePack`
/// serialization methods via github.com/tinylib/msgp.
///
/// Our serde-based serialization produces the same `MessagePack` format that
/// the datadog-agent expects when calling `pb.Traces.UnmarshalMsg()` in
/// `pkg/trace/api/api.go:897`.
#[derive(Debug, serde::Serialize)]
#[expect(
    clippy::struct_field_names,
    reason = "field names match protobuf definition exactly"
)]
pub struct Span<'a> {
    /// `service` is the name of the service with which this span is associated.
    pub(super) service: &'a str,
    /// `name` is the operation name of this span.
    pub(super) name: &'a str,
    /// `resource` is the resource name of this span, also sometimes called the
    /// endpoint (for web spans).
    pub(super) resource: &'a str,
    /// `traceID` is the ID of the trace to which this span belongs.
    pub(super) trace_id: u64,
    /// `spanID` is the ID of this span.
    pub(super) span_id: u64,
    /// `parentID` is the ID of this span's parent, or zero if this span has no
    /// parent.
    pub(super) parent_id: u64,
    /// `start` is the number of nanoseconds between the Unix epoch and the
    /// beginning of this span.
    pub(super) start: i64,
    /// `duration` is the time length of this span in nanoseconds.
    pub(super) duration: i64,
    /// `error` is 1 if there is an error associated with this span, or 0 if
    /// there is not.
    pub(super) error: i32,
    /// `meta` is a mapping from tag name to tag value for string-valued tags.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) meta: BTreeMap<&'a str, &'a str>,
    /// `metrics` is a mapping from tag name to tag value for numeric-valued
    /// tags.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) metrics: BTreeMap<&'a str, f64>,
    /// `kind` is the type of the service with which this span is associated.
    /// Example values: web, db, lambda.
    #[serde(rename = "type")]
    pub(super) kind: &'a str,
    /// `meta_struct` is a registry of structured "other" data used by, e.g.,
    /// `AppSec`.
    ///
    /// The agent decodes each value as a `MessagePack` `bin`, so values are
    /// serialized as bytes rather than as arrays of integers.
    #[serde(
        skip_serializing_if = "BTreeMap::is_empty",
        serialize_with = "serialize_meta_struct"
    )]
    pub(super) meta_struct: BTreeMap<&'a str, Vec<u8>>,
    /// `span_links` are links from this span to spans of other traces.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) span_links: Vec<SpanLink<'a>>,
    /// `span_events` are timestamped events that happened during this span.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) span_events: Vec<SpanEvent<'a>>,
}

fn serialize_meta_struct<S>(
    meta_struct: &BTreeMap<&str, Vec<u8>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.collect_map(
        meta_struct
            .iter()
            .map(|(key, value)| (key, AsBytes(value.as_slice()))),
    )
}

/// Serializes a byte slice as bytes, which `MessagePack` encodes as `bin`.
///
/// The agent reads `meta_struct` values with `msgp.ReadBytesBytes`, which
/// requires `bin`. This is correct for `MessagePack` only: `serde_json`
/// serializes bytes as an array of integers, while Go's `encoding/json` expects
/// a base64 string for `map[string][]byte`. The JSON variants (`v0.1`,
/// `v0.4_json`) rely on `meta_struct` staying empty, which
/// `skip_serializing_if` then omits. Populating `meta_struct` on a JSON payload
/// requires base64-encoding the values first.
struct AsBytes<'a>(&'a [u8]);

impl serde::Serialize for AsBytes<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_bytes(self.0)
    }
}

/// A link from a span to a span of another trace, matching `SpanLink` in
/// `span.proto`.
#[derive(Debug, serde::Serialize)]
pub struct SpanLink<'a> {
    /// Lower 64 bits of the linked trace's ID.
    pub(super) trace_id: u64,
    /// Upper 64 bits of the linked trace's ID, or zero.
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub(super) trace_id_high: u64,
    /// ID of the linked span.
    pub(super) span_id: u64,
    /// String attributes of the link.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) attributes: BTreeMap<&'a str, &'a str>,
    /// W3C tracestate of the linked span.
    #[serde(skip_serializing_if = "str::is_empty")]
    pub(super) tracestate: &'a str,
    /// W3C trace flags. When non-zero, bit 31 is set, as `span.proto` requires.
    #[serde(skip_serializing_if = "is_zero_u32")]
    pub(super) flags: u32,
}

/// A timestamped event that happened during a span, matching `SpanEvent` in
/// `span.proto`.
#[derive(Debug, serde::Serialize)]
pub struct SpanEvent<'a> {
    /// Nanoseconds between the Unix epoch and the event.
    pub(super) time_unix_nano: u64,
    /// Name of the event.
    pub(super) name: &'a str,
    /// Typed attributes of the event.
    pub(super) attributes: BTreeMap<&'a str, AttributeValue<'a>>,
}

/// A typed span event attribute, matching `AttributeAnyValue` in `span.proto`.
///
/// Only the field that `type` selects is serialized; the agent leaves the
/// others at their zero values.
#[derive(Debug, Default, serde::Serialize)]
pub struct AttributeValue<'a> {
    /// `AttributeAnyValueType`: 0 string, 1 bool, 2 int, 3 double, 4 array.
    #[serde(rename = "type")]
    pub(super) kind: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) string_value: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) bool_value: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) int_value: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) double_value: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) array_value: Option<AttributeArray<'a>>,
}

/// An array span event attribute, matching `AttributeArray` in `span.proto`.
#[derive(Debug, serde::Serialize)]
pub struct AttributeArray<'a> {
    /// The elements of the array. Each element is a scalar: `kind` is at most 3.
    pub(super) values: Vec<AttributeValue<'a>>,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

/// Represents a single trace (array of spans with same `trace_id`)
#[derive(Debug)]
pub struct Trace<'a> {
    /// The spans that make up this trace
    pub(super) spans: Vec<Span<'a>>,
}

/// A template for service/operation/resource combinations used in trace generation
#[derive(Debug, Clone)]
struct TraceTemplate {
    /// Handle to service name in the string pool
    service: strings::Handle,
    /// Handle to operation name in the string pool
    operation: strings::Handle,
    /// Handle to resource name in the string pool
    resource: strings::Handle,
    /// Handle to span type in the string pool
    span_type: strings::Handle,
}

/// V0.4 payload generator
#[derive(Debug, Clone)]
pub struct V04 {
    config: Config,
    str_pool: Rc<strings::RandomStringPool>,
    /// Pre-generated templates indexed by context ID
    templates: Vec<TraceTemplate>,
    priority_weights: Option<(Vec<i32>, WeightedIndex<u32>)>,
    /// Fixed tag key set, when `tag_key_cardinality` is set.
    tag_keys: Option<Vec<strings::Handle>>,
    /// Fixed tag value set, when `tag_value_cardinality` is set.
    tag_values: Option<Vec<strings::Handle>>,
    /// Fixed metric key set, when `metric_key_cardinality` is set.
    metric_keys: Option<Vec<strings::Handle>>,
}

impl V04 {
    /// Create a new v0.4 payload generator with provided configuration
    ///
    /// # Errors
    ///
    /// Returns error if string generation from the string pool fails
    pub fn with_config<R>(config: Config, rng: &mut R) -> Result<Self, Error>
    where
        R: Rng,
    {
        let str_pool = Rc::new(strings::RandomStringPool::with_size(rng, STRING_POOL_SIZE));

        let num_contexts = config.contexts.sample(rng) as usize;
        let mut templates = Vec::with_capacity(num_contexts);

        for _ in 0..num_contexts {
            let service_len = config.service_name_length.sample(rng);
            let operation_len = config.operation_name_length.sample(rng);
            let resource_len = config.resource_name_length.sample(rng);
            let span_type_len = config.span_type_length.sample(rng);

            let (_, service) = str_pool
                .of_size_with_handle(rng, service_len.into())
                .ok_or(Error::StringGenerate)?;
            let (_, operation) = str_pool
                .of_size_with_handle(rng, operation_len.into())
                .ok_or(Error::StringGenerate)?;
            let (_, resource) = str_pool
                .of_size_with_handle(rng, resource_len.into())
                .ok_or(Error::StringGenerate)?;
            let (_, span_type) = str_pool
                .of_size_with_handle(rng, span_type_len.into())
                .ok_or(Error::StringGenerate)?;

            templates.push(TraceTemplate {
                service,
                operation,
                resource,
                span_type,
            });
        }

        let priority_weights = config
            .priority_weights
            .as_ref()
            .map(|priority_weights| priority_weights.iter().unzip())
            .map(|(values, weights): (Vec<i32>, Vec<u32>)| {
                Ok((values, WeightedIndex::new(weights)?))
            })
            .transpose()
            .map_err(Error::Weights)?;

        let tag_keys = string_set(
            rng,
            &str_pool,
            config.tag_key_cardinality,
            config.tag_key_length,
        )?;
        let tag_values = string_set(
            rng,
            &str_pool,
            config.tag_value_cardinality,
            config.tag_value_length,
        )?;
        let metric_keys = string_set(
            rng,
            &str_pool,
            config.metric_key_cardinality,
            config.metric_key_length,
        )?;

        Ok(Self {
            config,
            str_pool,
            templates,
            priority_weights,
            tag_keys,
            tag_values,
            metric_keys,
        })
    }

    /// Return the string pool that span strings are drawn from.
    ///
    /// Formats that extend v0.4 spans draw their extra strings from the same
    /// pool, so they need not build a second large pool.
    pub(super) fn string_pool(&self) -> &strings::RandomStringPool {
        &self.str_pool
    }

    /// Draw a tag key and value, as the v0.4 generator does for `meta`.
    ///
    /// Formats that extend v0.4 spans use this for their own string maps, so
    /// those follow the same length and cardinality configuration.
    pub(super) fn tag<'a, R>(&'a self, rng: &mut R) -> (&'a str, &'a str)
    where
        R: Rng + ?Sized,
    {
        let key_len = self.config.tag_key_length.sample(rng);
        let value_len = self.config.tag_value_length.sample(rng);
        let key = self.draw(rng, self.tag_keys.as_deref(), key_len);
        let value = self.draw(rng, self.tag_values.as_deref(), value_len);
        (key, value)
    }

    /// Draw a tag key, tag value or metric key of `length` bytes.
    ///
    /// Without a fixed `set`, draw a fresh string from the pool. With one,
    /// pick a member of the set and ignore `length`, which the caller samples
    /// in both cases so that the order of random draws does not depend on the
    /// configuration.
    fn draw<'a, R>(&'a self, rng: &mut R, set: Option<&[strings::Handle]>, length: u8) -> &'a str
    where
        R: Rng + ?Sized,
    {
        match set {
            None => self.str_pool.of_size(rng, length.into()).unwrap_or(""),
            Some(set) => set
                .choose(rng)
                .and_then(|handle| self.str_pool.using_handle(*handle))
                .unwrap_or(""),
        }
    }
}

/// Count the distinct alphanumeric strings with a length in `length`,
/// saturating at `u64::MAX`.
fn distinct_strings(length: ConfRange<u8>) -> u64 {
    let alphabet = strings::ALPHANUM.len() as u64;
    (length.start()..=length.end())
        .map(|len| alphabet.saturating_pow(len.into()))
        .fold(0, u64::saturating_add)
}

/// Precompute `cardinality` distinct strings with lengths drawn from
/// `length`.
///
/// Strings are distinct by content, not by pool position: two handles to
/// equal substrings would make the set smaller than configured and bias draws
/// from it toward the repeated string.
///
/// # Errors
///
/// Returns `Error::StringGenerate` if the pool cannot supply a string, or if
/// `cardinality` distinct strings are not found within the draw budget.
fn string_set<R>(
    rng: &mut R,
    pool: &strings::RandomStringPool,
    cardinality: Option<u32>,
    length: ConfRange<u8>,
) -> Result<Option<Vec<strings::Handle>>, Error>
where
    R: Rng + ?Sized,
{
    let Some(cardinality) = cardinality else {
        return Ok(None);
    };
    let cardinality = cardinality as usize;
    let mut handles = Vec::with_capacity(cardinality);
    let mut seen = BTreeSet::new();
    let mut budget = (cardinality as u64).saturating_mul(DRAWS_PER_DISTINCT_STRING);
    while handles.len() < cardinality {
        if budget == 0 {
            return Err(Error::StringGenerate);
        }
        budget -= 1;
        let length = length.sample(rng);
        let (string, handle) = pool
            .of_size_with_handle(rng, length.into())
            .ok_or(Error::StringGenerate)?;
        if seen.insert(string) {
            handles.push(handle);
        }
    }
    Ok(Some(handles))
}

impl<'a> Generator<'a> for V04 {
    type Output = Trace<'a>;
    type Error = Error;

    fn generate<R>(&'a self, rng: &mut R) -> Result<Self::Output, Error>
    where
        R: rand::Rng + ?Sized,
    {
        let trace_id = rng.random();
        let span_count = self.config.spans_per_trace.sample(rng);
        let mut spans = Vec::with_capacity(span_count as usize);

        // Select a template for this trace - all spans share the same
        // service/operation/resource/type
        let template_index = rng.random_range(0..self.templates.len());
        let template = &self.templates[template_index];

        // Generate random start timestamp that satisfies trace-agent
        // constraints:
        //
        // 1. Must be >= Year 2000 expressed in nanoseconds (946684800000000000)
        // 2. Must be <= i64::MAX to avoid overflow in Go
        let root_start_nanos = rng.random_range(YEAR_2000_NANOS..=i64::MAX);

        // Generate random duration that doesn't cause overflow:
        // start + duration must fit in i64::MAX
        let max_duration = (i64::MAX - root_start_nanos).min(MAX_SPAN_DURATION_NANOS);
        let root_duration_nanos = rng.random_range(0..=max_duration);

        let root_span_id = rng.random();

        let service = self
            .str_pool
            .using_handle(template.service)
            .ok_or(Error::StringGenerate)?;
        let operation = self
            .str_pool
            .using_handle(template.operation)
            .ok_or(Error::StringGenerate)?;
        let resource = self
            .str_pool
            .using_handle(template.resource)
            .ok_or(Error::StringGenerate)?;
        let span_type = self
            .str_pool
            .using_handle(template.span_type)
            .ok_or(Error::StringGenerate)?;

        let root_span = self.create_span(
            rng,
            service,
            operation,
            resource,
            span_type,
            trace_id,
            root_span_id,
            0, // Root spans have parent_id = 0
            root_start_nanos,
            root_duration_nanos,
        );

        spans.push(root_span);

        // Generate child spans with random timing, allowing for async patterns
        // where child spans may have gaps or overlaps with parents.
        //
        // We maintain a span stack that is sampled from to select the "parent" span
        // for the child span being generated. The stack has a maximum depth of `MAX_TRACE_DEPTH`
        // to avoid recursing too deeply.
        let mut parent_candidates = vec![vec![0]];
        for _ in 1..span_count {
            let parent_span_level = rng.random_range(0..parent_candidates.len());
            let parent_span_idx = parent_candidates[parent_span_level]
                .choose(rng)
                .copied()
                .ok_or(Error::StringGenerate)?;
            let parent_span = &spans[parent_span_idx];
            let parent_id = parent_span.span_id;

            // Child spans get independent random timing, not constrained by parent.
            // Each span gets its own random start time and duration that satisfy trace-agent bounds.
            let span_start_nanos = rng.random_range(YEAR_2000_NANOS..=i64::MAX);
            let max_duration = (i64::MAX - span_start_nanos).min(MAX_SPAN_DURATION_NANOS);
            let span_duration_nanos = rng.random_range(0..=max_duration);

            let span_id = rng.random();
            let span = self.create_span(
                rng,
                service,
                operation,
                resource,
                span_type,
                trace_id,
                span_id,
                parent_id,
                span_start_nanos,
                span_duration_nanos,
            );
            spans.push(span);

            // Add this new child span as a potential parent for future spans.
            //
            // Figure out what "level" this child span is at, and as long as we're not yet at the maximum depth,
            // add it to the appropriate level in `parent_candidates` to make it eligible.
            let next_span_level = parent_span_level + 1;
            if next_span_level < MAX_TRACE_DEPTH {
                // Create the level if it doesn't exist.
                if parent_candidates.len() <= next_span_level {
                    parent_candidates.push(Vec::new());
                }
                parent_candidates[next_span_level].push(spans.len() - 1);
            }
        }

        Ok(Trace { spans })
    }
}

impl V04 {
    /// Create a single span with the provided strings
    #[expect(clippy::too_many_arguments)]
    fn create_span<'a, R>(
        &'a self,
        rng: &mut R,
        service: &'a str,
        operation: &'a str,
        resource: &'a str,
        span_type: &'a str,
        trace_id: u64,
        span_id: u64,
        parent_id: u64,
        start_nanos: i64,
        duration_nanos: i64,
    ) -> Span<'a>
    where
        R: Rng + ?Sized,
    {
        let tag_count = self.config.tags_per_span.sample(rng);
        let mut meta = BTreeMap::default();
        for _ in 0..tag_count {
            let (key, value) = self.tag(rng);
            meta.insert(key, value);
        }

        let metric_count = self.config.metrics_per_span.sample(rng);
        let mut metrics = BTreeMap::default();
        for _ in 0..metric_count {
            let key_len = self.config.metric_key_length.sample(rng);
            let key = self.draw(rng, self.metric_keys.as_deref(), key_len);
            metrics.insert(key, rng.random::<f64>());
        }
        if parent_id == 0
            && let Some((priority_values, priority_weights)) = &self.priority_weights
        {
            let priority_index = rng.sample(priority_weights);
            let priority_value = priority_values[priority_index];
            metrics.insert(SAMPLING_PRIORITY_KEY, f64::from(priority_value));
        }

        let error = i32::from(rng.random::<f32>() < self.config.error_rate);

        Span {
            service,
            name: operation,
            resource,
            trace_id,
            span_id,
            parent_id,
            start: start_nanos,
            duration: duration_nanos,
            error,
            meta,
            metrics,
            kind: span_type,
            meta_struct: BTreeMap::default(),
            span_links: Vec::new(),
            span_events: Vec::new(),
        }
    }
}

impl crate::Serialize for V04 {
    fn to_bytes<W, R>(&mut self, mut rng: R, max_bytes: usize, writer: &mut W) -> Result<(), Error>
    where
        R: Rng + Sized,
        W: Write,
    {
        if max_bytes == 0 {
            return Ok(());
        }

        let mut traces: Vec<Vec<Span>> = vec![];
        // Elide the cost of per-message serialization, batching in fixed size
        // chunks.
        let batch_size = 10;
        for _ in 0..batch_size {
            let trace = self.generate(&mut rng)?;
            traces.push(trace.spans);
        }
        loop {
            let mut buf = Vec::with_capacity(max_bytes);
            traces.serialize(&mut Serializer::new(&mut buf).with_struct_map())?;

            if buf.len() > max_bytes {
                break;
            }
            for _ in 0..batch_size {
                let trace = self.generate(&mut rng)?;
                traces.push(trace.spans);
            }
        }

        // Unlike a protobuf based format, or an in-place string we can't know
        // the exact size of the msgpack serialized form. We've made a good
        // guess, now use a binary search to refine.
        let mut high = traces.len();
        let mut low = 0;

        while low < high {
            let mid = (low + high).div_ceil(2);
            let mut buf = Vec::with_capacity(max_bytes);
            traces[0..mid].serialize(&mut Serializer::new(&mut buf).with_struct_map())?;

            if buf.len() <= max_bytes {
                low = mid;
            } else {
                high = mid - 1;
            }
        }

        let mut buf = Vec::with_capacity(max_bytes);
        traces[0..low].serialize(&mut Serializer::new(&mut buf).with_struct_map())?;
        writer.write_all(&buf)?;

        Ok(())
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashSet;

    use proptest::prelude::*;
    use rand::{SeedableRng, rngs::SmallRng};
    use serde::Serialize;

    use super::{ConfRange, Config, MAX_SPAN_DURATION_NANOS, SAMPLING_PRIORITY_KEY, V04};
    use crate::{Generator, common::strings::Pool};

    proptest! {
        #[test]
        fn payload_not_exceed_max_bytes(seed: u64, max_bytes: u16) {
            let max_bytes = max_bytes as usize;
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut generator = V04::with_config(Config::default(), &mut rng)?;

            let mut bytes = Vec::with_capacity(max_bytes);
            crate::Serialize::to_bytes(&mut generator, rng, max_bytes, &mut bytes)?;
            debug_assert!(bytes.len() <= max_bytes);
        }

        /// Property: Spans within a trace share the same trace-id.
        #[test]
        fn trace_spans_have_same_trace_id(seed: u64) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let generator = V04::with_config(Config::default(), &mut rng)?;

            let trace = generator.generate(&mut rng)?;
            if let Some(first_span) = trace.spans.first() {
                let expected_trace_id = first_span.trace_id;
                for span in &trace.spans {
                    prop_assert_eq!(span.trace_id, expected_trace_id);
                }
            }
        }

        /// Property: All other spans within a trace have parent_id pointing to
        /// another span within the trace.
        #[test]
        fn parent_child_structure_validity(seed: u64) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let generator = V04::with_config(Config::default(), &mut rng)?;

            let trace = generator.generate(&mut rng)?;

            for span in &trace.spans {
                if span.parent_id != 0 {
                    prop_assert!(trace.spans.iter().any(|s| s.span_id == span.parent_id),
                        "Non-root spans must have parent_id pointing to another span in the trace");
                }
            }
        }

        #[test]
        fn config_validation_works(
            contexts_min in 1u32..=1000,
            contexts_max in 1u32..=1000,
            error_rate in 0.0f32..=1.0
        ) {
            let config = Config {
                contexts: if contexts_min <= contexts_max {
                    ConfRange::Inclusive { min: contexts_min, max: contexts_max }
                } else {
                    ConfRange::Inclusive { min: contexts_max, max: contexts_min }
                },
                error_rate,
                ..Default::default()
            };

            prop_assert!(config.valid().is_ok());
        }

        /// Property: Spans within a trace have the same service name.
        #[test]
        fn trace_spans_share_same_service(seed: u64) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let generator = V04::with_config(Config::default(), &mut rng)?;

            let trace = generator.generate(&mut rng)?;
            if let Some(first_span) = trace.spans.first() {
                let expected_service = first_span.service;
                for span in &trace.spans {
                    prop_assert_eq!(span.service, expected_service,
                        "All spans in a trace must share the same service name");
                }
            }
        }

        /// Property: Exactly one span has parent_id = 0: the root span.
        #[test]
        fn exactly_one_root_span(seed: u64) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let generator = V04::with_config(Config::default(), &mut rng)?;

            let trace = generator.generate(&mut rng)?;
            let root_span_count = trace.spans.iter().filter(|span| span.parent_id == 0).count();
            prop_assert_eq!(root_span_count, 1, "Trace must have exactly one root span (parent_id = 0)");
        }

        /// Property: Every span's duration is non-negative, at most
        /// `MAX_SPAN_DURATION_NANOS`, and its end time fits in an `i64`.
        #[test]
        fn span_durations_are_bounded(seed: u64) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let generator = V04::with_config(Config::default(), &mut rng)?;

            let trace = generator.generate(&mut rng)?;
            for span in &trace.spans {
                prop_assert!((0..=MAX_SPAN_DURATION_NANOS).contains(&span.duration));
                prop_assert!(span.start.checked_add(span.duration).is_some());
            }
        }

        /// Property: Each span has a unique span_id within the trace.
        #[test]
        fn unique_span_ids_within_trace(seed: u64) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let generator = V04::with_config(Config::default(), &mut rng)?;

            let trace = generator.generate(&mut rng)?;
            let mut span_ids = std::collections::HashSet::new();
            for span in &trace.spans {
                prop_assert!(span_ids.insert(span.span_id), "Each span must have a unique span_id within the trace");
            }
        }

        /// Property: when priority_weights is set, every root spans
        /// has the `_sampling_priority_v1` metric, and no non-root span carries that metric.
        #[test]
        fn priority_is_set_on_root_span_only(seed: u64, priority_weights in prop::collection::vec((-1i32..=2, 1u32..=1_000), 1..8)) {
            let mut rng = SmallRng::seed_from_u64(seed);
            let config = Config {
                priority_weights: Some(priority_weights.into_iter().collect()),
                ..Default::default()
            };
            let generator = V04::with_config(config, &mut rng)?;

            let trace = generator.generate(&mut rng)?;
            for span in &trace.spans {
                let metric = span.metrics.get(SAMPLING_PRIORITY_KEY).copied();
                if span.parent_id == 0 {
                    prop_assert!(metric.is_some());
                } else {
                    prop_assert!(metric.is_none());
                }
            }
        }

        /// Property: Context are bounded.
        #[test]
        fn contexts_are_bounded(seed: u64, contexts in 1u32..1_000, total_traces in 1u32..1_000) {
            let mut rng = SmallRng::seed_from_u64(seed);

            let config = Config {
                contexts: ConfRange::Constant(contexts),
                ..Default::default()
            };

            let generator = V04::with_config(config, &mut rng)?;

            let mut combinations = HashSet::new();
            for _ in 0..total_traces {
                let trace = generator.generate(&mut rng)?;
                for span in &trace.spans {
                    let combination = (span.service, span.name, span.resource, span.kind);
                    combinations.insert(combination);
                }
            }

            prop_assert!(combinations.len() <= contexts as usize,
                "Found {} unique contexts, expected <= {contexts}",
                combinations.len());
        }
    }

    #[test]
    fn config_validation_catches_invalid_error_rate() {
        let config = Config {
            error_rate: 1.5, // Invalid
            ..Default::default()
        };
        assert!(config.valid().is_err());

        let config = Config {
            error_rate: -0.1, // Invalid
            ..Default::default()
        };
        assert!(config.valid().is_err());
    }

    #[test]
    fn config_validation_catches_too_many_contexts() {
        use crate::common::config::ConfRange;

        let config = Config {
            contexts: ConfRange::Constant(super::MAX_CONTEXTS + 1),
            ..Default::default()
        };
        assert_eq!(config.valid(), Err(super::ConfigError::TooManyContexts));

        let config = Config {
            contexts: ConfRange::Inclusive {
                min: 1,
                max: super::MAX_CONTEXTS + 100,
            },
            ..Default::default()
        };
        assert_eq!(config.valid(), Err(super::ConfigError::TooManyContexts));
    }

    #[test]
    fn config_validation_catches_zero_contexts() {
        let config = Config {
            contexts: ConfRange::Constant(0),
            ..Default::default()
        };
        assert!(config.valid().is_err());
    }

    proptest! {
        /// For all seeds s and key lengths l in 1..=2, and all c in
        /// 1..=62^l: the tag key set built with cardinality c and constant
        /// length l holds exactly c pairwise distinct strings.
        ///
        /// Cardinality counts distinct strings, even when c is near the
        /// number of strings of length l.
        #[test]
        fn tag_key_set_is_distinct(seed: u64, length in 1u8..=2, pick: u32) {
            let capacity = u32::try_from(super::distinct_strings(ConfRange::Constant(length)))
                .unwrap_or(u32::MAX);
            let cardinality = pick % capacity + 1;
            let config = Config {
                tag_key_length: ConfRange::Constant(length),
                tag_key_cardinality: Some(cardinality),
                ..Default::default()
            };
            prop_assert!(config.valid().is_ok());

            let mut rng = SmallRng::seed_from_u64(seed);
            let generator = V04::with_config(config, &mut rng)?;
            let handles = generator.tag_keys.as_deref().unwrap_or_default();
            let keys: HashSet<&str> = handles
                .iter()
                .filter_map(|handle| generator.str_pool.using_handle(*handle))
                .collect();
            prop_assert_eq!(handles.len(), cardinality as usize);
            prop_assert_eq!(keys.len(), cardinality as usize);
        }

        /// For all lengths l in 0..=2 and c > sum(62^k for k in 0..=l):
        /// a config with tag key length 0..=l and cardinality c is invalid.
        #[test]
        fn cardinality_above_length_capacity_is_invalid(max in 0u8..=2, excess in 1u32..1_000) {
            let length = ConfRange::Inclusive { min: 0, max };
            let capacity = u32::try_from(super::distinct_strings(length)).unwrap_or(u32::MAX);
            let config = Config {
                tag_key_length: length,
                tag_key_cardinality: Some(capacity.saturating_add(excess)),
                ..Default::default()
            };
            prop_assert!(config.valid().is_err());
        }
    }

    // Test to enforce size limits on in-memory representations, making sure we
    // fit well under MAX_CONTEXTS without OOM'ing.
    #[test]
    fn template_memory_usage_measurement() {
        let mut rng = SmallRng::seed_from_u64(42);

        let template_size = std::mem::size_of::<super::TraceTemplate>();
        assert_eq!(template_size, 64);

        let small_generator = V04::with_config(
            Config {
                contexts: ConfRange::Constant(1000),
                ..Default::default()
            },
            &mut rng,
        )
        .unwrap();
        assert_eq!(small_generator.templates.len(), 1000);

        let large_generator = V04::with_config(
            Config {
                contexts: ConfRange::Constant(100_000),
                ..Default::default()
            },
            &mut rng,
        )
        .unwrap();
        assert_eq!(large_generator.templates.len(), 100_000);

        let trace = large_generator.generate(&mut rng).unwrap();
        assert!(!trace.spans.is_empty());
        assert!(trace.spans.len() <= 50); // max from default config

        let mut serialized = Vec::new();
        let traces = vec![trace.spans];
        traces
            .serialize(&mut rmp_serde::Serializer::new(&mut serialized).with_struct_map())
            .unwrap();

        // NOTE this assertion must be exact. As the payload is updated this
        // value will need to be modified, but keeping it exact allows us to set
        // accurate bounds on memory consumption. Do not make this an
        // inequality.
        assert_eq!(serialized.len(), 19_464);
    }
}
