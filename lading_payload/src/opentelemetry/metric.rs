//! OpenTelemetry OTLP metric payload.
//!
//! [Specification](https://opentelemetry.io/docs/reference/specification/protocol/otlp/),
//! [data model](https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/data-model.md)
//!
//! This format is valid for OTLP/gRPC and binary OTLP/HTTP messages. The
//! experimental JSON OTLP/HTTP format can also be supported but is not
//! currently implemented.

// Alright, to summarize this payload generator's understanding of the
// data-model described above:
//
// The central concern is a `Metric`. A `Metric` is:
//
// * name: String -- unique metric identifier
// * description: String -- optional human friendly description
// * unit: String -- unit of measurement, described by http://unitsofmeasure.org/ucum.html
// * data: enum { Gauge, Sum, Histogram, ExponentialHistogram, Summary }
//
// Each `Metric` is associated with a `Resource` -- called `ResourceMetrics` in
// the proto -- which defines the origination point of the `Metric`. Interior to
// the `Resource` is the `Scope` -- called `ScopeMetrics` in the proto -- which
// defines the library/smaller-than-resource scope that generated the
// `Metric`. We will not set `Scope` until we find out that it's important to do
// so for modeling purposes.
//
// The data types are as follows:
//
// * Gauge -- a collection of `NumberDataPoint`, values sampled at specific times
// * Sum -- `Gauge` with the addition of monotonic flag, aggregation metadata
// * Histogram -- explicit-bucket histogram: each data point carries bucket counts
//   aligned to a fixed set of explicit boundaries, plus count/sum.
// * ExponentialHistogram -- base-2 exponential bucket histogram: each data point
//   carries positive/negative Buckets structs (offset + counts), zero_count,
//   and a scale factor that governs bucket width.
// * Summary -- quantile summaries: each data point carries count/sum plus a
//   sorted list of (quantile, value) pairs.
// The`NumberDataPoint` is:
//
// * attributes: Vec<KeyValue> -- tags
// * start_time_unix_nano: u64 -- represents the first possible moment a measurement could be recorded, optional
// * time_unix_nano: u64 -- a timestamp when the value was sampled
// * value: enum { u64, f64 } -- the value
// * flags: u32 -- OTLP data point flags, such as FLAG_NO_RECORDED_VALUE.

pub(crate) mod templates;
pub(crate) mod unit;

use opentelemetry_proto::tonic::metrics::v1::AggregationTemporality;
use rand::RngExt;
use std::rc::Rc;
use std::{cell::RefCell, io::Write};

use crate::SizedGenerator;
use crate::opentelemetry::common::templates::PoolError;
use crate::{Error, common::config::ConfRange, common::strings};
use bytes::BytesMut;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::{
    ExponentialHistogramDataPoint, HistogramDataPoint, ResourceMetrics,
    exponential_histogram_data_point, metric::Data, number_data_point,
};
use prost::Message;
use serde::Deserialize;
use templates::{Pool, ResourceTemplateGenerator};
use tracing::debug;
use unit::UnitGenerator;

/// Smallest useful protobuf, determined by experimentation and enforced in
/// `smallest_protobuf` test.
pub const SMALLEST_PROTOBUF: usize = 31;

/// Increment timestamps by 100 milliseconds (in nanoseconds) per tick
const TIME_INCREMENT_NANOS: u64 = 1_000_000;

// Exponential histogram templates contain at most 100 positive and 100
// negative buckets.
const MAX_EXPONENTIAL_HISTOGRAM_BUCKETS: u64 = 200;

fn increment_bounded_count(count: &mut u64, increment: u64, limit: u64) {
    *count = count.saturating_add(increment).min(limit);
}

fn checked_count_sum<I>(counts: I, limit: u64) -> u64
where
    I: IntoIterator<Item = u64>,
{
    let mut total = 0_u64;
    for count in counts {
        let Some(next) = total.checked_add(count) else {
            return limit;
        };
        total = next;
    }
    total.min(limit)
}

fn increment_exp_bucket_counts(
    buckets: &mut exponential_histogram_data_point::Buckets,
    increment: u64,
    limit: u64,
) -> u64 {
    for count in &mut buckets.bucket_counts {
        increment_bounded_count(count, increment, limit);
    }
    checked_count_sum(buckets.bucket_counts.iter().copied(), u64::MAX)
}

fn randomize_exp_bucket_counts<R>(
    buckets: &mut exponential_histogram_data_point::Buckets,
    rng: &mut R,
    limit: u64,
) -> u64
where
    R: rand::Rng + ?Sized,
{
    for count in &mut buckets.bucket_counts {
        *count = rng.random_range(0_u64..=10).min(limit);
    }
    checked_count_sum(buckets.bucket_counts.iter().copied(), u64::MAX)
}

fn populated_bucket_range(bucket_counts: &[u64]) -> Option<(usize, usize)> {
    let first = bucket_counts.iter().position(|count| *count > 0)?;
    let last = bucket_counts.iter().rposition(|count| *count > 0)?;
    Some((first, last))
}

fn histogram_bucket_bounds(point: &HistogramDataPoint, bucket: usize) -> (f64, f64) {
    let lower = if bucket == 0 {
        0.0
    } else {
        point.explicit_bounds[bucket - 1]
    };
    let upper = point
        .explicit_bounds
        .get(bucket)
        .copied()
        .unwrap_or_else(|| point.explicit_bounds.last().copied().unwrap_or(1.0) * 2.0);
    (lower, upper)
}

fn set_histogram_min_max<R>(point: &mut HistogramDataPoint, rng: &mut R)
where
    R: rand::Rng + ?Sized,
{
    let Some((first, last)) = populated_bucket_range(&point.bucket_counts) else {
        point.min = Some(0.0);
        point.max = Some(0.0);
        return;
    };
    let (min_lower, min_upper) = histogram_bucket_bounds(point, first);
    let (max_lower, max_upper) = histogram_bucket_bounds(point, last);
    let min = rng.random_range(min_lower..=min_upper);
    let max = rng.random_range(max_lower..=max_upper).max(min);
    point.min = Some(min);
    point.max = Some(max);
}

fn set_histogram_sum_at_least_max(point: &mut HistogramDataPoint) {
    if let (Some(sum), Some(max)) = (&mut point.sum, point.max) {
        *sum = sum.max(max);
    }
}

fn exp_histogram_bucket_bounds(scale: i32, index: i32) -> (f64, f64) {
    let base = 2.0_f64.powf(2.0_f64.powi(-scale));
    (base.powi(index), base.powi(index + 1))
}

fn exp_histogram_populated_index_range(
    buckets: &exponential_histogram_data_point::Buckets,
) -> Option<(i32, i32)> {
    let (first, last) = populated_bucket_range(&buckets.bucket_counts)?;
    let first = i32::try_from(first).ok()?;
    let last = i32::try_from(last).ok()?;
    Some((
        buckets.offset.checked_add(first)?,
        buckets.offset.checked_add(last)?,
    ))
}

fn set_exp_histogram_min_max<R>(point: &mut ExponentialHistogramDataPoint, rng: &mut R)
where
    R: rand::Rng + ?Sized,
{
    let positive_range = point
        .positive
        .as_ref()
        .and_then(exp_histogram_populated_index_range);
    let negative_range = point
        .negative
        .as_ref()
        .and_then(exp_histogram_populated_index_range);

    let min = if let Some((_, last)) = negative_range {
        let (lower, upper) = exp_histogram_bucket_bounds(point.scale, last);
        rng.random_range(-upper..=-lower)
    } else {
        0.0
    };
    let max = if let Some((_, last)) = positive_range {
        let (lower, upper) = exp_histogram_bucket_bounds(point.scale, last);
        rng.random_range(lower..=upper)
    } else {
        0.0
    };

    point.min = Some(min.min(max));
    point.max = Some(max.max(min));
}

fn set_exp_histogram_sum_at_least_max(point: &mut ExponentialHistogramDataPoint) {
    if let (Some(sum), Some(max)) = (&mut point.sum, point.max) {
        *sum = sum.max(max);
    }
}

/// Configure the OpenTelemetry metric payload.
#[derive(Debug, Deserialize, serde::Serialize, Clone, PartialEq, Copy)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[serde(deny_unknown_fields, default)]
/// OpenTelemetry metric contexts
pub struct Contexts {
    /// The range of contexts -- see documentation for `context_id` function --
    /// that will be generated.
    pub total_contexts: ConfRange<u32>,

    /// The range of attributes for resources.
    pub attributes_per_resource: ConfRange<u8>,
    /// The range of scopes that will be generated per resource.
    pub scopes_per_resource: ConfRange<u8>,
    /// The range of attributes for each scope.
    pub attributes_per_scope: ConfRange<u8>,
    /// The range of metrics that will be generated per scope.
    pub metrics_per_scope: ConfRange<u8>,
    /// The range of attributes for each metric.
    pub attributes_per_metric: ConfRange<u8>,
}

impl Default for Contexts {
    fn default() -> Self {
        Self {
            total_contexts: ConfRange::Constant(100),
            attributes_per_resource: ConfRange::Inclusive { min: 1, max: 20 },
            scopes_per_resource: ConfRange::Inclusive { min: 1, max: 20 },
            attributes_per_scope: ConfRange::Constant(0),
            metrics_per_scope: ConfRange::Inclusive { min: 1, max: 20 },
            attributes_per_metric: ConfRange::Inclusive { min: 0, max: 10 },
        }
    }
}

/// Defines the relative probability of each kind of OpenTelemetry metric.
#[derive(Debug, Deserialize, serde::Serialize, Clone, PartialEq, Copy)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[serde(deny_unknown_fields, default)]
pub struct MetricWeights {
    /// The relative probability of generating a gauge metric.
    pub gauge: u8,
    /// The relative probability of generating a sum delta metric.
    pub sum_delta: u8,
    /// The relative probability of generating a sum cumulative metric.
    pub sum_cumulative: u8,
    /// The relative probability of generating a delta histogram metric.
    pub histogram_delta: u8,
    /// The relative probability of generating a cumulative histogram metric.
    pub histogram_cumulative: u8,
    /// The relative probability of generating a delta exponential histogram metric.
    pub exp_histogram_delta: u8,
    /// The relative probability of generating a cumulative exponential histogram metric.
    pub exp_histogram_cumulative: u8,
    /// The relative probability of generating a summary metric.
    pub summary: u8,
}

impl MetricWeights {
    /// True when every weight is zero, leaving no metric type to select.
    ///
    /// Individual zero weights are permitted: `WeightedIndex` simply never
    /// selects a zero-weighted variant. Only an all-zero set is unusable, and
    /// `WeightedIndex::new` would reject it anyway -- we check here so the
    /// failure surfaces as a config error rather than a generator error.
    fn all_weights_zero(self) -> bool {
        [
            self.gauge,
            self.sum_delta,
            self.sum_cumulative,
            self.histogram_delta,
            self.histogram_cumulative,
            self.exp_histogram_delta,
            self.exp_histogram_cumulative,
            self.summary,
        ]
        .iter()
        .all(|w| *w == 0)
    }
}

impl Default for MetricWeights {
    fn default() -> Self {
        Self {
            gauge: 30,
            sum_delta: 15,
            sum_cumulative: 15,
            histogram_delta: 10,
            histogram_cumulative: 10,
            exp_histogram_delta: 5,
            exp_histogram_cumulative: 5,
            summary: 10,
        }
    }
}

/// Defines generation limits for OpenTelemetry histogram count fields.
#[derive(Debug, Deserialize, serde::Serialize, Clone, PartialEq, Copy)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[serde(deny_unknown_fields, default)]
pub struct HistogramCountLimits {
    /// Maximum value generated for explicit and exponential histogram buckets.
    pub bucket: u64,
    /// Maximum value generated for exponential histogram zero counts.
    pub zero: u64,
    /// Maximum value generated for histogram total counts.
    pub total: u64,
}

impl Default for HistogramCountLimits {
    fn default() -> Self {
        Self {
            bucket: u64::from(u32::MAX),
            zero: u64::from(u32::MAX),
            total: i64::MAX as u64,
        }
    }
}

impl HistogramCountLimits {
    fn valid(&self) -> Result<(), String> {
        let minimum_bucket = u64::from(u8::MAX);
        let minimum_zero = u64::from(u8::MAX);
        let minimum_total = u64::from(u16::MAX);

        if self.bucket < minimum_bucket {
            return Err(format!(
                "histogram bucket limit must be at least {minimum_bucket}"
            ));
        }
        if self.zero < minimum_zero {
            return Err(format!(
                "histogram zero limit must be at least {minimum_zero}"
            ));
        }
        if self.total < minimum_total {
            return Err(format!(
                "histogram total limit must be at least {minimum_total}"
            ));
        }
        if self.total > i64::MAX as u64 {
            return Err("histogram total limit must not exceed i64::MAX".to_string());
        }
        if self.bucket > self.total {
            return Err("histogram bucket limit must not exceed total limit".to_string());
        }
        if self.zero > self.total {
            return Err("histogram zero limit must not exceed total limit".to_string());
        }

        let maximum_count = self
            .bucket
            .checked_mul(MAX_EXPONENTIAL_HISTOGRAM_BUCKETS)
            .and_then(|count| count.checked_add(self.zero))
            .ok_or_else(|| "histogram count limits overflow".to_string())?;
        if self.total < maximum_count {
            return Err(format!(
                "histogram total limit ({}) must accommodate all bucket and zero counts ({maximum_count})",
                self.total,
            ));
        }

        Ok(())
    }
}

/// Configure the OpenTelemetry metric payload.
#[derive(Debug, Default, Deserialize, serde::Serialize, Clone, PartialEq, Copy)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    /// Defines the relative probability of each kind of OpenTelemetry metric.
    pub metric_weights: MetricWeights,
    /// Define the contexts available when generating metrics
    pub contexts: Contexts,
    /// Defines generation limits for histogram count fields.
    pub histogram_count_limits: HistogramCountLimits,
}

impl Config {
    /// Determine whether the passed configuration obeys validation criteria.
    ///
    /// # Errors
    /// Function will error if the configuration is invalid
    #[expect(clippy::too_many_lines)]
    pub fn valid(&self) -> Result<(), String> {
        // Validate metric weights: at least one metric type must be selectable.
        //
        // A zero weight on an individual type is allowed and means "never
        // generate this type". That is deliberate: suppressing a type is the
        // only way to isolate its cost when profiling a consumer of these
        // payloads, and it cannot be expressed by a small weight, which merely
        // makes the type rare. Only an all-zero set is rejected, because then
        // no type can be chosen at all.
        if self.metric_weights.all_weights_zero() {
            return Err("At least one metric weight must be non-zero".to_string());
        }

        self.histogram_count_limits.valid()?;

        // Validate total_contexts - we need at least one context to generate metrics
        match self.contexts.total_contexts {
            ConfRange::Constant(0) => return Err("total_contexts cannot be zero".to_string()),
            ConfRange::Constant(_) => (), // Non-zero constant is valid
            ConfRange::Inclusive { min, max } => {
                if min == 0 {
                    return Err("total_contexts minimum cannot be zero".to_string());
                }
                if min > max {
                    return Err("total_contexts minimum cannot be greater than maximum".to_string());
                }
            }
        }

        // Validate scopes_per_resource - each resource must have at least one scope
        // to contain metrics
        match self.contexts.scopes_per_resource {
            ConfRange::Constant(0) => return Err("scopes_per_resource cannot be zero".to_string()),
            ConfRange::Constant(_) => (), // Non-zero constant is valid
            ConfRange::Inclusive { min, max } => {
                if min == 0 {
                    return Err("scopes_per_resource minimum cannot be zero".to_string());
                }
                if min > max {
                    return Err(
                        "scopes_per_resource minimum cannot be greater than maximum".to_string()
                    );
                }
            }
        }

        // Validate metrics_per_scope - each scope must contain at least one metric
        // to be meaningful
        match self.contexts.metrics_per_scope {
            ConfRange::Constant(0) => return Err("metrics_per_scope cannot be zero".to_string()),
            ConfRange::Constant(_) => (), // Non-zero constant is valid
            ConfRange::Inclusive { min, max } => {
                if min == 0 {
                    return Err("metrics_per_scope minimum cannot be zero".to_string());
                }
                if min > max {
                    return Err(
                        "metrics_per_scope minimum cannot be greater than maximum".to_string()
                    );
                }
            }
        }

        // Validate attributes_per_resource range
        if let ConfRange::Inclusive { min, max } = self.contexts.attributes_per_resource
            && min > max
        {
            return Err(
                "attributes_per_resource minimum cannot be greater than maximum".to_string(),
            );
        }

        // Validate attributes_per_scope range
        if let ConfRange::Inclusive { min, max } = self.contexts.attributes_per_scope
            && min > max
        {
            return Err("attributes_per_scope minimum cannot be greater than maximum".to_string());
        }

        // Validate attributes_per_metric range
        if let ConfRange::Inclusive { min, max } = self.contexts.attributes_per_metric
            && min > max
        {
            return Err("attributes_per_metric minimum cannot be greater than maximum".to_string());
        }

        let min_contexts = match self.contexts.total_contexts {
            ConfRange::Constant(n) => n,
            ConfRange::Inclusive { min, .. } => min,
        };
        let max_contexts = match self.contexts.total_contexts {
            ConfRange::Constant(n) => n,
            ConfRange::Inclusive { max, .. } => max,
        };

        // Calculate minimum and maximum possible contexts based on composition
        let min_configured = match self.contexts.scopes_per_resource {
            ConfRange::Constant(0) => 0u32,
            ConfRange::Constant(n) => {
                let metrics = match self.contexts.metrics_per_scope {
                    ConfRange::Constant(0) => 0u32,
                    ConfRange::Constant(m) => u32::from(m),
                    ConfRange::Inclusive { min, .. } => u32::from(min),
                };
                u32::from(n) * metrics
            }
            ConfRange::Inclusive { min, .. } => {
                let metrics = match self.contexts.metrics_per_scope {
                    ConfRange::Constant(0) => 0u32,
                    ConfRange::Constant(m) => u32::from(m),
                    ConfRange::Inclusive { min, .. } => u32::from(min),
                };
                u32::from(min) * metrics
            }
        };

        let max_configured = match self.contexts.scopes_per_resource {
            ConfRange::Constant(0) => 0u32,
            ConfRange::Constant(n) => {
                let metrics = match self.contexts.metrics_per_scope {
                    ConfRange::Constant(0) => 0u32,
                    ConfRange::Constant(m) => u32::from(m),
                    ConfRange::Inclusive { max, .. } => u32::from(max),
                };
                u32::from(n) * metrics
            }
            ConfRange::Inclusive { max, .. } => {
                let metrics = match self.contexts.metrics_per_scope {
                    ConfRange::Constant(0) => 0u32,
                    ConfRange::Constant(m) => u32::from(m),
                    ConfRange::Inclusive { max, .. } => u32::from(max),
                };
                u32::from(max) * metrics
            }
        };

        // Validate that the requested contexts are achievable
        if min_contexts > max_configured {
            return Err(format!(
                "Minimum requested contexts {min_contexts} cannot be achieved with current configuration (max possible: {max_configured})"
            ));
        }

        if max_contexts < min_configured {
            return Err(format!(
                "Maximum requested contexts {max_contexts} is less than minimum possible contexts {min_configured}"
            ));
        }

        Ok(())
    }
}

#[derive(Debug, Clone)]
/// OTLP metric payload
pub struct OpentelemetryMetrics {
    pool: Pool,
    scratch: RefCell<BytesMut>,
    /// Current tick count for monotonic timing (starts at 0)
    tick: u64,
    /// Accumulating sum increment, floating point
    incr_f: f64,
    /// Accumulating sum increment, integer
    incr_i: i64,
    /// Number of data points in the most recent `ResourceMetrics` (set by
    /// `generate`).
    data_points_per_resource: u64,
    /// Number of data points in the most recent block (set by `to_bytes`).
    data_points_per_block: u64,
    /// Generation limits for histogram count fields.
    histogram_count_limits: HistogramCountLimits,
}

impl OpentelemetryMetrics {
    /// Construct a new instance of `OpentelemetryMetrics`
    ///
    /// # Errors
    /// Function will error if the configuration is invalid
    pub fn new<R>(config: Config, max_overhead_bytes: usize, rng: &mut R) -> Result<Self, Error>
    where
        R: rand::Rng + ?Sized,
    {
        config
            .histogram_count_limits
            .valid()
            .map_err(Error::Validation)?;

        let context_cap = config.contexts.total_contexts.sample(rng);
        // Moby Dick is 1.2Mb. 128Kb should be more than enough for metric
        // names, descriptions, etc.
        let str_pool = Rc::new(strings::RandomStringPool::with_size(rng, 128_000));
        let rt_gen = ResourceTemplateGenerator::new(&config, &str_pool, rng)?;

        Ok(Self {
            pool: Pool::new(context_cap, max_overhead_bytes, rt_gen),
            scratch: RefCell::new(BytesMut::with_capacity(4096)),
            tick: 0,
            incr_f: 0.0,
            incr_i: 0,
            data_points_per_resource: 0,
            data_points_per_block: 0,
            histogram_count_limits: config.histogram_count_limits,
        })
    }
}

#[expect(clippy::too_many_lines)]
impl<'a> SizedGenerator<'a> for OpentelemetryMetrics {
    type Output = ResourceMetrics;
    type Error = Error;

    /// Generate OTLP metrics with the following enhancements:
    ///
    /// * Cumulative sums evolve from their prior value each tick; monotonic
    ///   cumulative sums only increase while non-monotonic cumulative sums may
    ///   move in either direction
    /// * Timestamps advance monotonically based on internal tick counter
    ///   starting at epoch
    /// * Each call advances the tick counter by a random amount (1-60)
    fn generate<R>(&'a mut self, rng: &mut R, budget: &mut usize) -> Result<Self::Output, Error>
    where
        R: rand::Rng + ?Sized,
    {
        let original_budget = *budget;

        self.tick += rng.random_range(1..=60);
        self.incr_f += rng.random_range(1.0..=100.0);
        self.incr_i += rng.random_range(1_i64..=100_i64);

        let tpl: &mut ResourceMetrics = match self.pool.fetch_mut(rng, budget) {
            Ok(template) => template,
            Err(PoolError::EmptyChoice) => {
                debug!("Pool was unable to satify request for {budget} size");
                Err(PoolError::EmptyChoice)?
            }
            Err(e) => Err(e)?,
        };

        // Update data points in each metric. For gauges we use random values,
        // for accumulating sums we increment by a fixed amount per tick.
        // All timestamps are updated based on the current tick.
        let mut data_points_count = 0;

        for scope_metrics in &mut tpl.scope_metrics {
            for metric in &mut scope_metrics.metrics {
                if let Some(data) = &mut metric.data {
                    match data {
                        Data::Gauge(gauge) => {
                            data_points_count += gauge.data_points.len() as u64;
                            for point in &mut gauge.data_points {
                                point.time_unix_nano = self.tick * TIME_INCREMENT_NANOS;
                                if let Some(value) = &mut point.value {
                                    match value {
                                        number_data_point::Value::AsDouble(v) => {
                                            *v = rng.random();
                                        }
                                        number_data_point::Value::AsInt(v) => {
                                            *v = rng.random();
                                        }
                                    }
                                }
                            }
                        }
                        Data::Sum(sum) => {
                            data_points_count += sum.data_points.len() as u64;
                            let is_cumulative = sum.aggregation_temporality
                                == AggregationTemporality::Cumulative as i32;
                            for point in &mut sum.data_points {
                                point.time_unix_nano = self.tick * TIME_INCREMENT_NANOS;
                                if let Some(value) = &mut point.value {
                                    match value {
                                        number_data_point::Value::AsDouble(v) => {
                                            if is_cumulative {
                                                if sum.is_monotonic {
                                                    *v += self.incr_f;
                                                } else {
                                                    *v += rng
                                                        .random_range(-self.incr_f..=self.incr_f);
                                                }
                                            } else {
                                                *v = rng.random();
                                            }
                                        }
                                        #[allow(clippy::cast_possible_wrap)]
                                        number_data_point::Value::AsInt(v) => {
                                            if is_cumulative {
                                                if sum.is_monotonic {
                                                    *v += self.incr_i;
                                                } else {
                                                    *v += rng
                                                        .random_range(-self.incr_i..=self.incr_i);
                                                }
                                            } else {
                                                *v = rng.random();
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Data::Histogram(hist) => {
                            data_points_count += hist.data_points.len() as u64;
                            let is_cumulative = hist.aggregation_temporality
                                == AggregationTemporality::Cumulative as i32;
                            for point in &mut hist.data_points {
                                point.time_unix_nano = self.tick * TIME_INCREMENT_NANOS;
                                if is_cumulative {
                                    let previous_min = point.min;
                                    let previous_max = point.max;
                                    // Cumulative: bucket_counts and sum only
                                    // grow, mirroring monotonic sum behavior.
                                    // incr_i always positive so cast is safe.
                                    #[allow(clippy::cast_sign_loss)]
                                    let increment = self.incr_i as u64;
                                    for bc in &mut point.bucket_counts {
                                        increment_bounded_count(
                                            bc,
                                            increment,
                                            self.histogram_count_limits.bucket,
                                        );
                                    }
                                    point.count = checked_count_sum(
                                        point.bucket_counts.iter().copied(),
                                        self.histogram_count_limits.total,
                                    );
                                    set_histogram_min_max(point, rng);
                                    if let (Some(previous), Some(current)) =
                                        (previous_min, point.min.as_mut())
                                    {
                                        *current = current.min(previous);
                                    }
                                    if let Some((_, last)) =
                                        populated_bucket_range(&point.bucket_counts)
                                    {
                                        let (_, upper) = histogram_bucket_bounds(point, last);
                                        point.max = Some(upper + self.incr_f);
                                    }
                                    if let (Some(previous), Some(current)) =
                                        (previous_max, point.max.as_mut())
                                    {
                                        *current = current.max(previous);
                                    }
                                    if let Some(sum) = &mut point.sum {
                                        *sum += self.incr_f;
                                    }
                                    set_histogram_sum_at_least_max(point);
                                } else {
                                    // Delta: fresh observations each window.
                                    // Use 1..=10 (not 0..=10) so count stays
                                    // non-zero and the encoded size is stable.
                                    for bc in &mut point.bucket_counts {
                                        *bc = rng
                                            .random_range(1_u64..=10)
                                            .min(self.histogram_count_limits.bucket);
                                    }
                                    point.count = checked_count_sum(
                                        point.bucket_counts.iter().copied(),
                                        self.histogram_count_limits.total,
                                    );
                                    set_histogram_min_max(point, rng);
                                    if let Some(sum) = &mut point.sum {
                                        *sum = rng.random_range(1.0_f64..=1000.0);
                                    }
                                    set_histogram_sum_at_least_max(point);
                                }
                            }
                        }
                        Data::ExponentialHistogram(exp_hist) => {
                            data_points_count += exp_hist.data_points.len() as u64;
                            let is_cumulative = exp_hist.aggregation_temporality
                                == AggregationTemporality::Cumulative as i32;
                            for point in &mut exp_hist.data_points {
                                point.time_unix_nano = self.tick * TIME_INCREMENT_NANOS;
                                if is_cumulative {
                                    let previous_min = point.min;
                                    let previous_max = point.max;
                                    // Cumulative: zero, positive, and negative
                                    // bucket counts only grow.
                                    #[allow(clippy::cast_sign_loss)]
                                    let increment = self.incr_i as u64;
                                    increment_bounded_count(
                                        &mut point.zero_count,
                                        increment,
                                        self.histogram_count_limits.zero,
                                    );
                                    let positive_count =
                                        point.positive.as_mut().map_or(0, |positive| {
                                            increment_exp_bucket_counts(
                                                positive,
                                                increment,
                                                self.histogram_count_limits.bucket,
                                            )
                                        });
                                    let negative_count =
                                        point.negative.as_mut().map_or(0, |negative| {
                                            increment_exp_bucket_counts(
                                                negative,
                                                increment,
                                                self.histogram_count_limits.bucket,
                                            )
                                        });
                                    point.count = checked_count_sum(
                                        [point.zero_count, positive_count, negative_count],
                                        self.histogram_count_limits.total,
                                    );
                                    set_exp_histogram_min_max(point, rng);
                                    if let Some(negative) = &point.negative
                                        && let Some((_, last)) =
                                            exp_histogram_populated_index_range(negative)
                                    {
                                        let (_, upper) =
                                            exp_histogram_bucket_bounds(point.scale, last);
                                        point.min = Some(-upper);
                                    }
                                    if let (Some(previous), Some(current)) =
                                        (previous_min, point.min.as_mut())
                                    {
                                        *current = current.min(previous);
                                    }
                                    if let Some(positive) = &point.positive
                                        && let Some((_, last)) =
                                            exp_histogram_populated_index_range(positive)
                                    {
                                        let (_, upper) =
                                            exp_histogram_bucket_bounds(point.scale, last);
                                        point.max = Some(upper + self.incr_f);
                                    }
                                    if let (Some(previous), Some(current)) =
                                        (previous_max, point.max.as_mut())
                                    {
                                        *current = current.max(previous);
                                    }
                                    if let Some(sum) = &mut point.sum {
                                        *sum += self.incr_f;
                                    }
                                    set_exp_histogram_sum_at_least_max(point);
                                } else {
                                    // Delta: fresh observations each window.
                                    point.zero_count = rng
                                        .random_range(1_u64..=10)
                                        .min(self.histogram_count_limits.zero);
                                    let positive_count =
                                        point.positive.as_mut().map_or(0, |positive| {
                                            randomize_exp_bucket_counts(
                                                positive,
                                                rng,
                                                self.histogram_count_limits.bucket,
                                            )
                                        });
                                    let negative_count =
                                        point.negative.as_mut().map_or(0, |negative| {
                                            randomize_exp_bucket_counts(
                                                negative,
                                                rng,
                                                self.histogram_count_limits.bucket,
                                            )
                                        });
                                    point.count = checked_count_sum(
                                        [point.zero_count, positive_count, negative_count],
                                        self.histogram_count_limits.total,
                                    );
                                    set_exp_histogram_min_max(point, rng);
                                    if let Some(sum) = &mut point.sum {
                                        *sum = rng.random_range(1.0_f64..=1000.0);
                                    }
                                    set_exp_histogram_sum_at_least_max(point);
                                }
                            }
                        }
                        Data::Summary(summary) => {
                            data_points_count += summary.data_points.len() as u64;
                            for point in &mut summary.data_points {
                                point.time_unix_nano = self.tick * TIME_INCREMENT_NANOS;
                            }
                        }
                    }
                }
            }
        }

        let required_bytes = tpl.encoded_len();
        if required_bytes > original_budget {
            *budget = original_budget;
            debug!(
                ?required_bytes,
                ?original_budget,
                "Generated metric exceeded request budget"
            );
            Err(PoolError::EmptyChoice)?;
        }
        *budget = original_budget - required_bytes;
        self.data_points_per_resource = data_points_count;

        Ok(tpl.clone())
    }
}

impl crate::Serialize for OpentelemetryMetrics {
    fn to_bytes<W, R>(&mut self, mut rng: R, max_bytes: usize, writer: &mut W) -> Result<(), Error>
    where
        R: rand::Rng + Sized,
        W: Write,
    {
        // Our approach here is simple: pack v1::ResourceMetrics from the
        // OpentelemetryMetrics generator into a ExportMetricsServiceRequest
        // until we hit max_bytes worth of serialized bytes.
        let mut bytes_remaining = max_bytes;
        let mut request = ExportMetricsServiceRequest {
            resource_metrics: Vec::with_capacity(8),
        };

        let mut total_data_points = 0;
        let loop_id: u32 = rng.random();

        // Build up the request by adding ResourceMetrics one by one until we
        // would exceed max_bytes.
        //
        // Example: max_bytes = 1000
        //
        // - Request with 0 ResourceMetrics: encoded size = 100 bytes
        // - Add ResourceMetrics #1: encoded size = 400 bytes (still under 1000,
        //   continue)
        // - Add ResourceMetrics #2: encoded size = 700 bytes (still under 1000,
        //   continue)
        // - Add ResourceMetrics #3: encoded size = 1050 bytes (over 1000!)
        // - Code detects overflow, pops #3, breaks the loop
        // - Request now has #1 and #2, encoded size = 700 bytes
        //
        // When we call generate we pass bytes_remaining as the budget. After
        // adding ResourceMetrics #2, we set bytes_remaining = 1000 - 700 =
        // 300. So when generating #3, we tell it "you have 300 bytes to work
        // with". The generate method might return something that encodes to 250
        // bytes on its own.
        //
        // But, protobuf encoding isn't strictly additive. When we add that 250
        // byte ResourceMetrics to a request that's already 700 bytes, the
        // combined encoding might be > 1000 bytes (not 950) due to additional
        // framing, length prefixes, field tags or whatever.  We handle this by
        // checking after adding and removing the item if it exceeds the budget.
        while bytes_remaining >= SMALLEST_PROTOBUF {
            if let Ok(rm) = self.generate(&mut rng, &mut bytes_remaining) {
                total_data_points += self.data_points_per_resource;
                request.resource_metrics.push(rm);

                let required_bytes = request.encoded_len();
                debug!(
                    ?loop_id,
                    ?max_bytes,
                    ?bytes_remaining,
                    ?required_bytes,
                    ?SMALLEST_PROTOBUF,
                    "to_bytes inner loop"
                );
                if required_bytes > max_bytes {
                    total_data_points -= self.data_points_per_resource;
                    drop(request.resource_metrics.pop());
                    break;
                }
                bytes_remaining = max_bytes.saturating_sub(required_bytes);
            } else {
                // A template may fit its cached size but exceed the remaining
                // budget after live fields are updated. Stop rather than
                // asserting on the pre-update pool size.
                break;
            }
        }

        let needed = request.encoded_len();
        {
            let mut buf = self.scratch.borrow_mut();
            buf.clear(); // keep the allocation, drop the contents
            let capacity = buf.capacity();
            let diff = capacity.saturating_sub(needed);
            if buf.capacity() < needed {
                buf.reserve(diff); // at most one malloc here
            }
            request.encode(&mut *buf)?;
            writer.write_all(&buf)?;
        }

        self.data_points_per_block = total_data_points;

        Ok(())
    }

    fn data_points_generated(&self) -> Option<u64> {
        Some(self.data_points_per_block)
    }
}

#[cfg(test)]
mod test {
    use super::{
        Config, Contexts, HistogramCountLimits, OpentelemetryMetrics, ResourceMetrics,
        SMALLEST_PROTOBUF, randomize_exp_bucket_counts,
    };
    use crate::{Serialize, SizedGenerator, common::config::ConfRange};
    use opentelemetry_proto::tonic::common::v1::any_value;
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, ExponentialHistogramDataPoint, HistogramDataPoint, Metric,
        NumberDataPoint, ScopeMetrics, exponential_histogram_data_point, metric::Data,
        number_data_point,
    };
    use opentelemetry_proto::tonic::{
        collector::metrics::v1::ExportMetricsServiceRequest, metrics::v1::Gauge,
    };
    use proptest::prelude::*;
    use prost::Message;
    use rand::{SeedableRng, rngs::SmallRng};
    use rustc_hash::FxHashMap;
    use std::{
        collections::{BTreeMap, HashSet},
        hash::{DefaultHasher, Hash, Hasher},
    };

    // Invariant: for all limits and random seeds, delta exponential bucket
    // counts do not exceed the configured limit.
    proptest! {
        #[test]
        fn randomized_exponential_bucket_counts_obey_limit(
            seed: u64,
            limit in 0_u64..=10,
            bucket_count in 0_usize..32,
        ) {
            let mut buckets = exponential_histogram_data_point::Buckets {
                offset: 0,
                bucket_counts: vec![0; bucket_count],
            };
            let mut rng = SmallRng::seed_from_u64(seed);

            randomize_exp_bucket_counts(&mut buckets, &mut rng, limit);

            prop_assert!(buckets.bucket_counts.iter().all(|count| *count <= limit));
        }
    }

    // Budget always decreases equivalent to the size of the returned value.
    proptest! {
        #[test]
        fn generate_decrease_budget(
            seed: u64,
            total_contexts in 1..1_000_u32,
            attributes_per_resource in 0..20_u8,
            scopes_per_resource in 0..20_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 0..20_u8,
            attributes_per_metric in 0..10_u8,
            steps in 1..u8::MAX,
        ) {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(total_contexts),
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                ..Default::default()
            };

            let mut budget = 10_000_000;
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;

            for _ in 0..steps {
                let prev = budget;
                match otel_metrics.generate(&mut rng, &mut budget) {
                    Ok(rm) => prop_assert_eq!(prev-rm.encoded_len(), budget),
                    Err(crate::Error::Pool(_)) => break,
                    Err(e) => return Err(e.into())
                }
            }
        }
    }

    // Generation of metrics must be deterministic. In order to assert this
    // property we generate two instances of OpentelemetryMetrics from disinct
    // rngs and drive them forward for a random amount of steps, asserting equal
    // outcomes.
    proptest! {
        #[test]
        fn is_deterministic(
            seed: u64,
            total_contexts in 1..1_000_u32,
            attributes_per_resource in 0..20_u8,
            scopes_per_resource in 0..20_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 0..20_u8,
            attributes_per_metric in 0..10_u8,
            steps in 1..u8::MAX,
            budget in 128..2048_usize,
        ) {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(total_contexts),
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                ..Default::default()
            };

            let mut b1 = budget;
            let mut rng1 = SmallRng::seed_from_u64(seed);
            let mut otel_metrics1 = OpentelemetryMetrics::new(config, budget, &mut rng1)?;
            let mut b2 = budget;
            let mut rng2 = SmallRng::seed_from_u64(seed);
            let mut otel_metrics2 = OpentelemetryMetrics::new(config, budget, &mut rng2)?;

            for _ in 0..steps {
                if let Ok(gen_1) = otel_metrics1.generate(&mut rng1, &mut b1) {
                    let gen_2 = otel_metrics2.generate(&mut rng2, &mut b2).expect("gen_2 was not Ok");
                    prop_assert_eq!(gen_1, gen_2);
                    prop_assert_eq!(b1, b2);
                } else {
                    break;
                }
            }
        }
    }

    // Generation of metrics must be context bounded. If `generate` is called
    // more than total_context times only total_context contexts should be
    // produced.
    proptest! {
        #[test]
        fn contexts_bound_metric_generation(
            seed: u64,
            total_contexts_min in 1..4_u32,
            total_contexts_max in 5..100_u32,
            attributes_per_resource in 0..25_u8,
            scopes_per_resource in 1..10_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 1..10_u8,
            attributes_per_metric in 0..100_u8,
            budget in 128..2048_usize,
        ) {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Inclusive { min: total_contexts_min, max: total_contexts_max },
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                ..Default::default()
            };

            let mut ids = HashSet::new();
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut b = budget;
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;

            let total_generations = total_contexts_max + (total_contexts_max / 2);
            for _ in 0..total_generations {
                if let Ok(res) = otel_metrics.generate(&mut rng, &mut b) {
                    let id = context_id(&res);
                    ids.insert(id);
                }
            }

            let actual_contexts = ids.len();
            let bounded_above = actual_contexts <= total_contexts_max as usize;
            prop_assert!(bounded_above,
                         "expected {actual_contexts} ≤ {total_contexts_max}");
        }
    }

    // We want to be sure that the serialized size of the payload does not
    // exceed `budget`.
    proptest! {
        #[test]
        fn payload_not_exceed_max_bytes(
            seed: u64,
            total_contexts in 1..1_000_u32,
            attributes_per_resource in 0..20_u8,
            scopes_per_resource in 0..20_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 0..20_u8,
            attributes_per_metric in 0..10_u8,
            budget in SMALLEST_PROTOBUF..2048_usize,
        ) {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(total_contexts),
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                ..Default::default()
            };
            let mut rng = SmallRng::seed_from_u64(seed);
            let max_bytes = 10_000;
            let mut metrics = OpentelemetryMetrics::new(config, max_bytes, &mut rng)
                .expect("failed to create metrics generator");

            let mut bytes = Vec::new();
            metrics
                .to_bytes(&mut rng, budget, &mut bytes)
                .expect("failed to convert to bytes");
            assert!(
                bytes.len() <= budget,
                "max len: {budget}, actual: {}",
                bytes.len()
            );
        }
    }

    // We want to know that every payload produced by this type actually
    // deserializes as a collection of OTEL metrics.
    #[test]
    fn payload_deserializes() {
        let config = Config {
            contexts: Contexts {
                total_contexts: ConfRange::Constant(5),
                attributes_per_resource: ConfRange::Constant(3),
                scopes_per_resource: ConfRange::Constant(2),
                attributes_per_scope: ConfRange::Constant(1),
                metrics_per_scope: ConfRange::Constant(3),
                attributes_per_metric: ConfRange::Constant(2),
            },
            ..Default::default()
        };

        let max_bytes = 256;
        let mut rng = SmallRng::seed_from_u64(42);
        let mut metrics = OpentelemetryMetrics::new(config, max_bytes, &mut rng)
            .expect("failed to create metrics generator");

        let mut bytes: Vec<u8> = Vec::new();
        metrics
            .to_bytes(&mut rng, max_bytes, &mut bytes)
            .expect("failed to convert to bytes");

        ExportMetricsServiceRequest::decode(bytes.as_slice())
            .expect("failed to decode the message from the buffer");
    }

    // Confirm that configuration bounds are naively obeyed. For instance, this
    // test will pass if every resource generated has identical attributes, etc
    // etc. Confirmation of context bounds being obeyed -- implying examination
    // of attributes et al -- is appropriate for another property test.
    proptest! {
        #[test]
        fn counts_within_bounds(
            seed: u64,
            total_contexts in 1..1_000_u32,
            attributes_per_resource in 0..20_u8,
            scopes_per_resource in 0..20_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 0..20_u8,
            attributes_per_metric in 0..10_u8,
            steps in 1..u8::MAX,
            budget in SMALLEST_PROTOBUF..2048_usize,
        ) {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(total_contexts),
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                ..Default::default()
            };

            let mut b = budget;
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;

            for _ in 0..steps {
                if let Ok(metric) = otel_metrics.generate(&mut rng, &mut b) {
                    if let Some(resource) = &metric.resource {
                        prop_assert!(
                            resource.attributes.len() <= attributes_per_resource as usize,
                            "Resource attributes count {len} exceeds configured maximum {attributes_per_resource}",
                            len = resource.attributes.len(),
                        );
                    }

                    prop_assert!(
                        metric.scope_metrics.len() <= scopes_per_resource as usize,
                        "Scopes per resource count {len} exceeds configured maximum {scopes_per_resource}",
                        len = metric.scope_metrics.len(),
                    );

                    for scope in &metric.scope_metrics {
                        if let Some(scope) = &scope.scope {
                            prop_assert!(
                                scope.attributes.len() <= attributes_per_scope as usize,
                                "Scope attributes count {len} exceeds configured maximum {attributes_per_scope}",
                                len = scope.attributes.len(),
                            );
                        }

                        prop_assert!(
                            scope.metrics.len() <= metrics_per_scope as usize,
                            "Metrics per scope count {len} exceeds configured maximum {metrics_per_scope}",
                            len = scope.metrics.len(),
                        );

                        for metric in &scope.metrics {
                            prop_assert!(
                                metric.metadata.len() <= attributes_per_metric as usize,
                                "Metric attributes count {len} exceeds configured maximum {attributes_per_metric}",
                                len = metric.metadata.len(),
                            );
                        }
                    }
                }
            }
        }
    }

    /// Extracts and hashes the context from a `ResourceMetrics`.
    ///
    /// A context is defined by the unique combination of:
    /// - Resource attributes
    /// - Scope attributes
    /// - Metric name, attributes, data kind, and unit
    fn context_id(metric: &ResourceMetrics) -> u64 {
        let mut hasher = DefaultHasher::new();

        // Hash resource attributes
        if let Some(resource) = &metric.resource {
            for attr in &resource.attributes {
                attr.key.hash(&mut hasher);
                if let Some(value) = &attr.value
                    && let Some(any_value::Value::StringValue(s)) = &value.value
                {
                    s.hash(&mut hasher);
                }
            }
        }

        // Hash each scope's context
        for scope_metrics in &metric.scope_metrics {
            // Hash scope attributes
            if let Some(scope) = &scope_metrics.scope {
                for attr in &scope.attributes {
                    attr.key.hash(&mut hasher);
                    if let Some(value) = &attr.value
                        && let Some(any_value::Value::StringValue(s)) = &value.value
                    {
                        s.hash(&mut hasher);
                    }
                }
            }

            // Hash each metric's context
            for metric in &scope_metrics.metrics {
                // Hash metric name
                metric.name.hash(&mut hasher);

                // Hash metric attributes
                for attr in &metric.metadata {
                    attr.key.hash(&mut hasher);
                    if let Some(value) = &attr.value
                        && let Some(any_value::Value::StringValue(s)) = &value.value
                    {
                        s.hash(&mut hasher);
                    }
                }

                // Hash metric data kind and unit
                metric.unit.hash(&mut hasher);
                if let Some(data) = &metric.data {
                    match data {
                        Data::Gauge(_) => "gauge".hash(&mut hasher),
                        Data::Sum(sum) => {
                            "sum".hash(&mut hasher);
                            sum.aggregation_temporality.hash(&mut hasher);
                            sum.is_monotonic.hash(&mut hasher);
                        }
                        // Add other metric types as needed
                        _ => "unknown".hash(&mut hasher),
                    }
                }
            }
        }

        hasher.finish()
    }

    // Ensures that the context_id function serves as an equality test, ignoring
    // value differences etc.
    proptest! {
        #[test]
        fn context_is_equality(
            seed: u64,
            total_contexts in 1..1_000_u32,
            attributes_per_resource in 0..20_u8,
            scopes_per_resource in 1..20_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 1..20_u8,
            attributes_per_metric in 0..10_u8,
            budget in SMALLEST_PROTOBUF..4098_usize,
        ) {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(total_contexts),
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                ..Default::default()
            };

            let mut b1 = budget;
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;
            let metric1 = otel_metrics.generate(&mut rng, &mut b1);

            // Generate two identical metrics
            let mut b2 = budget;
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;
            let metric2 = otel_metrics.generate(&mut rng, &mut b2);

            // Ensure that the metrics are equal and that their contexts, when
            // applicable, are also equal.
            if let Ok(m1) = metric1 {
                let m2 = metric2.unwrap();
                prop_assert_eq!(context_id(&m1), context_id(&m2));
                prop_assert_eq!(m1, m2);
            }
        }
    }

    // Property: timestamps are monotonic
    proptest! {
        #[test]
        fn timestamps_increase_monotonically(
            seed: u64,
            total_contexts in 1..1_000_u32,
            attributes_per_resource in 0..20_u8,
            scopes_per_resource in 0..20_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 0..20_u8,
            attributes_per_metric in 0..10_u8,
            steps in 1..u8::MAX,
            budget in SMALLEST_PROTOBUF..2048_usize,
        ) {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(total_contexts),
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                ..Default::default()
            };

            let mut budget = budget;
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;

            let mut timestamps_by_metric: FxHashMap<u64, Vec<u64>> = FxHashMap::default();

            for _ in 0..steps {
                if let Ok(resource_metric) = otel_metrics.generate(&mut rng, &mut budget) {
                    for scope_metric in &resource_metric.scope_metrics {
                        for metric in &scope_metric.metrics {
                            let id = context_id(&resource_metric);

                            if let Some(data) = &metric.data {
                                match data {
                                    Data::Gauge(gauge) => {
                                        for point in &gauge.data_points {
                                            timestamps_by_metric
                                                .entry(id)
                                                .or_default()
                                                .push(point.time_unix_nano);
                                        }
                                    },
                                    Data::Sum(sum) => {
                                        for point in &sum.data_points {
                                            timestamps_by_metric
                                                .entry(id)
                                                .or_default()
                                                .push(point.time_unix_nano);
                                        }
                                    },
                                    Data::Histogram(histogram) => {
                                        for point in &histogram.data_points {
                                            timestamps_by_metric
                                                .entry(id)
                                                .or_default()
                                                .push(point.time_unix_nano);
                                        }
                                    },
                                    Data::ExponentialHistogram(exp_histogram) => {
                                        for point in &exp_histogram.data_points {
                                            timestamps_by_metric
                                                .entry(id)
                                                .or_default()
                                                .push(point.time_unix_nano);
                                        }
                                    },
                                    Data::Summary(summary) => {
                                        for point in &summary.data_points {
                                            timestamps_by_metric
                                                .entry(id)
                                                .or_default()
                                                .push(point.time_unix_nano);
                                        }
                                    },
                                }
                            }
                        }
                    }
                }
            }

            if !timestamps_by_metric.is_empty() {
                // For each metric, verify its timestamps increase monotonically
                for (metric_id, timestamps) in &timestamps_by_metric {
                    if timestamps.len() > 1 {
                        for i in 1..timestamps.len() {
                            let current = timestamps[i];
                            let previous = timestamps[i-1]; // safety: iterator begins at 1
                            prop_assert!(
                                current >= previous,
                                "Timestamp for metric {metric_id} did not increase monotonically: current={current}, previous={previous}",
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    #[expect(clippy::too_many_lines)]
    fn data_points_include_attributes() -> Result<(), crate::Error> {
        let configs = [
            super::MetricWeights {
                gauge: 1,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 0,
            },
            super::MetricWeights {
                gauge: 0,
                sum_delta: 1,
                sum_cumulative: 1,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 0,
            },
            super::MetricWeights {
                gauge: 0,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 1,
                histogram_cumulative: 1,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 0,
            },
            super::MetricWeights {
                gauge: 0,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 1,
                exp_histogram_cumulative: 1,
                summary: 0,
            },
            super::MetricWeights {
                gauge: 0,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 1,
            },
        ];

        for metric_weights in configs {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(10),
                    attributes_per_resource: ConfRange::Constant(1),
                    scopes_per_resource: ConfRange::Constant(1),
                    attributes_per_scope: ConfRange::Constant(0),
                    metrics_per_scope: ConfRange::Constant(4),
                    attributes_per_metric: ConfRange::Constant(1),
                },
                metric_weights,
                ..Default::default()
            };
            let mut budget = 1_000_000;
            let mut rng = SmallRng::seed_from_u64(42);
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;
            let resource_metric = otel_metrics.generate(&mut rng, &mut budget)?;

            for scope_metric in &resource_metric.scope_metrics {
                for metric in &scope_metric.metrics {
                    match &metric.data {
                        Some(Data::Gauge(gauge)) => {
                            for point in &gauge.data_points {
                                assert!(!point.attributes.is_empty());
                            }
                        }
                        Some(Data::Sum(sum)) => {
                            for point in &sum.data_points {
                                assert!(!point.attributes.is_empty());
                            }
                        }
                        Some(Data::Histogram(histogram)) => {
                            for point in &histogram.data_points {
                                assert!(!point.attributes.is_empty());
                            }
                        }
                        Some(Data::ExponentialHistogram(exp_histogram)) => {
                            for point in &exp_histogram.data_points {
                                assert!(!point.attributes.is_empty());
                            }
                        }
                        Some(Data::Summary(summary)) => {
                            for point in &summary.data_points {
                                assert!(!point.attributes.is_empty());
                            }
                        }
                        None => {}
                    }
                }
            }
        }

        Ok(())
    }

    #[test]
    fn histograms_populate_min_max() -> Result<(), crate::Error> {
        let configs = [
            super::MetricWeights {
                gauge: 0,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 1,
                histogram_cumulative: 1,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 0,
            },
            super::MetricWeights {
                gauge: 0,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 1,
                exp_histogram_cumulative: 1,
                summary: 0,
            },
        ];

        for metric_weights in configs {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(10),
                    attributes_per_resource: ConfRange::Constant(1),
                    scopes_per_resource: ConfRange::Constant(1),
                    attributes_per_scope: ConfRange::Constant(0),
                    metrics_per_scope: ConfRange::Constant(8),
                    attributes_per_metric: ConfRange::Constant(0),
                },
                metric_weights,
                ..Default::default()
            };
            let mut budget = 1_000_000;
            let mut rng = SmallRng::seed_from_u64(42);
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;
            let resource_metric = otel_metrics.generate(&mut rng, &mut budget)?;

            for scope_metric in &resource_metric.scope_metrics {
                for metric in &scope_metric.metrics {
                    match &metric.data {
                        Some(Data::Histogram(histogram)) => {
                            for point in &histogram.data_points {
                                assert_eq!(point.count, point.bucket_counts.iter().sum::<u64>());
                                assert!(point.min.is_some());
                                assert!(point.max.is_some());
                                assert!(point.min <= point.max);
                                if let (Some(sum), Some(max)) = (point.sum, point.max) {
                                    assert!(sum >= max);
                                }
                            }
                        }
                        Some(Data::ExponentialHistogram(exp_histogram)) => {
                            for point in &exp_histogram.data_points {
                                let positive_count = point
                                    .positive
                                    .as_ref()
                                    .map_or(0, |buckets| buckets.bucket_counts.iter().sum());
                                let negative_count = point
                                    .negative
                                    .as_ref()
                                    .map_or(0, |buckets| buckets.bucket_counts.iter().sum());
                                assert_eq!(
                                    point.count,
                                    point.zero_count + positive_count + negative_count
                                );
                                assert!(point.min.is_some());
                                assert!(point.max.is_some());
                                assert!(point.min <= point.max);
                                if let (Some(sum), Some(max)) = (point.sum, point.max) {
                                    assert!(sum >= max);
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }

        Ok(())
    }

    fn first_histogram_point(resource_metric: &ResourceMetrics) -> &HistogramDataPoint {
        for scope_metric in &resource_metric.scope_metrics {
            for metric in &scope_metric.metrics {
                if let Some(Data::Histogram(histogram)) = &metric.data
                    && let Some(point) = histogram.data_points.first()
                {
                    return point;
                }
            }
        }
        panic!("expected a histogram data point")
    }

    fn first_exp_histogram_point(
        resource_metric: &ResourceMetrics,
    ) -> &ExponentialHistogramDataPoint {
        for scope_metric in &resource_metric.scope_metrics {
            for metric in &scope_metric.metrics {
                if let Some(Data::ExponentialHistogram(histogram)) = &metric.data
                    && let Some(point) = histogram.data_points.first()
                {
                    return point;
                }
            }
        }
        panic!("expected an exponential histogram data point")
    }

    fn assert_non_decreasing_buckets(previous: &[u64], current: &[u64]) {
        assert_eq!(previous.len(), current.len());
        for (previous, current) in previous.iter().zip(current) {
            assert!(current >= previous);
        }
    }

    #[test]
    fn cumulative_histograms_preserve_state_across_generations() -> Result<(), crate::Error> {
        let configs = [
            super::MetricWeights {
                gauge: 0,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 0,
                histogram_cumulative: 1,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 0,
            },
            super::MetricWeights {
                gauge: 0,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 1,
                summary: 0,
            },
        ];

        for metric_weights in configs {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(1),
                    attributes_per_resource: ConfRange::Constant(1),
                    scopes_per_resource: ConfRange::Constant(1),
                    attributes_per_scope: ConfRange::Constant(0),
                    metrics_per_scope: ConfRange::Constant(1),
                    attributes_per_metric: ConfRange::Constant(0),
                },
                metric_weights,
                ..Default::default()
            };
            let mut rng = SmallRng::seed_from_u64(42);
            let mut otel_metrics = OpentelemetryMetrics::new(config, 1_000_000, &mut rng)?;
            let mut budget = 1_000_000;
            let first = otel_metrics.generate(&mut rng, &mut budget)?;
            budget = 1_000_000;
            let second = otel_metrics.generate(&mut rng, &mut budget)?;

            if metric_weights.histogram_cumulative > 0 {
                let previous = first_histogram_point(&first);
                let current = first_histogram_point(&second);
                assert_non_decreasing_buckets(&previous.bucket_counts, &current.bucket_counts);
                assert_eq!(current.count, current.bucket_counts.iter().sum::<u64>());
                assert!(current.count >= previous.count);
                assert!(current.time_unix_nano > previous.time_unix_nano);
                assert_eq!(current.start_time_unix_nano, previous.start_time_unix_nano);
                assert!(current.sum >= previous.sum);
                assert!(current.min <= previous.min);
                assert!(current.max >= previous.max);
            } else {
                let previous = first_exp_histogram_point(&first);
                let current = first_exp_histogram_point(&second);
                assert!(current.zero_count >= previous.zero_count);
                assert!(current.count >= previous.count);
                assert!(current.sum >= previous.sum);
                assert!(current.min <= previous.min);
                assert!(current.max >= previous.max);
                let previous_positive = previous.positive.as_ref().expect("positive buckets");
                let current_positive = current.positive.as_ref().expect("positive buckets");
                assert_non_decreasing_buckets(
                    &previous_positive.bucket_counts,
                    &current_positive.bucket_counts,
                );
                let previous_negative = previous.negative.as_ref().expect("negative buckets");
                let current_negative = current.negative.as_ref().expect("negative buckets");
                assert_non_decreasing_buckets(
                    &previous_negative.bucket_counts,
                    &current_negative.bucket_counts,
                );
            }
        }

        Ok(())
    }

    // Property: tick tally in OpentelemetryMetrics increase with calls to
    // `generate`.
    proptest! {
        #[test]
        fn increasing_ticks(
            seed: u64,
            total_contexts in 1..1_000_u32,
            attributes_per_resource in 0..20_u8,
            scopes_per_resource in 0..20_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 0..20_u8,
            attributes_per_metric in 0..10_u8,
            budget in SMALLEST_PROTOBUF..4098_usize,
        ) {
            let config = Config {
                contexts: Contexts {
                    total_contexts: ConfRange::Constant(total_contexts),
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                metric_weights: super::MetricWeights {
                    gauge: 0,   // Only generate sum metrics
                    sum_delta: 50,
                    sum_cumulative: 50,
                    histogram_delta: 0,
                    histogram_cumulative: 0,
                    exp_histogram_delta: 0,
                    exp_histogram_cumulative: 0,
                    summary: 0,
                },
                ..Default::default()
            };

            let mut budget = budget;
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;
            let prev = otel_metrics.tick;
            let _ = otel_metrics.generate(&mut rng, &mut budget);
            let cur = otel_metrics.tick;

            prop_assert!(cur > prev, "Ticks did not advance properly: current: {cur}, previous: {prev}");
        }
    }

    fn assert_accumulating_sums_only_increase(
        seed: u64,
        contexts: Contexts,
        budget: usize,
    ) -> Result<(), TestCaseError> {
        let config = Config {
            contexts,
            metric_weights: super::MetricWeights {
                gauge: 0, // Only generate sum metrics
                sum_delta: 50,
                sum_cumulative: 50,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 0,
            },
            ..Default::default()
        };

        let mut rng = SmallRng::seed_from_u64(seed);
        let mut otel_metrics = OpentelemetryMetrics::new(config, budget, &mut rng)?;

        let mut previous_values: BTreeMap<(u64, usize, usize, usize), number_data_point::Value> =
            BTreeMap::new();

        // Generate repeated samples with the constrained budget to exercise
        // repeated selection of stored contexts while checking per-series
        // monotonicity for cumulative monotonic sums.
        for _ in 0..2 {
            let mut call_budget = budget;
            if let Ok(resource_metrics) = otel_metrics.generate(&mut rng, &mut call_budget) {
                let id = context_id(&resource_metrics);
                for (scope_idx, scope_metric) in resource_metrics.scope_metrics.iter().enumerate() {
                    for (metric_idx, metric) in scope_metric.metrics.iter().enumerate() {
                        if let Some(Data::Sum(sum)) = &metric.data
                            && sum.is_monotonic
                            && sum.aggregation_temporality
                                == AggregationTemporality::Cumulative as i32
                        {
                            for (point_idx, point) in sum.data_points.iter().enumerate() {
                                if let Some(current) = point.value {
                                    let key = (id, scope_idx, metric_idx, point_idx);
                                    if let Some(previous) = previous_values.insert(key, current) {
                                        match (previous, current) {
                                            (
                                                number_data_point::Value::AsDouble(prev),
                                                number_data_point::Value::AsDouble(curr),
                                            ) => {
                                                prop_assert!(
                                                    curr >= prev,
                                                    "Cumulative monotonic sum decreased for {key:?}: previous={prev}, current={curr}",
                                                );
                                            }
                                            (
                                                number_data_point::Value::AsInt(prev),
                                                number_data_point::Value::AsInt(curr),
                                            ) => {
                                                prop_assert!(
                                                    curr >= prev,
                                                    "Cumulative monotonic sum decreased for {key:?}: previous={prev}, current={curr}",
                                                );
                                            }
                                            _ => {}
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }

    // Invariant: forall cumulative monotonic sum series s, forall steps t1 < t2:
    //   value(s, t2) >= value(s, t1)
    //
    // Delta monotonic sums report independent per-interval increments and are
    // excluded from this accumulation check.
    proptest! {
        #[test]
        fn accumulating_sums_only_increase(
            seed: u64,
            total_contexts in 1..1_000_u32,
            attributes_per_resource in 0..20_u8,
            scopes_per_resource in 0..20_u8,
            attributes_per_scope in 0..20_u8,
            metrics_per_scope in 0..20_u8,
            attributes_per_metric in 0..10_u8,
            budget in SMALLEST_PROTOBUF..512_usize, // see note below about repetition
        ) {
            assert_accumulating_sums_only_increase(
                seed,
                Contexts {
                    total_contexts: ConfRange::Constant(total_contexts),
                    attributes_per_resource: ConfRange::Constant(attributes_per_resource),
                    scopes_per_resource: ConfRange::Constant(scopes_per_resource),
                    attributes_per_scope: ConfRange::Constant(attributes_per_scope),
                    metrics_per_scope: ConfRange::Constant(metrics_per_scope),
                    attributes_per_metric: ConfRange::Constant(attributes_per_metric),
                },
                budget,
            )?;
        }
    }

    // Invariant: forall cumulative monotonic sum series s, forall steps t1 < t2:
    //   value(s, t2) >= value(s, t1)
    //
    // Deterministic replay of the minimized proptest witness for
    // accumulating_sums_only_increase.
    #[test]
    fn accumulating_sums_only_increase_regression_witness() -> Result<(), TestCaseError> {
        assert_accumulating_sums_only_increase(
            1_516_838_935_101_815_214,
            Contexts {
                total_contexts: ConfRange::Constant(2),
                attributes_per_resource: ConfRange::Constant(0),
                scopes_per_resource: ConfRange::Constant(2),
                attributes_per_scope: ConfRange::Constant(0),
                metrics_per_scope: ConfRange::Constant(4),
                attributes_per_metric: ConfRange::Constant(0),
            },
            321,
        )
    }

    #[test]
    fn smallest_protobuf() {
        let data_point = NumberDataPoint {
            attributes: Vec::new(),
            start_time_unix_nano: 0,
            time_unix_nano: 1, // Minimal non-zero timestamp
            value: Some(number_data_point::Value::AsInt(1)), // Smallest value
            exemplars: Vec::new(),
            flags: 0,
        };

        let gauge = Gauge {
            data_points: vec![data_point],
        };

        let metric = Metric {
            name: "x".into(), // Minimal valid name
            description: String::new(),
            unit: String::new(),
            data: Some(Data::Gauge(gauge)),
            metadata: Vec::new(), // No metadata
        };

        let scope_metrics = ScopeMetrics {
            scope: None, // No scope info
            metrics: vec![metric],
            schema_url: String::new(),
        };

        let resource_metrics = ResourceMetrics {
            resource: None, // No resource info
            scope_metrics: vec![scope_metrics],
            schema_url: String::new(),
        };

        // The most minimal request we care to support, just one single data point
        let minimal_request = ExportMetricsServiceRequest {
            resource_metrics: vec![resource_metrics],
        };

        let encoded_size = minimal_request.encoded_len();

        assert!(
            encoded_size == SMALLEST_PROTOBUF,
            "Minimal useful request size ({encoded_size}) should be == SMALLEST_PROTOBUF ({SMALLEST_PROTOBUF})"
        );
    }

    #[test]
    fn histogram_count_limits_validation() {
        let minimum_limits = HistogramCountLimits {
            bucket: u64::from(u8::MAX),
            zero: u64::from(u8::MAX),
            total: u64::from(u16::MAX),
        };
        let valid_config = Config {
            histogram_count_limits: minimum_limits,
            ..Default::default()
        };
        assert!(valid_config.valid().is_ok());

        let bucket_below_minimum = Config {
            histogram_count_limits: HistogramCountLimits {
                bucket: u64::from(u8::MAX) - 1,
                ..minimum_limits
            },
            ..valid_config
        };
        assert!(bucket_below_minimum.valid().is_err());

        let zero_below_minimum = Config {
            histogram_count_limits: HistogramCountLimits {
                zero: u64::from(u8::MAX) - 1,
                ..minimum_limits
            },
            ..valid_config
        };
        assert!(zero_below_minimum.valid().is_err());

        let total_below_minimum = Config {
            histogram_count_limits: HistogramCountLimits {
                total: u64::from(u16::MAX) - 1,
                ..minimum_limits
            },
            ..valid_config
        };
        assert!(total_below_minimum.valid().is_err());

        let bucket_greater_than_total = Config {
            histogram_count_limits: HistogramCountLimits {
                bucket: u64::from(u16::MAX) + 1,
                ..minimum_limits
            },
            ..valid_config
        };
        assert!(bucket_greater_than_total.valid().is_err());

        let zero_greater_than_total = Config {
            histogram_count_limits: HistogramCountLimits {
                zero: u64::from(u16::MAX) + 1,
                ..minimum_limits
            },
            ..valid_config
        };
        assert!(zero_greater_than_total.valid().is_err());

        let total_below_maximum_count = Config {
            histogram_count_limits: HistogramCountLimits {
                bucket: 1_000,
                total: 65_535,
                ..minimum_limits
            },
            ..valid_config
        };
        assert!(total_below_maximum_count.valid().is_err());

        let total_above_i64_maximum = Config {
            histogram_count_limits: HistogramCountLimits {
                total: i64::MAX as u64 + 1,
                ..minimum_limits
            },
            ..valid_config
        };
        assert!(total_above_i64_maximum.valid().is_err());

        let mut rng = SmallRng::seed_from_u64(42);
        assert!(OpentelemetryMetrics::new(bucket_below_minimum, 1_000_000, &mut rng).is_err());
    }

    #[test]
    #[expect(clippy::too_many_lines)]
    fn config_validation() {
        // Valid configuration
        let valid_config = Config {
            contexts: Contexts {
                total_contexts: ConfRange::Constant(100),
                attributes_per_resource: ConfRange::Inclusive { min: 1, max: 20 },
                scopes_per_resource: ConfRange::Inclusive { min: 1, max: 20 },
                attributes_per_scope: ConfRange::Constant(0),
                metrics_per_scope: ConfRange::Inclusive { min: 1, max: 20 },
                attributes_per_metric: ConfRange::Inclusive { min: 0, max: 10 },
            },
            ..Default::default()
        };
        assert!(valid_config.valid().is_ok());

        // Invalid: Zero total_contexts
        let zero_contexts = Config {
            contexts: Contexts {
                total_contexts: ConfRange::Constant(0),
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(zero_contexts.valid().is_err());

        // Invalid: Zero minimum total_contexts in range
        let zero_min_contexts = Config {
            contexts: Contexts {
                total_contexts: ConfRange::Inclusive { min: 0, max: 100 },
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(zero_min_contexts.valid().is_err());

        // Invalid: Min greater than max in total_contexts
        let min_gt_max_contexts = Config {
            contexts: Contexts {
                total_contexts: ConfRange::Inclusive { min: 100, max: 50 },
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(min_gt_max_contexts.valid().is_err());

        // Invalid: Zero scopes_per_resource
        let zero_scopes = Config {
            contexts: Contexts {
                scopes_per_resource: ConfRange::Constant(0),
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(zero_scopes.valid().is_err());

        // Invalid: Zero minimum scopes_per_resource in range
        let zero_min_scopes = Config {
            contexts: Contexts {
                scopes_per_resource: ConfRange::Inclusive { min: 0, max: 10 },
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(zero_min_scopes.valid().is_err());

        // Invalid: Min greater than max in scopes_per_resource
        let min_gt_max_scopes = Config {
            contexts: Contexts {
                scopes_per_resource: ConfRange::Inclusive { min: 20, max: 10 },
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(min_gt_max_scopes.valid().is_err());

        // Invalid: Zero metrics_per_scope
        let zero_metrics = Config {
            contexts: Contexts {
                metrics_per_scope: ConfRange::Constant(0),
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(zero_metrics.valid().is_err());

        // Invalid: Zero minimum metrics_per_scope in range
        let zero_min_metrics = Config {
            contexts: Contexts {
                metrics_per_scope: ConfRange::Inclusive { min: 0, max: 10 },
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(zero_min_metrics.valid().is_err());

        // Invalid: Min greater than max in metrics_per_scope
        let min_gt_max_metrics = Config {
            contexts: Contexts {
                metrics_per_scope: ConfRange::Inclusive { min: 20, max: 10 },
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(min_gt_max_metrics.valid().is_err());

        // Invalid: Impossible to achieve minimum contexts (context requirement exceeds capacity)
        let impossible_min = Config {
            contexts: Contexts {
                total_contexts: ConfRange::Inclusive {
                    min: 1000,
                    max: 2000,
                },
                scopes_per_resource: ConfRange::Constant(1),
                metrics_per_scope: ConfRange::Constant(1),
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(impossible_min.valid().is_err());

        // Invalid: Impossible to achieve maximum contexts (max is too small)
        let impossible_max = Config {
            contexts: Contexts {
                total_contexts: ConfRange::Inclusive { min: 1, max: 1 },
                scopes_per_resource: ConfRange::Constant(2),
                metrics_per_scope: ConfRange::Constant(2),
                ..valid_config.contexts
            },
            ..valid_config
        };
        assert!(impossible_max.valid().is_err());

        // Invalid: Zero metric weights
        // A zero weight on an individual type is now VALID and means "never
        // generate this type". WeightedIndex simply never selects it.
        let zero_gauge_weight = Config {
            metric_weights: super::MetricWeights {
                gauge: 0,
                ..Default::default()
            },
            ..valid_config
        };
        assert!(zero_gauge_weight.valid().is_ok());

        let zero_exp_histogram_weight = Config {
            metric_weights: super::MetricWeights {
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                ..Default::default()
            },
            ..valid_config
        };
        assert!(zero_exp_histogram_weight.valid().is_ok());

        // Only one non-zero weight is enough: every payload is that one type.
        let only_gauge = Config {
            metric_weights: super::MetricWeights {
                gauge: 1,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 0,
            },
            ..valid_config
        };
        assert!(only_gauge.valid().is_ok());

        // All-zero is the one rejected case: nothing can be selected.
        let all_zero_weights = Config {
            metric_weights: super::MetricWeights {
                gauge: 0,
                sum_delta: 0,
                sum_cumulative: 0,
                histogram_delta: 0,
                histogram_cumulative: 0,
                exp_histogram_delta: 0,
                exp_histogram_cumulative: 0,
                summary: 0,
            },
            ..valid_config
        };
        assert!(all_zero_weights.valid().is_err());
    }
}
