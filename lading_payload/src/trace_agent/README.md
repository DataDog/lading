# Datadog Trace Agent

This README explains where trace ingestion code lives in the Datadog Agent, how
to understand the protocol definitions, and how data flows through the
system. All links and line numbers point at datadog-agent commit
[`8470ce76a1e42170c268fa721f357ab41addadde`][agent_commit]. There is no public
specification for the tracer intake formats beyond the inline comments in
[`version.go`][version_go] and the protobuf definitions; the decoders in the
Agent are the authoritative reference. For v1.0 generation, batching, limitations, and fixture
provenance, see the [v1.0 payload notes](v1/README.md) and
[example configuration](../../../examples/trace-agent-v1.yaml).

## The Trace Agent Code

The trace agent code lives in the `pkg/trace` directory of the datadog-agent
repository:

```
pkg/trace/
├── api/           # HTTP API endpoints and request handling
├── agent/         # Main trace agent logic
├── config/        # Configuration management
├── processor/     # Trace processing pipeline
├── proto/         # Protocol buffer definitions (MOVED to pkg/proto)
├── sampler/       # Sampling logic
└── testutil/      # Test utilities for generating fake traces
```

Key files to understand:

- [`pkg/trace/api/api.go`][api_go] - Main request handling logic
- [`pkg/trace/api/endpoints.go`][endpoints_go] - Endpoint routing setup
- [`pkg/trace/api/version.go`][version_go] - Protocol version definitions
- [`pkg/proto/datadog/trace/span.proto`][span_proto] - Span structure definition
- [`pkg/proto/datadog/trace/tracer_payload.proto`][tracer_payload_proto] -
  `TracerPayload` and `TraceChunk`, the v0.7 payload

## Tracer intake formats

Tracing libraries send traces to the agent in several formats. Each variant
below is a key of the `variant` map and sets the endpoint and `Content-Type`
that the `trace_agent` generator uses.

| Variant     | Endpoint        | Content-Type          | Payload                                      | Spec and decoder |
|-------------|-----------------|-----------------------|----------------------------------------------|------------------|
| `v0.1`      | `/v0.1/spans`   | `application/json`    | `[]Span`: the spans of every trace, flat     | [`decodeTracerPayload`][api_go_v01], [`traceChunksFromSpans`][api_go_chunks_from_spans], [`span.proto`][span_proto_span] |
| `v0.4`      | `/v0.4/traces`  | `application/msgpack` | `[][]Span`                                   | [`version.go`][version_go_v04], [`decodeRequest`][api_go_decode_request], [`trace_gen.go`][trace_gen_go], [`span_gen.go`][span_gen_go_span] |
| `v0.4_json` | `/v0.4/traces`  | `application/json`    | `[][]Span`, as v0.2 to v0.4 accept as JSON   | [`decodeRequest`][api_go_decode_request], [`span.proto`][span_proto_span] |
| `v0.5`      | `/v0.5/traces`  | `application/msgpack` | `[dictionary, [][]Span]`, spans as arrays    | [`version.go`][version_go_v05], [`decoder_v05.go`][decoder_v05_go] |
| `v0.7`      | `/v0.7/traces`  | `application/msgpack` | one `TracerPayload` with trace chunks        | [`version.go`][version_go_v07], [`tracer_payload.proto`][tracer_payload_proto], [`tracer_payload_gen.go`][tracer_payload_gen_go], [`span_gen.go`][span_gen_go_span] |
| `v1.0`      | `/v1.0/traces`  | `application/msgpack` | `idx`/ETP tracer payload, see [v1.0](v1/README.md) | [`version.go`][version_go_v10] |

Requests are dispatched by version in [`decodeTracerPayload`][api_go_decode_default].
Endpoints are registered in [`endpoints.go`][endpoints_go].

`v0.1`, `v0.4_json` and `v0.5` take the `v0.4` settings as they are, and
generate the same spans as `v0.4` does from the same seed. `v0.7` nests the
`v0.4` settings under `traces`. A trace is never split across payloads. A
budget too small for one complete trace produces no block.

`v0.4` settings include three optional cardinalities:
`tag_key_cardinality`, `tag_value_cardinality` and `metric_key_cardinality`.
When set, `meta` keys, `meta` values and `metrics` keys come from a fixed set
of that many strings, so they repeat across spans as they do for real tracers.
This matters most for `v0.5`, whose dictionary holds each distinct string once.
When unset, every key and value is a fresh draw, as before.

`v0.5` spans are 12-element arrays: service, name, resource, trace ID, span
ID, parent ID, start, duration, error, `meta` as a map of dictionary
references, `metrics` as a map of dictionary reference to float, and type.
v0.5 has no place for `meta_struct`, span links or span events.

`v0.7` adds what only v0.7 carries:

- `tracers`: distinct tracer identities (`container_id`, `language_name`,
  `language_version`, `tracer_version`, `runtime_id`, `env`, `hostname`,
  `app_version`, and `tags_per_payload` payload `tags`). Each payload comes
  from one tracer.
- Per chunk: `priority`, from the root span's `_sampling_priority_v1` as for
  `agent_payload`, a random `origin`, `tags_per_chunk` tags, and
  `dropped_trace` with probability `dropped_trace_rate`.
- Per span: `meta_struct_per_span` `meta_struct` entries whose values are
  MessagePack-encoded strings, `span_links_per_span` span links, and
  `span_events_per_span` span events with typed attributes (string, bool,
  int, double and array). `attributes_per_link_and_event` sets the number of
  attributes of each link and event.

See the [v0.7 example](../../../examples/trace-agent-v07.yaml).

### Payload preconditions

What the Agent requires of each format, and what the generators guarantee.

All formats (`v0.1` to `v0.7`):

- A trace is never split across payloads. A budget smaller than one complete
  trace emits no block.
- `start` is nanoseconds since the Unix epoch, at or after 2000-01-01, below
  which the Agent's [normalizer][normalizer_go] rewrites it. `duration` is in
  `[0, 10s]` and `start + duration` does not overflow `i64`.
- `metrics` values are finite `f64`.

`v0.1`: a JSON `[]Span`, decoded with `encoding/json` into `[]*pb.Span`. The
Agent groups the spans into trace chunks by `trace_id`
([`traceChunksFromSpans`][api_go_chunks_from_spans]).

`v0.4_json`: a JSON `[][]Span`, which `/v0.2/traces` to `/v0.4/traces` accept
with `Content-Type` `application/json`, `text/json` or empty
([`decodeRequest`][api_go_decode_request]). `meta_struct` stays empty: Go's
`encoding/json` reads `map[string][]byte` values as base64 strings, which the
serializer does not produce (see `AsBytes` in `v04.rs`).

`v0.5` ([`version.go`][version_go_v05], [`decoder_v05.go`][decoder_v05_go]):

- A 2-element MessagePack array `[[]string, [][]Span]`.
- Each span is an array of exactly 12 elements in fixed order, none of them
  `nil`. Empty strings are interned as `""` in the dictionary, and empty maps
  are written as `{}`.
- Every string reference is a `uint32` index into the dictionary.
- Array and map headers stay within the decoder's limits: 500,000 elements for
  traces, spans and maps (`maxV05CollectionSize`), 25,000,000 for the
  dictionary (`maxV05DictionarySize`).

`v0.7` ([`tracer_payload.proto`][tracer_payload_proto],
[`tracer_payload_gen.go`][tracer_payload_gen_go]):

- A MessagePack `TracerPayload` map, keyed by the `msg:"..."` names in the
  `@gotags` annotations of the protobuf definitions.
- `chunk.priority` is `PriorityNone` (-128) when the root span has no
  `_sampling_priority_v1` metric.
- `meta_struct` values are MessagePack `bin`, read with `msgp.ReadBytesBytes`
  in [`span_gen.go`][span_gen_go_span], and carry MessagePack-encoded data.
- `SpanLink.flags`, when non-zero, has bit 31 set ([`span.proto`][span_proto_link]).
- `AttributeAnyValue.type` is an integer enum in `0..=4`, and the values of an
  `AttributeArray` are scalars (`0..=3`) of one type
  ([`span.proto`][span_proto_attributes]).

## Agent-to-intake protobuf payloads

The `agent_payload` variant generates protobuf `AgentPayload` messages for
`/api/v0.2/traces`, the endpoint to which an Agent forwards traces. This is not
the tracer-facing `/v0.2/traces` MessagePack protocol. It uses
`Content-Type: application/x-protobuf`. Trace shape is configured under `traces`
with the same settings as `v0.4`, including `priority_weights`. Without
`priority_weights`, chunks carry the Agent's `PriorityNone` (-128), i.e. no
sampling decision.

An Agent runs once per host and forwards traces from every tracer on that host,
and receivers partition and aggregate by those identities. They are generated
from the seed rather than fixed, with configurable cardinality:

- `hosts`: distinct Agent identities (`hostName`, `env`, `agentVersion`). Each
  payload comes from one host.
- `tracers`: distinct tracer identities (`containerID`, language and its version,
  tracer version, `runtimeID`, `appVersion`), distributed round-robin across
  hosts. Must be at least `hosts`, so every host has a tracer.

Each generated trace becomes one complete `TraceChunk` in a `TracerPayload` of a
tracer belonging to the payload's host. Identity string lengths are fixed.

See the [intake example](../../../examples/trace-agent-intake.yaml). The block
size includes protobuf envelopes and length prefixes. A trace that cannot fit is
not split; a budget too small for one complete trace produces no block. Cached
block metadata counts spans, not trace chunks or requests. As with other fixed
block caches, cycling the cache replays trace IDs; size the cache for the intended
workload rather than assuming every request contains new IDs.

The wire fields follow `agent_payload.proto`, `tracer_payload.proto`, and
`span.proto` from the Datadog Agent revision linked below. Fields outside the
v0.4 trace model, such as span links and events, are not generated. This variant
neither simulates Agent-side normalization/sampling nor requires an Agent relay.

## V0.4 Specification

### Protocol Definition

The protocol is documented in [`pkg/trace/api/version.go`][version_go_v04]
(abridged):

```go
// v04
//
// Request: Trace chunks.
// 	Content-Type: application/msgpack
// 	Payload: An array of arrays of Span (pkg/proto/datadog/trace/span.proto)
//
// Response: Service sampling rates.
// 	Content-Type: application/json
v04 Version = "v0.4"
```

- Uses msgpack encoding. The `v0.4_json` variant generates the JSON encoding.
- Expects "array of arrays of Span" structure
- Returns JSON service sampling rates

#### Version-Specific Decoding

Version-specific decoding logic is in [`pkg/trace/api/api.go:687`][api_go_decode_default]
(abridged):

```go
func decodeTracerPayload(v Version, req *http.Request, ...) (*pb.TracerPayload, error) {
    switch v {
    case v01:
        var spans []*pb.Span  // v0.1 expects flat array of spans
        // ... decode and wrap spans

    case v05:
        var traces pb.Traces  // v0.5 uses string dictionary format
        if err = traces.UnmarshalMsgDictionary(buf.Bytes()); err != nil {
            return nil, err
        }

    case V07:
        var tracerPayload pb.TracerPayload  // v0.7 sends full TracerPayload
        _, err = tracerPayload.UnmarshalMsg(buf.Bytes())

    default:  // v0.2, v0.3, v0.4 use this path
        var traces pb.Traces  // Array of arrays of Span for v0.4
        if err = decodeRequest(req, &traces); err != nil {
            return nil, err
        }
        // Agent wraps raw traces in TracerPayload with metadata
        return &pb.TracerPayload{
            LanguageName:    lang,
            LanguageVersion: langVersion,
            Chunks:          traceChunksFromTraces(traces),
        }, nil
    }
}
```

#### Content-Type Handling

Content-Type detection and decoding is in [`pkg/trace/api/api.go:756`][api_go_decode_request]
(abridged):

```go
func decodeRequest(req *http.Request, dest *pb.Traces) error {
    switch mediaType := getMediaType(req); mediaType {
    case "application/msgpack":
        _, err := dest.UnmarshalMsg(buf.Bytes())  // MessagePack decode for v0.4
        return err
    case "application/json", "text/json", "":
        return json.NewDecoder(req.Body).Decode(&dest)  // JSON
    default:
        // Try JSON, then fall back to MessagePack
    }
}
```

Of note trace-agent team states that MessagePack is heavily preferred over
JSON. Tracers still send JSON, so `v0.1` and `v0.4_json` generate it.

- `application/msgpack` Content-Type
- Calls `dest.UnmarshalMsg()` for msgpack decoding

### Data Structure Definitions

#### pb.Traces

Core type definitions are in [`pkg/proto/pbgo/trace/trace.go`][trace_go]:

```go
// Line 17: A trace is an array of span pointers
type Trace []*Span

// Line 20: Traces is an array of traces
type Traces []Trace
```

- [`Trace` definition][trace_go_trace] - Single trace as array of span pointers
- [`Traces` definition][trace_go_traces] - Array of traces

So `pb.Traces` = `[][]Span` = Array of traces, each trace is array of spans.

#### Span

The span structure is defined in [`pkg/proto/datadog/trace/span.proto:101-147`][span_proto_span]:

```protobuf
message Span {
    string service = 1;      // Service name
    string name = 2;         // Operation name
    string resource = 3;     // Resource identifier
    uint64 traceID = 4;      // Trace identifier
    uint64 spanID = 5;       // Span identifier
    uint64 parentID = 6;     // Parent span ID (0 for root)
    int64 start = 7;         // Start time (nanoseconds since epoch)
    int64 duration = 8;      // Duration in nanoseconds
    int32 error = 9;         // Error flag (1 = error, 0 = success)
    map<string, string> meta = 10;     // String tags
    map<string, double> metrics = 11;  // Numeric metrics
    string type = 12;                  // Span type (web, db, cache, etc)
    map<string, bytes> meta_struct = 13;  // Structured data (AppSec, etc)
    // Fields 14-15 are newer additions (SpanLinks, SpanEvents)
}
```

## References

[agent_commit]: https://github.com/DataDog/datadog-agent/tree/8470ce76a1e42170c268fa721f357ab41addadde
[api_go]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/api.go
[api_go_decode_default]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/api.go#L687-L750
[api_go_v01]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/api.go#L699-L710
[api_go_decode_request]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/api.go#L756-L788
[api_go_chunks_from_spans]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/api.go#L1515
[endpoints_go]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/endpoints.go
[normalizer_go]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/traceutil/normalize/duration.go#L30-L40
[version_go]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/version.go
[version_go_v04]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/version.go#L22-L57
[version_go_v05]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/version.go#L59-L110
[version_go_v07]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/version.go#L121-L129
[version_go_v10]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/trace/api/version.go#L131-L144
[span_proto]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/datadog/trace/span.proto
[span_proto_link]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/datadog/trace/span.proto#L7-L20
[span_proto_attributes]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/datadog/trace/span.proto#L38-L99
[span_proto_span]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/datadog/trace/span.proto#L101-L147
[span_gen_go_span]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/pbgo/trace/span_gen.go#L596
[tracer_payload_proto]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/datadog/trace/tracer_payload.proto
[tracer_payload_gen_go]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/pbgo/trace/tracer_payload_gen.go#L184
[decoder_v05_go]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/pbgo/trace/decoder_v05.go
[trace_go]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/pbgo/trace/trace.go
[trace_go_trace]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/pbgo/trace/trace.go#L17
[trace_go_traces]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/pbgo/trace/trace.go#L20
[trace_gen_go]: https://github.com/DataDog/datadog-agent/blob/8470ce76a1e42170c268fa721f357ab41addadde/pkg/proto/pbgo/trace/trace_gen.go
