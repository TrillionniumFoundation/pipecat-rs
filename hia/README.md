# HIA implementation

This tree contains HIA Core v8 source and independent execution tests for the
migration from the Rust application. The current target is Linux x86-64.
Algorithms in `.hia` files run as emitted machine code. Shared-library builds
use the hosted Python driver and direct HIA emitter; `ld` links those objects.
The separately qualified [four static audio filters](docs/audio_filters.md) are
emitted by the native HIA selfhost compiler and require only Linux at runtime.
Their complete compiler cold replay and executable checks are retained.
The queued asynchronous I/O worker still uses its explicitly recorded Linux
syscall assembly carrier; that worker is not yet whole-program HIA.

## Reproduce

```sh
git clone https://github.com/TrillionniumFoundation/Hepta.git /tmp/pipecat-hepta
git -C /tmp/pipecat-hepta checkout dafd797f12c3175241d5977166a243db51b2cea7
export PIPECAT_HEPTA_ROOT=/tmp/pipecat-hepta
python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" --module audio/audio --output /tmp/pipecat-hia-audio
python3 -B -m unittest discover -s hia/tests -p 'test_*_native.py' -v
```

The output directory must be new. The compiler lock verifies the exact compiler
source bytes before import. Build receipts record source hashes, compiler
identity, actual exports, artifact hashes and backend claims. Each module's
`.abi.json` explicitly opts borrowed-buffer functions into the checked ABI.
Tests compile sources and execute the emitted libraries.

## Native boundaries

- [`audio/`](audio/README.md): G.711, integer PCM operations, exact float32 gain,
  PCM WAV handling, bounded streaming reblocking and
  [streaming windowed-sinc resampling](audio/SINC.md), plus exact-operation-order
  [binary64 exponential smoothing](docs/smoothing.md) and bounded native
  [DTMF keypad/tone synthesis](docs/dtmf.md), plus mean-removed RMS
  [default onset detection and its prepared kernel](docs/onset.md), and
  [original DTMF resource loading](docs/dtmf_assets.md) with native pack integrity,
  WAV parsing and resampling. Its optional private phase bank preserves complete
  native state/output controls and falls back to the direct loop if allocation
  is unavailable; the bank is erased before release. Complete-buffer
  [phase-cached sinc](docs/sinc_cached.md) and
  [cached resource loading](docs/dtmf_assets_cached.md) retain direct-HIA bytes
  while reducing repeated filter-weight calculation.
  [Cached streaming process and flush](docs/sinc_cached_stream.md) preserve the
  existing decoder, state, backpressure and reset contracts; measured service
  times leave explicit real-time performance gaps.
  [Prepared streaming banks](docs/sinc_prepared_stream.md) move native coefficient
  generation into an explicit immutable-owner initialization step. The measured
  eight mono/stereo chunk profiles meet their service-time windows on ai395.
  Exact addition, compact PCM16 multiplication and accumulator loop refinement
  preserve complete state and output. The latest paired run retained all 480
  process calls below duration; other hosts and scheduler loads require separate
  qualification.
- `protocol/`: Base64, UTF-8, protobuf wire traversal, JSON tokenization and
  [default-serde numeric admission](docs/json_value.md), plus all five borrowed
  Frame [encoders](docs/frame_encode.md) and [decoders](docs/frame_decode.md),
  [JSON strings](docs/json_string.md), [JSON field/integer access](docs/json_access.md),
  [RTVI audio encoding](docs/rtvi_audio.md),
  single/batched [RTVI audio decoding](docs/rtvi_receive.md), and
  [RTVI version negotiation](docs/rtvi_version.md) and typed
  [RTVI envelope parsing](docs/rtvi_envelope.md), all twelve
  [RTVI client command schemas](docs/rtvi_client.md), plus
  [telephony session state and sequencing](docs/telephony_session.md) and
  provider-specific [clear/mark](docs/telephony_control.md) and
  [audio encoding](docs/telephony_audio.md), plus all five providers'
  [borrowed incoming event schemas](docs/telephony_parse.md) and the
  [atomic receive owner](docs/telephony_receive.md), plus
  exact [AudioHook position fields](docs/audiohook_position.md), typed
  [AudioHook controls](docs/audiohook_control.md), and exact default-serde
  [JSON Number representation and accessors](docs/json_number.md), with
  [byte-exact native number serialization](docs/json_number_format.md) and a
  [validated typed Value forest](docs/value_forest.md) shared by higher-level
  admission and [complete typed Value serialization](docs/value_json.md), with
  iterative nesting and atomic output capacity checks. Native
  [JSON-to-Value construction](docs/json_forest.md) now applies decoded-key
  sorting and duplicate replacement, while [complete JSON normalization](docs/json_normalize.md)
  composes parsing and serialization with atomic output and private-owner cleanup.
- `services/`: [incremental SSE decoding](docs/sse.md), with explicit consumed-input
  cursors, event backpressure and bounded UTF-8/event storage; the
  [native batch owner](docs/sse_batch.md) stages and commits an entire chunk
  inside HIA, discarding same-chunk events after a later protocol error.
  [Typed Context validation](docs/context.md) admits all twelve content parts,
  five roles, reasoning history, tool identities and schemas with the original
  error ordering, using immutable descriptors and shared Value forests.
  [Value-to-Context extraction](docs/context_value.md) now produces those
  descriptors natively, preserving original serde defaults, sequence and enum
  representations, optional fields and exact tool argument/schema Values.
  [Raw JSON Context validation](docs/context_json.md) composes the native parser,
  Value conversion and semantic checks in one entrypoint. Its 5,998 retained
  inputs agree with the two real Rust libraries executed in sequence; duplicate
  fields follow Value's decoded-key replacement before Context conversion.
  [CompletionRequest schema extraction](docs/completion_request_value.md) validates
  all nested settings and turn configuration, then publishes the existing
  Bedrock settings input and the Context subtree with exact extraction sizes.
  Provider policy remains a subsequent step, preserving schema successes that
  the selected provider may later reject.
  [CompletionRequest JSON admission](docs/completion_request_json.md) publishes
  caller-owned Value storage and typed fields in one atomic native operation;
  6,039 original inputs cover parsing, schema, duplicate-key and lifetime behavior.
- [AWS EventStream](docs/aws_eventstream.md): CRC32, all ten typed headers,
  sorted borrowed descriptors, string-header encoding and AudioEvent construction.
  [AWS auth primitives](docs/aws_auth.md) add credential/name/timestamp validation,
  component encoding and bounded sorted query formatting; native
  [POST SigV4 construction](docs/aws_sigv4.md) produces canonical requests,
  derived signatures and sorted header values from explicit borrowed fields.
  Native [WebSocket presign construction](docs/aws_presign.md) handles sorted
  query merging, original overwrite behavior, signing and final URL construction.
  [Regional endpoint planning and post-parse admission](docs/aws_endpoint.md)
  cover Polly, Transcribe and Bedrock, with explicit URL-provenance prerequisites.
  [Bedrock prepared-body request construction](docs/bedrock_request.md) joins
  endpoint/configuration admission, two-level model encoding, signing and Accept
  headers in one native entrypoint; URL parsing and body preparation remain upstream.
  [Native Bedrock settings resolution](docs/bedrock_settings.md) now preserves
  tri-state overrides, exact sampling bits, sorted extra-map overlay and all
  original settings errors, publishing a complete borrowed result without allocation.
  [S3 media URI admission](docs/bedrock_s3_uri.md) now preserves the original
  url 2.5.8 acceptance predicate and unchanged URI bytes, with 8,865 original
  observations including exact 1 MiB host, port and path boundaries.
  [Bedrock body preparation](docs/bedrock_body.md) constructs canonical typed
  bodies after Context validation and settings resolution. The actual native
  stages match all 2,762 original prepare observations, including exact JSON
  serialization and ordered errors, with atomic private-owner publication.
  [Bedrock request admission](docs/bedrock_admission.md) now owns schema, Context
  policy and settings resolution together, and distinguishes their error stages
  before publishing the typed inputs consumed by body construction.
  [Single-call Bedrock preparation](docs/bedrock_prepare.md) now owns the entire
  Value-domain Request-to-JSON/model transaction, including schema, Context,
  settings and provider semantics. Its exact original comparisons, all nested
  allocation failures and atomic output controls are executed. The explicit
  hosted composition profile uses the original bounded parser and public
  whole-Core patch gates, then emits direct native code.
  [Raw JSON Bedrock preparation](docs/bedrock_prepare_json.md) now owns parsing
  and materialization before that same transaction. Its 3,018 raw original
  comparisons, 1,751 parser cases, 4,243 schema variants and 7,984 allocation
  failures pass in fresh and retained modes. All 217 inherited Core definitions
  are preserved, and source binding includes the complete original recipe.
- [`core/`](core/README.md): all 179 frame classifications, synchronous queue,
  interruption epochs, health state and ordered turn-stop policy components,
  plus [composition membership](docs/pipeline_lifecycle.md) and the
  [staged graceful-commit owner](docs/lifecycle_commit.md), now composed with
  [actual native output queues](docs/composition_queue.md) and
  [owned payload/queue composition](docs/owned_composition.md).
- [`turns/`](turns/README.md): default turn-controller deadlines and lifecycle,
  with a separate ordered [start-strategy profile](turns/START.md) and
  [WakePhrase gate](turns/WAKE.md) with exact pinned Unicode and regex-size admission,
  plus the [complete five-kind ordered start profile](turns/FULL_START.md) and
  its [controller/default-stop composition](turns/CONTROLLER_START.md), plus
  the [complete custom start/stop controller](turns/CONTROLLER_CUSTOM.md).
- `runtime/`: an executed [read/write/readiness effect owner](docs/effect_runtime.md)
  with actual short-write, backpressure, cancellation, clock and retirement cases,
  plus a [native immutable payload arena](docs/payload_arena.md) with references
  and separately retained I/O leases, now joined by a [queued byte worker](docs/queued_worker.md)
  with actual native queue publication, payload leases, short writes and terminal cleanup.
- `numeric/`: integer-only [binary64 operations](docs/float64_ops.md), including
  nearest-even arithmetic, saturating integer conversion and comparison, plus
  [finite decimal parsing](docs/decimal64.md) with exact rounding, and native
  [binary64 square root](docs/float64_sqrt.md) using integer restoring arithmetic.
  An exact [binary64-by-PCM16 specialization](docs/float64_pcm16.md) preserves
  the generic multiplication contract, with independent scalar execution controls
  and measured scalar performance; whole-audio integration is qualified separately.
  The [exact addition fast path](docs/float64_accum.md) preserves full-domain
  binary64 results, including the old native helper for special/subnormal cases;
  its scalar measurements do not establish an audio scheduling guarantee.
  The [compact exact PCM16 multiplier](docs/float64_pcm16_fast.md) further reduces
  normal-path parameter-copy overhead while retaining full-domain results;
  its native-phase operand measurements are qualified separately from streaming.
- `crypto/`: [SHA-256 and HMAC-SHA256](docs/sha256.md), including native key
  reduction, padding and caller-visible scratch erasure.
- [`text/`](text/README.md): fragment and complete markup handling, original
  text-run grouping and Unicode scalar cursor operations, plus
  [literal tags, proper-prefix matching and concatenation](docs/literal.md)
  with original Unicode and ordering behavior. Native
  [alphanumeric folding and cursors](docs/alnum.md) cover the seven original
  utilities with complete Unicode scalar classification/folding controls.
  [Owned text-segment alignment](docs/segment_map.md) adds original diff/matching,
  transformed attribution, provider-word cursors and complete snapshots within
  explicit limits. [Word completion tracking](docs/word_completion.md) adds the
  complete bounded generation, reporting, source-span and reset lifecycle, with
  independent original Rust builds agreeing on all 808 traces and 9,014 snapshots.
  The [compact tracker bank](docs/word_completion_bank.md) preserves multiple
  exact tracker/map states across event calls, including the original 256-slot
  capacity, a separate 1 MiB byte profile, atomic replacement and full retirement
  erasure. It retains original serials and generates no frame identities.
  [Word timestamp punctuation merging](docs/word_timestamps.md) now preserves
  complete original grouping, Rust trimming and raw timestamp bits, with
  4,625 exact native comparisons and three explicit profile exclusions from
  independently built original Rust observations. It performs no allocation.
  [TTS frame conversion and shared identities](docs/tts_alignment_frames.md)
  preserve complete original mapper behavior, including discarded-frame ID/name
  consumption, anchor retirement and wrapping counters. Nine tests match 764
  direct original traces and the separate aggregate event corpus. Runtime callers
  serialize one shared identity owner; independent owners are not globally unique.
  The [complete-aggregate TTS owner](docs/tts_alignment_aggregate.md) now joins
  native queue/word tracking, timestamps, early provider reports, cancellation
  and frame publication atomically. All 575 original traces pass in fresh and
  retained modes, including 234 injected allocation failures. The entry accepts
  `complete=true`; SentenceX and token streaming remain separate work.
  [Markdown block-state filtering](docs/markdown_blocks.md) now implements both
  public code/table methods and interruption hooks without allocation. Seven
  tests match 2,484 original traces; full CommonMark filtering remains separate.
  Actual audio playout remains a separate observation.

These native boundaries do not yet establish HTTP/WebSocket sessions or an
asynchronous application runtime. Each module documents its exact ownership,
capacity and integration requirements.

A buffer entry accepts `(pointer, uint64_length)` for each borrowed buffer and
returns a uint64 whose high 32 bits are the HIA ABI status and low 32 bits are the
module result. Check ABI status before interpreting that result. The caller must
supply live allocations of the declared size; numeric guards do not prove pointer
validity. Mutable ranges must be disjoint. Each range is at most 1 MiB. No Python
or Rust calls occur inside these native modules.

The native [Bedrock ConverseStream decoder](docs/bedrock_stream.md) maintains the
complete original event/finish state machine for complete EventStream records,
including tools, reasoning, checkpoints, usage and error/poison ordering. Its
554 original-crate traces and allocation-failure controls are retained. HTTP
acquisition and provider execution remain separate integration boundaries.
The [received-chunk record driver](docs/bedrock_records.md) now handles native
prelude accumulation, whole-chunk byte accounting, ordered event publication,
EOF and atomic capacity retries; real transport and asynchronous channel ownership
remain open.
The [non-streaming collected-body selector](docs/bedrock_converse.md) also
preserves whole-Value admission, first-text selection and output-byte limits;
the [native response owner](docs/bedrock_response.md) adds decoded-header
admission, incremental body collection, EOF/failure cleanup and text extraction.
Eight tests compare the complete original client on 1,110 inputs, with explicit
large-body and raw-HTTP exclusions. Actual HTTP/TLS, clocks and asynchronous
cancellation remain upstream.

## Whole-application acceptance

Migration baseline: `11c9927e0595ec9474fb9157ac56166313b8ac8e`, containing 52 Rust
crates plus a separate browser-client workspace. Passing selected tests
establishes only those boundaries. Async scheduling, full frame payloads,
network/service integrations, inference, device playback, browser flows and
deployment remain work until implemented and executed in HIA. Existing Rust
code supplies differential references and application use during the migration.

## Reusable modules and reproducible qualification

ABI manifests may declare `dependencies`, a list of other HIA module names.
Their HIA function bodies are composed before verification; this does not permit
new host imports. Dependency cycles, ambiguous source names and source paths
outside the source root are rejected. The build and loader bind every dependency
source/ABI hash, so changing a helper invalidates the consuming artifact.

For a complete build and execution record, use a new output directory:

```sh
python3 -B hia/tools/verify.py --output /tmp/pipecat-hia-validation
```

This first checks the migration registry against actual Cargo packages, native
sources, ABI dependencies and completion flags. Missing or unregistered modules,
conflicting crate status and premature retirement claims stop the run before
building. This registry check establishes consistency, not semantic acceptance.

It then builds all committed HIA modules, executes the contract suite, checks that
the tested source has not changed, and writes source hashes, build receipts,
artifacts, test logs and `validation.json`. The GitHub `HIA native contracts`
workflow runs the same entry on pushes and pull requests. CI run success must be
observed separately; adding a workflow file is not evidence it has run.
The independent static-audio job checks out the same pinned compiler and runs
the complete cold self-compilation replay and executable filter qualification
in parallel with the native contract job. Both jobs must pass for CI success;
their evidence remains separate and neither substitutes for the other.
The verifier records stage wall-clock budgets: 600 seconds each for registry
checking and building, and 1,200 seconds for the complete execution suite.
Four isolated Python workers execute the discovered native test modules under
that one execution deadline; `--test-jobs` selects 1 through 16 workers. Every
expected module must return a successful, nonempty report with zero skips or
expected failures. Completed-module counts and logs remain available if a
later worker fails or the stage times out. This does not reduce the cases or
raise the existing budget. CI permits a running qualification to finish while
subsequent pushes wait; every result belongs to its recorded source identity.
A private Linux child-subreaper supervises each stage, including descendants
that create new sessions. Deadline, cancellation and early-leader-exit paths
reap owned children; unexpected background children prevent a successful gate.
A complete run must still demonstrate that the suite fits its deadline.
The frozen [94-module, 938-test integration run](docs/native_validation_9aa08c9.md)
passed in 607.134 seconds with unchanged sources and complete process cleanup.
The subsequent [96-module, 957-test GitHub qualification](docs/native_validation_8e40b537.md)
passed in 499.385 seconds at the original deadlines, with all 87 test modules
complete and zero remaining child processes. Its retained archive also includes
the separate four-executable static audio qualification and the earlier DTMF
timeout evidence. Later source additions require their own integration result.
The next [97-module, 966-test GitHub qualification](docs/native_validation_21a0ce7.md)
includes word timestamp merging and passed in 298.445 seconds with the same
deadlines, zero skips and complete cleanup. Its 724 source files and all native
artifact identities were independently checked against the exact tested tree.
The [98-module classifier timeout review](docs/prepare_classifier_timeout.md)
retains that failed GitHub execution, unchanged production artifact identities,
and the completed crash-child harness correction under the original 120-second
deadline. Its focused GitHub run passed in 4.335 seconds; all 768 source bindings,
365,876 semantic comparisons and 192 expected trap observations were checked.
The [100-module, 1,006-test local qualification](docs/native_validation_e539cd6.md)
adds both complete Bedrock Prepare profiles and the compact word-completion
state bank. All 93 test modules passed in 470.057 seconds at the same deadlines.
Its 760 recorded sources match the published tree, all preceding 97 native
artifacts are byte-identical, and the three new shared libraries match their
separately qualified artifacts. This local result does not assert GitHub Actions
completion for a different commit.

The [105-module, 1,047-test local qualification](docs/native_validation_5cba964.md)
adds shared TTS identities, frame mapping, complete-aggregate TTS lifecycle,
Bedrock response ownership and Markdown block state. All 98 test modules passed
in 722.815 seconds at the original deadlines, with zero skips and complete
process cleanup. All 824 source files and 105 native artifact sets were checked
against the tested tree; the preceding 100 artifacts remain byte-identical.

The [multi-context aggregated frame sequencer](docs/aggregated_sequencer.md)
subsequently adds the complete public context lifecycle as a separately
qualified component. Nine tests passed with both freshly executed Rust and
retained observations; eight additional build controls passed against its final
artifact. Its explicit Core recipe preserves all 105 preceding module inputs.
A later full integration result is required to include this addition in the
complete-suite count.

[`migration.json`](migration.json) inventories all 52 baseline crates and records
remaining whole-application gates. It deliberately separates completed native
components from complete crate replacement. The current [effect integration
review](docs/runtime_integration.md) identifies concrete HeptaRuntime sources and
the remaining work to connect these owners to a native service.

The [toolchain capability review](docs/toolchain_gaps.md) records an exact
upstream snapshot and executed admission controls for the remaining native
floating-point, general OS-effect and selfhost-interface boundaries.
