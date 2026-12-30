# Fitzroy

Fitzroy is a stream processing library in Pony. It reads framed TCP records and sends zero or more results per record to one or more TCP receivers.

## Status

Fitzroy is in development. Run a plain or replayable pipeline in one process or split it across two processes on the same host. A replayable pipeline saves durable checkpoints and uses one input and one output connection. A plain run can use [multiple TCP sinks](#multiple-tcp-sinks). A plain run can also [merge two keyed inputs](#merge-two-keyed-inputs).

With one or two replay workers, use [committed output](#committed-output) to save results in a Fitzroy [receiver](examples/receiver/) ledger. Plain pipelines use raw TCP sinks. A raw TCP sink cannot confirm durable receipt.

## Installation

Fitzroy has no release yet. To use the development branch in a Corral project, follow these steps.

* Install [Corral](https://github.com/ponylang/corral).
* Run `corral add github.com/SeanTAllen/fitzroy.git --version main`.
* Run `corral fetch` to fetch the dependency.
* Add `use f = "fitzroy"` to your program.
* Run `corral run -- ponyc -Dopenssl_3.0.x` to compile your application.

## Dependencies

Use the nightly builds of [ponyc](https://github.com/ponylang/ponyc) and [Corral](https://github.com/ponylang/corral) with the OpenSSL 3 development libraries. CI uses the same nightly toolchain. Pony's `net` package requires an SSL backend even for these plaintext connections.

Corral fetches [MessagePack at f3283f1](https://github.com/ponylang/msgpack/tree/f3283f18c1a517430d533283c9f15db22c623a62) for the internal worker protocol, checkpoint descriptions and the replay wire protocol.

## Usage

Start the raw TCP receiver first. This program connects to port 9001 and listens on an available loopback port. Each input record starts with an unsigned four-byte big-endian body length. The receiver gets just the body.

```pony
use buffered = "buffered"
use f = "fitzroy"

type Blob is Array[U8] val

actor Main
  new create(env: Env) =>
    let input = f.TCPSourceConfig[Blob].u32_be(_Decode, "127.0.0.1", 0)
    let output = f.TCPSinkConfig[Blob](_Encode, "127.0.0.1", 9001)
    let app = f.Fitzroy.source[Blob]("Input", input).to_sink(output)
    f.Fitzroy.build_application(env, "Passthrough", app)

primitive _Decode
  fun decode(data: Blob): Blob => data

primitive _Encode
  fun apply(data: Blob, writer: buffered.Writer): Array[ByteSeq] val =>
    [data]
```

The [passthrough example](examples/passthrough/README.md) takes the receiver port on the command line. The [short frames example](examples/short_frames/README.md) shows how to read a different header. The [Alphabet example](examples/alphabet/README.md) keeps a separate total for each letter. The [Word Count example](examples/word_count/README.md) updates each total as it extracts a word and supports plain and recoverable runs with one or two workers. The [Market Spread example](examples/market_spread/) merges orders and quotes by symbol. The [replay sender example](examples/replay_sender/README.md) feeds lines or length-prefixed frames to a recoverable worker over the replay wire protocol.

## API Documentation

Start with [Fitzroy](fitzroy/fitzroy.pony). A [Pipeline](fitzroy/pipeline.pony) is immutable. Its `to_sink` method requires a sink for the pipeline's output type and returns a complete [Application](fitzroy/application.pony). Only a complete application can run. Each launch creates fresh connections.

### Stateless computations

Use `Pipeline.to` to produce zero or more values for one input. In [Word Count](examples/word_count/word_count.pony), `Split` returns a fresh iterator for each frame.

```pony
let words = lines.to(Split where max_outputs = 524_288)
let totals = words.key_by(_ByWord).to(AddCount where max_keys = 1_000_000)
```

`Split` declares `is f.StatelessComputation[String, String]`. With a [StatelessComputation](fitzroy/stateless_computation.pony) that implements the same methods without that declaration, specify the output type with `.to[String](...)`.

An empty iterator skips the input. Each successful call to `next()` produces one value, even for `None` or an array. Fitzroy finishes all downstream work for that value before requesting another. An error from the computation or iterator stops the run. A raw TCP receiver can already have earlier results from that frame.

Set a positive `max_outputs` for each stateless stage. This limit counts all values that the stage emits for one source frame. For example, if one frame splits into two lines, the word stage shares one allowance across both lines. A word counts even if a later stage skips it. If `has_next()` reports another value at the limit, the run stops before Fitzroy calls `next()`.

The worker holds one active iterator per stateless stage at most. An iterator that builds a full array still uses memory for all of its elements. Keep each callback short. The worker cannot interrupt a callback or enforce an overall processing deadline for a frame.

### Keyed state

Add a stage between the source and sink to update a separate value for each key. In [Alphabet](examples/alphabet/alphabet.pony), the input type is `Votes`. The output type is `LetterTotal`.

```pony
let totals = votes.key_by(ByLetter).to(AddVotes where max_keys = 26)
let app = totals.to_sink(output)
```

`key_by` takes a [KeyExtractor](fitzroy/key_extractor.pony) and returns a [KeyedPipeline](fitzroy/keyed_pipeline.pony). Use `to_window` for [keyed windows](#keyed-windows). For a running total, call `to` with a [StateComputation](fitzroy/state_computation.pony). Each successful call to the computation returns one value. An array or `None` also counts as one value.

Use `local_key_by` with a plain TCP source to keep a keyed computation on the worker that receives its input. It returns the same `KeyedPipeline` as `key_by`. With one source and two workers, Fitzroy keeps the stages through the local computation and subsequent filters on the source worker. The next `key_by` sends the selected key and value to the sink worker. If you attach one sink directly, only the encoded output crosses the connection. With multiple sinks, the final typed result crosses the connection. After a global `key_by` or `collect`, all subsequent stages stay on the sink worker.

Use `collect()` to group all inputs under one key. Use `local_collect()` to group inputs under one key per worker. Both return a `KeyedPipeline`. Pass 1 for `max_keys`. Each stage owns its state. For windows, `Aggregation.output` receives the same key for every window. Treat that key as an internal identifier.

The `all` mode in [worker-local Alerts](examples/alerts_local_aggregations/) groups payments across users. The local stage forms pairs. The global stage counts the payments in complete pairs. Each output identifies the user who completed the pair.

```pony
let pairs = payments.local_collect().to(_Pair, 1).to(_Complete, 1)
let totals = pairs.collect().to(_Count, 1)
```

When the pipeline splits at `collect()`, the receiver derives the constant key locally. Peers and checkpoints distinguish these selectors from ordinary key extractors even if an extractor returns the same key.

With one source and two workers, a stage on the source worker can expand one frame into several values. Each retained value needs a separate transfer. The source worker waits for each transfer to finish before it sends the next value.

In its default mode, the example sends one update for every two transactions from the same user. In both modes, only one worker receives source frames because the example has one input connection. Replayable pipelines reject `local_key_by` and `local_collect` at startup.

`AddVotes` declares `is f.StateComputation[Votes, LetterTotal, LetterState]`. This lets Pony infer the output and state types. If you implement the methods without that declaration, use `.to[LetterTotal, LetterState](AddVotes where max_keys = 26)`.

Fitzroy compares the bytes of the key strings. Each state computation calls `initial_state()` once for each new key it accepts. It processes inputs in stream order. A plain run starts with empty tables, even when you reuse an application. A recoverable run restores saved tables when a checkpoint exists. Fitzroy retries a blocked write with the same encoded buffers.

Set a positive `max_keys` for each stage. At capacity, the stage can still update existing keys. A new key stops the run before the stage creates state for it. The limit counts entries and does not limit the size of in-memory state. For `KeyedPipeline.to` in local single-input runs without checkpoints, Fitzroy does not limit key size or clone newly stored keys, so a string slice can keep its entire backing buffer alive.

A computation error also stops the run. Fitzroy reports the stage number and name. Stage numbers start at 1 after the source. Fitzroy does not roll back earlier updates.

Pass an optional [StateCodec](fitzroy/state_codec.pony) as `state_codec` on `KeyedPipeline.to` to encode and restore a stage's mutable state for checkpoints. In [Word Count](examples/word_count/word_count.pony), `WordCounts` encodes a read-only `WordState box` as eight big-endian bytes and decodes eight bytes into a fresh mutable counter.

```pony
let totals = words.key_by(_ByWord).to(
  AddCount where max_keys = 1_000_000, state_codec = WordCounts)
```

Fitzroy calls `state_codec` in recoverable runs with raw or committed output. It does not call `state_codec` in local or two-worker runs without checkpoints. Give each state codec a stable, nonempty schema name and change the name when the format changes. When checkpointing is enabled, Fitzroy enforces a 1 MiB key limit and clones each newly stored key during live processing. It checks encoded state limits when writing a checkpoint. Each encoded state value must fit in 1 MiB across at most 64 buffers. Empty buffers count toward the 64-buffer limit. An empty encoding still represents one state value.

If you declare a structural interface for `KeyedPipeline.to` or `KeyedPipeline.to_window`, include the third parameter `state_codec: (f.StateCodec[S] | None) = None`. To keep a `to_window` callback that takes only the key limit, use `keyed~to_window[String, Total](windows where state_codec = None)`.

### Multiple TCP sinks

Use `Fitzroy.to_sinks` with a plain pipeline. The [Two sinks example](examples/two_sinks/) sends each vote total as a line of text to one receiver and as a binary record to another.

```pony
let app = f.Fitzroy.to_sinks[a.LetterTotal](totals, lines, [records])
```

For a merged pipeline, call `merged.to_sinks(first, [second])`. Supply a first sink and an array of additional sinks for the same output type. An empty array gives the same behavior as `to_sink(first)`. Each entry opens a connection, even if two entries have the same address and port. A receiver at a repeated address must accept multiple connections. They can connect in any order.

Fitzroy runs the computation once per input value. It encodes each result in sink order with a fresh writer for each encoder. The [buffer and size limits](#tcp-connections) apply separately to each sink. If an encoder exceeds a limit, no sink gets that result. An empty encoding skips only that sink. Fitzroy starts all nonempty writes and waits for them to complete before it processes the next result. A slow receiver can delay all the others. Each receiver gets its own results in order.

A failure stops the run. With multiple sinks, errors specific to a sink identify the sink by its position starting at 1. The shared setup timeout has no sink number. TCP writes to separate receivers are not atomic. Some receivers can get a result before another connection fails. The worker closes all output connections before it reports success. Each input frame contributes one to the record count.

With two workers, configure the same ordered list of destinations on both workers. The sink worker runs all encoders. When a local computation sends its final typed result to that worker, the result must fit the transfer limit even if the sink encoders would produce smaller records.

### Merge two keyed inputs

[Market Spread](examples/market_spread/) checks orders against quotes for the same symbol. Both inputs select a symbol before they reach the same state computation.

```pony
let left = f.Fitzroy.source[Order]("Orders", orders).key_by(Orders)
let right = f.Fitzroy.source[Quote]("Nbbo", quotes).key_by(Quotes)
let app = left.merge[Quote](right)
  .to[(Rejection | None), SymbolData](CheckMarketData, 4_096)
  .to[Rejection](OnlyRejections, 1)
  .to_sink(output)
f.Fitzroy.build_merged_application(env, "Market Spread", app)
```

To share a single state across both inputs, select `collect()` on both sides before `merge`. On one worker you can also select `local_collect()` on both sides. Fitzroy rejects a mix of these selectors or a collect selector paired with a user key extractor.

Call `merge[B]` with another keyed pipeline. Each branch can have its own computations and key extractor, even if both carry the same type. The shared computation accepts the union of the input types. Use distinct types to distinguish values from the two sources. Equal keys share one state and both inputs count toward the same `max_keys` limit. The worker copies each new key and limits keys to 1 MiB throughout a merged run.

After the shared computation you can add stateless stages and one or more TCP sinks. In diagnostics, stage numbers start at 1 on each branch and start again at 1 for the shared computation. [Status queries](#query-cluster-status) number stages across the whole pipeline. Diagnostics mark shared stages with `shared /`. Each source frame has its own allowance at each stateless stage. Use two plain TCP inputs. A window on either branch prevents startup.

Use distinct listening addresses or ports, or let the OS assign ports. On one worker, Fitzroy prints `listening left HOST PORT` and `listening right HOST PORT` after both listeners bind. Each sink opens one connection. Each sender uses one connection. Each sender can start as soon as its connection is ready. On one worker, all sinks and both senders share a 30-second setup deadline. A ready sender can produce results before the other connects. A setup failure can therefore follow output.

Fitzroy preserves frame order within each input. There is no ordering guarantee across sockets. When both inputs have work ready at the merge, the worker chooses the input it did not process last. It finishes the shared computation and all writes for a frame before switching inputs. A clean end on one input leaves the other active. The worker drains all sinks after both inputs end and reports the combined frame count. A failure on either input stops the run.

#### Merge on two workers

Pass a [WorkerConfig](fitzroy/worker_config.pony) as the fourth argument to `build_merged_application`. Register each custom stream type once with `MergedApplication.with_codec`, including branch and shared stage results. Use the same graph, codec schemas and revision in both processes. Each worker prints `listening HOST PORT` for its own input. Both inputs must bind before either worker processes a frame.

If you declare a structural interface for `build_merged_application`, include the fourth parameter `worker: (f.WorkerConfig | None) = None`. To keep a local callback that accepts only the application, use `f.Fitzroy~build_merged_application(env, name where worker = None)`.

Each worker has its own 30-second setup deadline. Its client must connect and the workers must complete their startup exchange within that time.

The connector runs the left branch up to the final key selection. It can do this while the listener processes a right frame. The listener decodes the left value and selects its key. It also runs the right branch, selects the right key and runs all shared stages. Use `local_key_by` or `local_collect` for state before the merge. Use `key_by` on both sides or `collect` on both sides at the merge. [Local totals](examples/local_totals/) shows separate per-user subtotals and one shared total.

Either branch can expand one frame into several values. The listener finishes all results of a frame before switching inputs. A shared stateless stage counts its `max_outputs` across all values from the same original frame. The connector waits for each value to finish before it asks the iterator for the next one. An earlier write can reach a sink even if a later value fails.

When the last stateless stage on the left has `max_outputs` greater than one, the connector also waits for confirmation at the end of each frame that produces values. The listener waits up to 30 seconds for the next value, the end of that frame or a progress message. If a filter keeps consuming values without producing output, the connector reports progress between iterator calls after 10 seconds. Frames that produce no values need no exchange.

The connector reports the left input count. The listener reports the combined input count. Both counts include filtered frames. An idle input can remain open after the other ends.

<a id="tumbling-windows"></a>

### Keyed windows

Use one window stage on one worker. Plain TCP inputs support all window types. Replay supports [aligned range windows](#replayable-range-windows), [ephemeral windows](#ephemeral-windows) and [count windows](#count-windows). [Windowed Alerts](examples/alerts_windowed/) totals each user's transactions by time, by count or in one window per short-lived key.

```pony
let windows = f.Fitzroy.range_windows(5_000_000_000)
  .over[Transaction, String, Total](Sum)
let alerts = transactions.key_by(User).to_window(windows, 26)
```

Implement [Aggregation](fitzroy/aggregation.pony) to create and update an accumulator. Give `combine` and `output` read-only access to the accumulators. Fitzroy calls `output` with the key, a timestamp and the accumulator. Return `None` to suppress a result. Set a positive `max_keys` to limit the number of keys the worker retains. Fitzroy copies each new key. Range and count windows retain it for the run. Ephemeral windows release it after a retention period.

For compile-time checking, declare `is f.EventTime[A]` on the source handler and implement `fun event_time_ns(input: A): U64`. Fitzroy recognizes that method even without the declaration. If a plain TCP handler lacks a matching method, Fitzroy uses the wall clock at decode. The source watermark is the largest timestamp seen so far. All values from one frame share its timestamp and watermark.

The worker drains results before it reports the input count. A timer or close adds no input frames. Each key that emits during a sweep gets a separate downstream `max_outputs` allowance. During normal input, results from the same frame share that allowance. TCP cannot distinguish every network failure from a normal close.

#### Default range windows

Supply a range in nanoseconds from 1 through `U64.max_value() / 4`. Fitzroy calls `output` with the last nanosecond of the window. An empty window uses the identity accumulator. Fitzroy stops the run if the watermark at the window stage exceeds `U64.max_value() - range`. This limit leaves room to add the range during a flush.

Each key starts at its first watermark minus a random offset of up to 80 percent of the range. The start cannot precede zero. Call `range_windows(...).aligned()` to remove the offset. Keys that first arrive at different watermarks can still start at different times.

An event in the current window contributes to its total, even at the last nanosecond. When the watermark passes that nanosecond, Fitzroy closes the window and starts the next one at the watermark. It skips the gap on a large jump. An event at the new start contributes to the new window.

For each input, Fitzroy checks only its key. [Replay](#replayable-range-windows) flushes open windows on `END`. With plain TCP, the worker schedules a sweep two ranges after it starts reading input and two ranges after each completed sweep. Timer resolution, pending computations and writes can delay a sweep. An ordinary sweep checks all keys against the last watermark that reached the window stage.

With plain TCP, the next sweep after four ranges without input to that stage flushes outstanding windows. The worker then skips scans until input resumes. Closing the input between frames also flushes windows. For each key, the worker adds one range to the greater of the first watermark for that key and its highest event timestamp. If this time passes the window end, the worker closes the window and uses this time as the next start. For example, with a range of 10 and events at 0 and 9, a flush closes the window at 9 and sets the next start to 19. A returning event at 10 is late.

#### Sliding windows and delayed results

Use `with_slide` for overlapping windows. Use `with_delay` to keep a window open for out-of-order events. Both options return a new builder and preserve the other settings.

```pony
let windows = f.Fitzroy.range_windows(10)
  .with_slide(3).with_delay(10).aligned()
  .over[Transaction, String, Total](Sum)
```

The slide sets the time between window starts. It defaults to the range. Supply a positive slide no greater than the range. The delay defaults to zero. The range plus the requested delay must fit within `U64.max_value() / 4` nanoseconds. For plain TCP, Fitzroy schedules sweeps at twice this sum and flushes after two idle intervals.

Fitzroy rounds the delay up to a whole number of slides for window calculations. Subtract this rounded delay from the first watermark before applying any random offset. The start cannot precede zero. A window closes when the watermark reaches its start plus the range and rounded delay. The worker stops if the watermark at the stage exceeds `U64.max_value()` minus that combined duration.

In the example the rounded delay is 12. With a first event at 100, the first window starts at 88 and closes at watermark 110. It covers 88 through 97. The event at 100 contributes to windows starting at 91, 94, 97 and 100. An idle flush closes all five windows and leaves the next start at 103. A returning event at 101 is late. The flush leaves the source watermark unchanged.

Fitzroy divides each window into panes. The pane size is the greatest common divisor of the range and slide. Each occupied pane holds one accumulator. Divide the range plus the rounded delay by the pane size to get the number of slots per key. Fitzroy uses a ring for up to 2,048 slots. Above that limit it stores only occupied panes in an ordered tree. Fitzroy combines panes in time order.

Fitzroy adds an event to the current panes before it closes windows if the event falls in those panes. Otherwise it closes the windows first and then places the event or applies the late data policy.

The flush cutoff is the greater of the watermark when the key first appeared and the highest event time for that key. If any pane holds data and the oldest open window starts after that cutoff, use its start as the cutoff. A flush closes windows that start at or before the cutoff.

On a large jump, Fitzroy closes only windows that start in the old set of panes. To find the next start, advance by one slide for each closure. The cutoff is the watermark minus the range and rounded delay. For a flush use the flush cutoff instead. If the cutoff exceeds the start of the last old pane, add the difference.

For example, with range 10, slide 4, no delay and first start 0, an event at 101 closes windows starting at 0, 4 and 8. The last old pane starts at 8. The next window starts at 12 + (101 − 18) = 95. Events at 101 and 103 both contribute to the windows ending at 104 and 108. Only the second contributes to the window ending at 112.

Choose a slide that keeps the number of results practical. Divide the range plus the rounded delay by the slide and round up to bound the number of windows that can close per key in one jump. Each closure calls `combine` once per occupied pane in the window and calls `output` even for an empty window. A late event can add one more result. The worker yields during long scans and finishes the frame before accepting another.

<a id="replayable-sliding-windows"></a>

#### Replayable range windows

Use one replay source, one worker and either a raw TCP sink or a [committed sink](#committed-output). Supply an event time decoder and a codec for the accumulator. Call `aligned()`. Keep the default slide for tumbling windows or set a shorter slide for overlapping windows. The [Windowed Alerts example](examples/alerts_windowed/) shows how to save and restore a running total.

```pony
let windows = f.Fitzroy.range_windows(10).with_slide(3).aligned()
  .over[Transaction, String, Total](Sum)
let alerts = transactions.key_by(User).to_window(windows, 26, TotalCodec)
```

The worker checks each key when its next value arrives. An idle key can stay open until `END`. Replay uses no timer sweeps. Before `END`, each checkpoint saves the source watermark, keys in first-seen order and each occupied pane. The state codec limits apply to each accumulator. A frame that a filter drops can still advance the watermark.

Use deterministic callbacks. Change the application revision when their behavior changes. Replay the same bytes for each frame. Keep the same last frame for a given stream ID. If a connection fails, send the same `END` after replaying any missing frames. Use a new stream ID and a new checkpoint directory for a new stream.

On `END` the worker flushes keys in first-seen order. For a nonempty stream it saves a completion marker in place of the window keys and panes even if it already acknowledged the last frame. It sends no duplicate acknowledgment. A restart before that save can repeat raw output. After the save the worker accepts a repeated `END` without another flush and rejects further data.

Check the worker’s exit status. The sender can receive the last acknowledgment before the worker flushes the windows. If the worker fails, restart it and repeat `END` even if the sender reported success.

#### Late events

An event before the current start is late. An event in a gap that the watermark skips is also late. For example, suppose a window covers 0 through 9 and a different key advances the watermark to 30. An event at 15 closes the old window and falls before the new start at 30.

By default, Fitzroy drops late events. To change this behavior, use the builder that `with_late_data_policy` returns. The original builder keeps its settings.

```pony
let windows = f.Fitzroy.range_windows(5_000_000_000)
  .with_late_data_policy(f.LateDataPolicy.fire_per_message())
  .over[Transaction, String, Total](Sum)
```

Choose a [LateDataPolicy](fitzroy/late_data_policy.pony) for range windows.

- `drop()` ignores the late event.
- `fire_per_message()` updates a fresh accumulator with just the late event. Fitzroy calls `output` with the event timestamp and skips `combine`. The result follows all results from windows that just closed. All results from this input share the source frame's downstream output limits.
- `place_in_oldest_window()` adds the event at the start of the oldest open window. If the usual flush time falls short of closing a populated window, Fitzroy closes it and advances the start by one slide. Each flush with new late data can advance the start again. Fitzroy caps both the last nanosecond and the next start at `U64.max_value()`.

A late event can be the first event for a key. Even if the worker drops it or emits it separately, the key can still produce a result for an empty window. Timestamps can repeat or decrease. The key and timestamp together cannot identify a result uniquely.

If a variable can select any of the three policies, declare its type explicitly. For example, `var policy: f.LateDataPolicyValue = f.LateDataPolicy.drop()` lets you assign `place_in_oldest_window()` later.

#### Ephemeral windows

Use an ephemeral window when each key needs one total and the worker can release the key. The first update starts a window at the source watermark. Further updates contribute until the window triggers.

```pony
let sessions = f.Fitzroy.ephemeral_windows(5_000_000_000, 2_000_000_000)
  .with_late_data_policy(f.LateDataPolicy.fire_per_message())
  .over[Transaction, String, Total](Sum)
let alerts = transactions.key_by(User).to_window(sessions, 26)
```

The first argument sets the trigger range in nanoseconds. Fitzroy adds the incoming update before it checks the watermark. When the watermark passes the trigger, Fitzroy calls `output` with that watermark. It releases the accumulator even if `output` returns `None`. Ephemeral windows never call `combine`.

The second argument sets how long to keep the key past the trigger, in nanoseconds. During that period the worker drops updates by default. Choose `fire_per_message()` to check each one separately at its event timestamp. The compiler rejects `place_in_oldest_window()` because there is no open window for the update.

The worker checks for removal after processing the update. It removes a triggered key once the time since the start reaches the sum of both ranges. With zero retention, the worker removes the key as soon as the window triggers. A watermark equal to the trigger time leaves the window open. After removal, the next update for the key starts a new window.

With plain TCP, the worker also checks keys on a timer. Each ordinary sweep uses the last watermark that reached the window stage. The sweep interval equals the trigger range plus the optional `with_delay` value. The delay changes the sweep interval and the idle timeout. It leaves the trigger and retention ranges unchanged. Supply a positive trigger range and an interval of at most `U64.max_value() / 2` nanoseconds. At a sweep after two intervals without an update to any key in the stage, or when input closes between frames, Fitzroy reports open windows with timestamp `U64.max_value()` and removes all keys. The live watermark stays unchanged.

Sweep timing can affect totals. Suppose the ranges are 10 and 5. Key A arrives at 0 and key B at 20. A sweep at that watermark reports A and removes it. A new update for A at 21 then starts another window. Without that sweep the update at 21 contributes to A's original total.

If timestamps stop advancing while updates continue, keys can stay open indefinitely. A single event at `U64.max_value()` keeps the source watermark there for the rest of the run. Keys that start at that watermark can trigger only on idle or input close.

Allow room in `max_keys` for keys that await a sweep, including keys that have already triggered. At capacity, a new key stops the run even if its timestamp would let a sweep remove older keys.

For replay, supply an event time decoder and pass a state codec as the third argument to `to_window`. Use one worker and either a raw TCP sink or a [committed sink](#committed-output). Each checkpoint saves the source watermark and the retained keys in creation order. For each key, Fitzroy saves the start time and either the open accumulator or a marker that the key has triggered.

Replay checks a key only when it receives an update for that key or the sender sends `END`. It uses no timer sweeps. The delay must still give a valid interval. In the example above, the update at 21 always contributes to A's original total. An idle key can occupy a slot until `END`, even after other keys advance the watermark past its removal time.

At `END` the worker visits the remaining keys in creation order. It reports open windows at `U64.max_value()` and removes all keys. As with [range windows](#replayable-range-windows), repeat `END` after a failure. A crash before the final save can repeat raw output. After the save, another `END` produces no results. Use a new stream ID and directory for new input.

#### Count windows

Use `count_windows` to group up to a fixed number of updates per key. Supply a positive count. The same [Windows](fitzroy/windows.pony) parameter accepts all three window definitions.

```pony
let groups = f.Fitzroy.count_windows(4).over[Transaction, String, Total](Sum)
let alerts = transactions.key_by(User).to_window(groups, 26)
```

Fitzroy counts updates in arrival order, including multiple updates from one frame. A full group closes with the timestamp of its last update. The worker accepts out-of-order timestamps and the entire `U64` range. Count windows never call `combine`.

With plain TCP, the worker schedules a sweep five seconds after it starts reading input and five seconds after each completed sweep. Pending work can delay a sweep. Each sweep closes all partial groups, even while input continues. Closing the input between frames also closes partial groups. Each partial group uses the last source watermark that reached the window stage. The worker skips empty groups.

The worker resets the group even when `output` returns `None`. Timestamps can repeat or decrease. Count updates in your accumulator if you need to distinguish full and partial groups.

For replay, supply an event time decoder and pass a state codec as the third argument to `to_window`. Use one worker and either a raw TCP sink or a [committed sink](#committed-output). Before `END`, each checkpoint saves the count and accumulator for every key, including keys that just completed a group. A filter can advance the source watermark without passing a value to the stage. The worker saves both watermarks.

Replay closes partial groups only on `END`. A timer could close a group at a different point after a restart. The worker visits keys in reverse order of first use and skips empty groups. As with [range windows](#replayable-range-windows), repeat `END` after a failure. A crash before the final save can repeat raw output. Once the worker saves the completion marker, another `END` produces no results. Use a new stream ID and directory for new input.

### Two workers

Run two copies of the same executable on a trusted host. Pass a [WorkerConfig](fitzroy/worker_config.pony) as the fourth argument to `Fitzroy.build_application`. Omit the argument to run locally. The [Word Count example](examples/word_count/README.md) shows both modes.

If you declare a structural interface for `build_application`, include the fourth parameter `worker: (f.WorkerConfig | None) = None`. To keep a local callback that takes only an application, use `f.Fitzroy~build_application(env, name where worker = None)`.

Start the raw TCP receiver first. In the first process, use a listening worker.

```pony
let worker = f.WorkerConfig.listen("word-count/1", 0)
f.Fitzroy.build_application(env, "Word Count", app, worker)
```

The worker prints `peer 127.0.0.1 PORT`. Pass that port as a nonzero `U16` to the second process.

```pony
let worker = f.WorkerConfig.connect("word-count/1", port)
f.Fitzroy.build_application(env, "Word Count", app, worker)
```

The peer connection uses plaintext TCP on IPv4 loopback. Fitzroy does not authenticate the processes. Each worker validates its configuration and binds its stages and any status listener. It then has 30 seconds to complete data network setup. This includes the connection from the input sender.

Before opening application sockets, the workers compare the application and source names, endpoint addresses and ports, framing mode and header length, stage names and limits, the selector kind and scope for each keyed stage, codec schemas for the stream types in the pipeline and where the pipeline splits. Use the same spelling for addresses. Each encoded job description can use up to 1 MiB, excluding the handshake header.

Give both workers the same nonempty application revision. Change it when you change callback behavior. For example, two handlers can interpret the same four header bytes differently. Fitzroy cannot detect that change from the header length.

For one source, Fitzroy splits the pipeline automatically. The listening worker connects to all sinks. The connecting worker opens the input listener and prints `listening` and `ready` as in a local run. In Word Count, the connecting worker decodes each input frame. The listening worker splits the text and updates the counters.

The connecting worker waits for the listening worker to finish each transfer. During processing, the listening worker sends a progress message every 10 seconds if no peer write is pending. Once the connecting worker finishes writing a transfer, it stops the run if it receives neither progress nor completion for 30 seconds. Progress messages indicate that the network actor can respond. A computation on the listening worker can still take an unlimited amount of time. After sending the first value from a left frame, the connector can report progress only between iterator calls. A slow call can exceed the listener's 30-second deadline.

Check both process exit codes. Each worker prints `records COUNT` on success. With one source, both counts include every original input frame, even a frame that produces no output. For a [merge on two workers](#merge-on-two-workers), the connector counts left frames and the listener counts both inputs. A failure during the final exchange can leave one process reporting success while the other fails. Fitzroy does not retry the connection or roll back output.

### Query cluster status

Use `Fitzroy.build_application_with_status` for one plain TCP input. For a replayable input and a raw TCP sink, use `Fitzroy.build_recoverable_application_with_status`. Either worker in a pair can enable status.

Choose an available loopback port with zero or specify a port number. Use a port number that differs from every input, sink and peer port, even on different hosts. Before it opens data connections, the worker compares the assigned status port with the configured input, sink and peer ports. A conflict stops startup. If the OS assigns a conflicting number, retry with a different port.

```pony
f.Fitzroy.build_application_with_status(env, "Word Count", app, 0, worker)
```

For two plain inputs, use `Fitzroy.build_merged_application_with_status`. Omit `worker` for a local merge.

```pony
f.Fitzroy.build_merged_application_with_status(env, "Totals", app, 0, worker)
```

A local merge reports `processing_messages` as true once both inputs bind and either sender connects. It stays true after one input ends. On two workers, the listener reports true when it can accept transfers. This can happen before either sender connects. The connector reports true when it can process left input. Each worker reports false when it starts to drain.

For replay, pass the replayable application and its checkpoint configuration.

```pony
f.Fitzroy.build_recoverable_application_with_status(
  env, "Word Count", replay_app, checkpoint, 0)
```

A single replay worker with a raw TCP sink opens the status listener after it restores the checkpoint and before it connects to the sink. For two workers, pass a `PeerConfig` after the status port. Each worker needs a separate checkpoint directory.

```pony
let peer = f.MakePeerConfig.listen(0)
f.Fitzroy.build_recoverable_application_with_status(
  env, "Word Count", replay_app, checkpoint, 0, peer)
```

If you declare a structural interface for `build_recoverable_application_with_status`, include the sixth parameter `peer: (f.PeerConfig | None) = None`. To keep a local callback that takes the application, checkpoint configuration and status port, use `f.Fitzroy~build_recoverable_application_with_status(env, name where peer = None)`.

The two workers need the peer connection to agree on a checkpoint. Each worker with status enabled opens its status listener before it opens the peer connection. Until that worker has a recovered session, it closes a key count query without a reply. Wait for the source worker to print its input address before you query restored counts.

For one worker with a Fitzroy receiver, use `Fitzroy.build_committed_application_with_status`. Pass the receiver port first and the status port last.

```pony
f.Fitzroy.build_committed_application_with_status(
  env, "Word Count", app, checkpoint, lineage, receiver_port, 0)
```

The worker binds status before it opens the store or contacts the receiver. It closes key count queries without a reply until it resolves recovery with the receiver. Counts include changes since the last commit. Use `receiver read` to check committed output.

For two workers with a Fitzroy receiver, pass the status port after the peer configuration. Either worker can enable status.

```pony
f.Fitzroy.build_committed_pair_with_status(
  env, "Word Count", app, checkpoint, cluster_id, receiver_port, peer, 0)
```

Each worker opens its status listener before it opens its store. Wait for the connector to print its input address before you query the restored counts on both workers. The listener reports `processing_messages` as true once it can accept transfers after recovery. The connector reports startup until the sender connects. Use the receiver ledger to check which results have committed.

The worker prints `status 127.0.0.1 PORT` before its peer or source address. Keep track of which process printed each address. The status listener accepts up to eight simultaneous connections. Each connection has five seconds to complete one query. For cluster status, send the six bytes `00 00 00 02 00 09` in hexadecimal. The worker sends one reply and closes the connection. A malformed query stops only that connection.

Each response starts with a four-byte big-endian length. It counts the two-byte big-endian message ID and the body. ID 11 has no body. It means that startup is incomplete. ID 10 carries a JSON object with these fields.

- `worker_names` lists `initializer` for a local job. Both members of a pair list `initializer` for the listener and `worker1` for the connector.
- `worker_count` is the number of names.
- `processing_messages` is true after this worker starts processing and false when it starts to drain. A worker waiting for more input still reports true.

Each worker reports its own state. The two workers can enter or leave processing at different times. The names describe the configured job. They do not prove that the other process is alive. A missing or incomplete reply gives no status. The listener closes when the worker finishes or fails. If the status listener closes unexpectedly after startup, the worker reports the loss on stderr and continues processing.

To list the worker's source IDs, send `00 00 00 02 00 0e` on a new connection. The response has ID 15. Its JSON body contains one field, `source_ids`, an array of decimal strings. Each worker lists its own inputs from the time they bind through drain. For a single input, the paired sink always returns an empty list. For a merge, the connector lists the left input and the listener lists the right input. A local merge lists bound inputs in left-to-right order. A listed ID identifies a source slot. It does not tell you whether a sender has connected.

Fitzroy uses [Wallaroo's TCP source numbering](https://github.com/SeanTAllen/wallaroo/blob/2b985a3e756786139316c72ebcca342346546ba7/lib/wallaroo/core/source/tcp_source/tcp_source_coordinator.pony#L164-L169) with the Fitzroy source name and slot zero. If both inputs of a local merge have the same name, the right input uses slot one. The same source name, slot and worker name give the same ID across runs. Use the ID only within a job. If the system cannot compute the ID, the worker closes that query connection without a reply.

To find the stages assigned to this worker, send a partition query. The reply maps each stage position to this worker's name and a list or count of steps. Fitzroy assigns one step to each stage. Its ID is the one-based stage position as a decimal string. A stage has one step even if it stores many keys or emits multiple results.

For a merge, count computations on the left branch first, then the right branch, then the shared stages. Skip key selections. Positions stay the same on one or two workers. The connector reports the left branch. The listener reports the right branch and the shared stages. See [Local Totals](examples/local_totals/#query-both-workers) for an example.

| Request bytes in hexadecimal | Reply ID in decimal | Result |
| --- | --- | --- |
| `00 00 00 02 00 07` | 8 | Step IDs for all stages |
| `00 00 00 02 00 0c` | 13 | Step counts for all stages |
| `00 00 00 02 00 13` | 20 | Step IDs for stateless stages |
| `00 00 00 02 00 17` | 24 | Step counts for stateless stages |

The first two replies contain two JSON objects. `state_partitions` covers keyed computations and windows. `stateless_partitions` covers stateless computations. The last two queries return the stateless object alone. An empty object means this worker has no stages of that kind.

The assignments are available when the status listener opens. They do not show whether setup succeeded or whether the workers have compared job descriptions. For a two-worker job, check cluster status on both workers before treating the pipeline as running.

To count the keys that this worker holds, send `00 00 00 02 00 15`. Reply ID 22 maps each local state stage position to its current number of keys. A new stage starts with zero keys. A replay worker can report restored keys before a sender connects. During processing the count includes changes since the last checkpoint. A restart can undo those changes. A window counts each key once, even when it holds several panes or an empty accumulator. When an ephemeral window removes a key, the count decreases.

The worker reads all its counts in one actor turn. A query can run between outputs of the same input frame. Replies from different workers can cover different points in the stream. See [Count distinct words](examples/word_count/#count-distinct-words) for a live example.

Use [external_sender](examples/external_sender/) to print a JSON reply. The command accepts Wallaroo's JSON query syntax. For example, replace `PORT` with the worker's status port.

```sh
build/release/external_sender --json --external 127.0.0.1:PORT --type cluster-status-query
```

See [Query the workers](examples/multi_worker_forwarding/#query-the-workers) for the equivalent netcat commands.

### Worker codecs

Register a [Codec](fitzroy/codec.pony) for each custom stream type before a two-worker run. Fitzroy checks every possible boundary at startup. Local and recoverable single-worker runs ignore these registrations.

```pony
let app = totals.to_sink(output)
  .with_codec[Votes](VotesWire)
  .with_codec[LetterTotal](LetterTotalWire)
```

Each call to `Application.with_codec` returns a new application. Register each type once, even when several stages use it. Fitzroy supplies codecs for `String` and `Array[U8] val`. The codecs preserve the original bytes, including NUL and invalid UTF-8.

Give each combination of type and format revision a unique, nonempty schema name such as `votes/1`. The built-in codecs reserve `fitzroy/string/1` and `fitzroy/bytes/1`.

Change the schema name when the format changes. A codec converts one value to a sequence of buffers and back. The decoded value must give downstream stages the same data and key bytes. An empty encoding still represents one value. Raise an error if the codec cannot encode or decode the value.

Workers exchange MessagePack records. Each record carries a transfer sequence number and the original frame number. At a split after `key_by`, the record also carries the selected key. At a split after `collect`, the sender omits the constant key.

Each encoded value sent between workers must fit in 1 MiB across at most 64 buffers. A key has a separate 1 MiB allowance. Fitzroy checks the key at extraction and checks the encoded value on transfer. Stages on the same worker can pass a value directly, so a size error can depend on placement. Plain local runs retain the input and output limits below.

### Checkpoints and recovery

Use [ReplaySourceConfig](fitzroy/replay_source_config.pony), `Fitzroy.replay_source`, [MakeCheckpointConfig](fitzroy/checkpoint_config.pony) and `Fitzroy.build_recoverable_application` to run a raw TCP sink with durable checkpoints and crash recovery. Omit the optional `peer` argument for a local run.

The [SourceMode](fitzroy/source_mode.pony) type parameter (`Plain` or `Replayable`, defaulting to `Plain`) separates plain and recoverable pipelines at compile time. `Fitzroy.source` returns `Pipeline[A, Plain]`. `Fitzroy.replay_source` returns `Pipeline[A, Replayable]`. `Fitzroy.build_application` accepts only `Application[Plain]`. `Fitzroy.build_recoverable_application` accepts only `Application[Replayable]` and does not take a `WorkerConfig`.

If you declare a structural interface for `build_recoverable_application`, include the fifth parameter `peer: (f.PeerConfig | None) = None`. To keep a local callback that accepts only an application and a checkpoint configuration, use `f.Fitzroy~build_recoverable_application(env, name where peer = None)`.

```pony
let checkpoint =
  match \exhaustive\ f.MakeCheckpointConfig(dir, "word-count/1", 100)
  | let cfg: f.CheckpointConfig => cfg
  | let err: f.CheckpointConfigError =>
    env.err.print(err.string())
    env.exitcode(1)
    return
  end
let input =
  f.ReplaySourceConfig[String](_Decode, "127.0.0.1", 0, "orders-2026-12-24")
let app =
  f.Fitzroy.replay_source[String]("Input", input)
    .to(Split where max_outputs = 524_288)
    .key_by(_ByWord)
    .to(AddCount where max_keys = 1_000_000, state_codec = WordCounts)
    .to_sink(output)
    .with_codec(WordTotalWire)
f.Fitzroy.build_recoverable_application(env, "Word Count", app, checkpoint)
```

`MakeCheckpointConfig` validates that `revision` is nonempty (`EmptyRevision`) and that `every_frames` is positive (`ZeroCheckpointInterval`). At launch, `Fitzroy.build_recoverable_application` validates all stage limits, state codecs, endpoint addresses, the nonempty `stream_id` and the checkpoint directory.

Use a private directory for each worker. The checkpoint directory must already exist, must not be a symlink and must grant `FileLookup`, `FileRead`, `FileWrite`, `FileCreate`, `FileRemove`, `FileRename`, `FileStat`, `FileSync` and `FileChmod`. The filesystem must support non-blocking exclusive `flock` on directories and regular files. For recovery after a crash during lock creation, the process umask must permit owner read and write access.

For a raw sink, Fitzroy locks the directory at startup and checks for files that belong to other modes. It refuses to start if it finds a receiver file (`receiver`, `receiver.init`, `receiver.lock` or `receiver.tmp`) or a file reserved for committed output (`output.init`, `output.lock`, `output.tmp`, `output.epoch`, `output.current` or `output.pending`). It also rejects files reserved for a pair of workers with committed output (`pair.connector.init`, `pair.listener.init`, `pair.lock`, `pair.tmp`, `pair.epoch`, `pair.current`, `pair.pending` or `pair.prepared`). The archive marker `archive.id` also prevents startup. Keep older workers out of committed output directories. They can create `lock` or remove `pending` without detecting the conflict.

Fitzroy locks the worker's `lock` file before it releases the directory lock. It holds the file lock until the sink finishes draining. Only one worker can use a checkpoint directory at a time.

Fitzroy writes checkpoints as unencrypted mode `0600` files with an unkeyed SHA-256 digest for corruption detection. A local worker with a raw sink writes `pending`, syncs `pending`, renames `pending` to `current` atomically and syncs the directory. The replay TCP connection runs unencrypted. Use a trusted host and trusted network.

Each checkpoint records the application name, revision, source name, replay protocol version, `stream_id`, stage names, stage limits, selector kinds, state codec schemas and the completed input frame position. The entire encoded checkpoint description must fit within 1 MiB. On restart, Fitzroy verifies that description before restoring keyed state and refuses to load a mismatched checkpoint.

Fitzroy saves a checkpoint after every `every_frames` completed input frames and sends `CHECKPOINTED` only after the checkpoint is durable on disk. Fitzroy pauses input to save keyed state and sync both the checkpoint file and directory. For a nonempty stream, the final checkpoint for [all replayable windows](#keyed-windows) replaces window state with a completion marker even if Fitzroy already acknowledged the last frame. Pick an `every_frames` interval that matches your state size. On a clean `END`, Fitzroy saves a final checkpoint and sends `CHECKPOINTED` when completed frames remain unsaved. When no unsaved frames remain, Fitzroy closes without sending another `CHECKPOINTED`. If the sink fails to drain after Fitzroy sends the final `CHECKPOINTED`, the worker exits nonzero while the final checkpoint remains on disk. On success, the worker prints the cumulative `records COUNT` after releasing the checkpoint lock.

#### Verify a single-worker checkpoint

Call `Fitzroy.verify_checkpoint(env, name, app, checkpoint)` in a separate process with the worker stopped. Use the same `Application[Replayable]`, application name, revision and stream ID as the run. Use a private, writable directory with the existing `lock` and `current` files. The interval does not affect verification. This command supports one worker with a raw TCP sink.

Verification runs application callbacks before it checks the digest. Use deterministic callbacks without external side effects even on malformed input. Reserve POSIX stdout and the process exit code for the command. Keep redirected output outside the store.

The command locks the store and restores `current` with the application codecs. It checks the image digest and the end of the file. It opens no sockets and leaves the files unchanged. It ignores `pending`. A later launch can still fail, for example if the worker cannot remove `pending`.

The command can return before the check finishes. Drain stdout and stderr concurrently through EOF. Check the process exit status. On failure, use the diagnostic on stderr and discard stdout. On success, stdout contains one line of the form `checkpoint POSITION MARKER DIGEST`. The position counts completed input frames. The marker is `finalized` if the image records the final window flush. Otherwise it is `no-marker`, even after a successful run without windows. The digest is the stored SHA-256 value in lowercase hexadecimal.

Two images can have the same position and different window state. Repeating `END` on an earlier image can repeat the final output. A digest cannot tell you which copy is newer. Keep the input after the oldest position you may restore, even if the running worker acknowledges later frames. The check cannot establish that a copy is durable or that later input is available. See [Word Count](examples/word_count/#verify-a-stopped-copy) for a restart from a saved copy.

#### Archive a single-worker checkpoint

Call `Fitzroy.archive_checkpoint(env, name, app, archive, revision, incoming)` on the backup host after a successful transfer. Use the same application and callbacks as for verification. The archive is a private directory with an empty `archive.id` file. The incoming argument is the name of a directory inside the archive. Use the prefix `.incoming.` followed by eight ASCII letters or digits. The directory must contain only a complete `current` file and an empty `lock`. Sync and close the receiving file before publication.

Use fresh private files without external hard links. Keep published generations unchanged. Use one writer per archive. The command checks the incoming image and the latest generation with the application codecs. It rejects a lower position, a different digest at the same position and marker, or any change after finalization. The final window flush can advance the marker at the same position. Keep one source history per archive. The digest cannot detect a switch to another history at a later position.

Publication runs independently of worker acknowledgments. A copy can precede the acknowledgment for that position or lag behind the worker indefinitely. Keep the full input independently. See [Word Count](examples/word_count/#archive-a-checkpoint-from-a-running-worker) for transfer, status, failure and recovery procedures. This command does not support worker pairs or committed output.

#### Committed output

Use a [CommittedApplication](fitzroy/committed_application.pony) with a replay source and one worker or [a pair of workers](#commit-with-two-workers). The [Committed Word Count walkthrough](examples/committed_word_count/) shows both arrangements and how to check the ledger after a restart.

Finish a replayable pipeline with `Fitzroy.to_committed_sink[A](pipeline, codec, receiver_id)`. Supply a [Codec](fitzroy/codec.pony) for the final type `A`. Give it a stable, nonempty schema and change the schema when the encoding changes. Fitzroy stores one record for each result. An empty encoding produces an empty record. An empty iterator produces no records. Each encoding can use up to 64 buffers totaling at most 1 MiB. Empty buffers count toward the limit. An encoding error stops the worker.

For one worker, follow these steps.

1. Create separate empty private directories for the receiver and worker. Keep inputs, logs, IDs and redirected output outside both directories. Follow the checkpoint filesystem requirements above. Both `receiver serve` and `receiver read` reject a ledger directory that contains any of the eight `pair.` filenames listed above. Run `receiver init`. Save the ID outside both directories. Check it with `receiver read` before you provision the worker.
2. In a separate invocation, call `Fitzroy.init_committed_application(env, name, app, directory, revision)`. This command checks the job offline and writes the worker lineage to POSIX stdout. Reserve stdout and the exit code for it. Drain stdout during the call. Check for exit code zero. Save the lineage outside both directories before any launch. Each ID consists of 32 lowercase hexadecimal digits. Keep durable copies of both IDs.
3. Start `receiver serve` and take its listening port. Use `MakeCheckpointConfig` with the provisioned directory and revision. Call `Fitzroy.build_committed_application(env, name, app, checkpoint, lineage, receiver_port)` with the saved worker lineage. The worker connects to 127.0.0.1. Start the replay sender promptly when the worker prints `listening`.
4. Check all three exit statuses. Read committed results with `receiver read`. A snapshot can include previously read records. See the [snapshot format](examples/receiver/#interpret-a-snapshot) for result identities and validation.

You can repeat worker initialization before the first launch attempt. It returns the same lineage once Fitzroy publishes it. After any launch attempt, restart with the saved lineage. Even a failed launch can change the worker directory.

Raw and committed jobs cannot load each other's checkpoints. A new committed job starts at frame 1. To rebuild the full history, replay all the original frames.

Fitzroy includes the receiver ID and output schema in the saved job description. The combined description must fit in 1 MiB. The worker uses `output.epoch` for reservations, `output.current` for the checkpoint and `output.lock` for exclusive access. Use the same job, IDs and directories on restart. You can change the ports and checkpoint interval. Keep all earlier input frames byte-identical.

For each interval the receiver saves the proposed output. The worker saves the corresponding input position, state and commit decision before it sends `COMMIT`. For an input interval, it sends `CHECKPOINTED` to the replay sender after the receiver confirms the commit. On restart the worker and receiver resolve the previous decision before the worker accepts input. A failed run can leave committed output.

For [windowed jobs](examples/alerts_windowed/#commit-window-results), use one worker. Upgrade the receiver and snapshot reader before you start the worker. A committed window job accepts at most 2^64 − 2 input frames. This leaves room for the final checkpoint even when the worker saves every frame. When the sender sends `END`, the worker first commits and acknowledges any unsaved input. For a nonempty stream it then closes the windows and commits one final interval. This interval advances the checkpoint number and keeps the input position. Frame zero identifies its records. A window that produces no result adds no record. The interval can be empty. All final records must fit in the receiver quota together.

The last input acknowledgment can arrive before the final interval commits. The worker sends no second acknowledgment for that position. Repeat `END` on restart. After the final commit the worker rejects further input and the receiver prints snapshot version 2. An empty stream has no final interval. Snapshots without a final interval keep version 1.

The worker allows 30 seconds to connect to the receiver and 300 seconds for each receiver reply. After the receiver votes YES it allows 300 seconds for COMMIT. The worker must serialize all keyed state and publish the checkpoint during that wait. Increasing `every_frames` reduces checkpoint frequency. Each checkpoint still saves the full state. After reconciliation the worker starts a separate 30-second source setup timer before it prints `listening`.

Recovery covers process crashes on a trusted host with intact storage. The receiver ledger exposes each committed result once. Replay can run computations again. Keep callbacks deterministic and free of external side effects. The protocol cannot protect against host failure, lost files or changes to the earlier input.

##### Commit with two workers

Use one process per role on the same trusted host. See [the four-terminal example](examples/committed_word_count/#commit-with-two-workers). The connector owns the replay source. The listener owns the connection to the receiver. Use the same application name, revision, receiver ID and pipeline in both processes. Call `app.with_codec[A](codec)` for each custom stream type and keep the returned application. Register the transfer codec even when the same codec encodes the output. Both workers use the default [stage placement](#two-workers).

1. Initialize and verify a new receiver as above. Create separate empty private directories for the two workers. In separate invocations, call `Fitzroy.init_committed_connector(env, name, app, directory, revision)` and then `Fitzroy.init_committed_listener(env, name, app, directory, revision, cluster_id)`. Pass the 32 lowercase hexadecimal digits from the connector to the listener. Check that both print the same ID. Save it outside the directories. Retry initialization only before the first launch attempt.
2. Start the receiver. Call `Fitzroy.build_committed_pair(env, name, app, checkpoint, cluster_id, receiver_port, peer)` on each worker. Use each worker's own directory and the same revision, checkpoint interval and receiver port. Start the listener with `MakePeerConfig.listen(0)`. Use the port from its `peer 127.0.0.1 PORT` line in `MakePeerConfig.connect(port)` for the connector.
3. Start the replay sender at the connector's `listening HOST PORT` line. The connector prints `ready` when the sender connects. Both workers print `records N` at completion. This is the total input position, including earlier runs and frames that produced no rows. Drain stdout during each command. Check the exit status of every process, even after a success line. Closing stdout can still fail.

Each worker saves its role and job identity. The saved description and the description the workers exchange must each fit in 1 MiB. Launch adds endpoint, interval and transfer codec information to the exchange. Launch can exceed that limit even if initialization succeeds.

The listener saves its checkpoint in `pair.prepared` before the connector saves the commit decision. The connector acknowledges the input after the receiver confirms the commit. If a process fails, stop and reap the others. A listener can wait indefinitely if the connector fails before dialing. Restart with the same cluster ID and each role's original directory. Keep the receiver ledger and both worker directories together. You can change ports and the checkpoint interval on restart.

#### Recover with two workers

Start two copies of the same application on a trusted host. Give each worker its own checkpoint directory. Use the same application revision, stream ID, endpoints, stage definitions, codecs and checkpoint interval on both workers. Register a [worker codec](#worker-codecs) for each custom stream type.

Start the sink worker first. It prints `peer 127.0.0.1 PORT`.

```pony
let peer = f.MakePeerConfig.listen(0)
f.Fitzroy.build_recoverable_application(env, "Word Count", app, checkpoint, peer)
```

Pass that port to the source worker as a `U16`.

```pony
match \exhaustive\ f.MakePeerConfig.connect(port)
| let peer: f.PeerConfig =>
  f.Fitzroy.build_recoverable_application(env, "Word Count", app, checkpoint, peer)
| f.ZeroPeerPort =>
  env.err.print(f.ZeroPeerPort.string())
  env.exitcode(1)
end
```

The workers compare their job descriptions and recover a common position before they open the sink and replay source. Each worker saves an `epoch` file to identify the pair, its own role and the run. The listener has 30 seconds to accept the peer. The connector has 30 seconds to connect and receive the greeting. The setup timers stop during recovery. The listener starts a fresh 30-second timer when it opens the sink. The connector starts its own 30-second timer when it opens the input. The sender must connect before either timer expires. Workers send progress messages during long restores and checkpoint operations. Connect the replay sender to the source worker when it prints `listening`.

The sink worker first saves its state in `prepared`. The source worker then commits the checkpoint by publishing its own `current` with the digest of the prepared state. The sink worker promotes `prepared` to `current` and confirms the commit. Only then does the source worker send `CHECKPOINTED`.

After a failure, restart the same job with each role using its original directory. Even a failed setup can save an epoch before the first input frame. Use new directories for a different job. Keep the directories together. Never edit the files or mix them with a single-worker checkpoint. The pair discards an uncommitted preparation or finishes a committed one. A crash can prevent the sender from receiving an acknowledgement after the commit. Send the next frame after the position in `RESUME`. You can change endpoint ports and the interval between runs if both workers agree. Keep the same pipeline and stage placement.

Check both exit codes and both cumulative counts. The checkpoint covers worker state and input position. It cannot guarantee delivery to a raw TCP receiver. Replay can repeat output.

#### Replay wire protocol (v1)

The replay connection uses length-prefixed MessagePack frames (`[body_len: u32_be][msgpack_body]`) over TCP. Each message is a MessagePack array starting with protocol version `1` and a message kind integer. All integer fields use MessagePack unsigned integers (`uint`, `0` to `2^64 - 1`). All byte fields (stream IDs and `DATA` payloads) use MessagePack binary (`bin`, not `str`). Frame numbers start at `1`. Each `DATA` payload holds `0` to `1,048,576` bytes. The maximum wire `body_len` is `1,048,613` bytes for `DATA` and `RESUME` (1 MiB payload plus worst-case non-compact MessagePack headers) and `32` bytes for `CHECKPOINTED`, `END` and `UNAVAILABLE`.

Let `completed` be the worker's completed frame count (initialized to `last_completed` from `RESUME`):

* `RESUME` (Fitzroy to sender): `[1, 1, last_completed, stream_id_bin]`. Fitzroy sends this message immediately after the sender connects. `last_completed` is `0` on a fresh run or the restored checkpoint position. `stream_id_bin` holds the configured `stream_id` bytes.
* `DATA` (sender to Fitzroy): `[1, 2, frame, body_bin]`. `frame` must equal `completed + 1`.
* `END` (sender to Fitzroy): `[1, 3, last_frame]`. `last_frame` must equal `completed` with no trailing bytes.
* `UNAVAILABLE` (sender to Fitzroy): `[1, 4, earliest_frame]`. The sender replies with `UNAVAILABLE` when it cannot resume from `last_completed`. Fitzroy stops the run with an error and leaves the existing checkpoint intact.
* `CHECKPOINTED` (Fitzroy to sender): `[1, 5, pos]`. Fitzroy sends this message only after durable storage commit at frame `pos`.

External senders implement this contract outside the `fitzroy` package (see [replay_sender](examples/replay_sender/replay_sender.pony)):

1. Connect to the worker's listening address and wait for `RESUME(last_completed, stream_id)`.
2. Verify `stream_id`. Close and fail if it does not match.
3. If `last_completed` exceeds `total_frames`, or if `last_completed` is less than `total_frames` and the sender cannot serve `last_completed + 1`, reply with `UNAVAILABLE(earliest_frame)` and close after the write completes. If `last_completed` equals `total_frames`, skip to step 6 and send `END(total_frames)`.
4. Set `last_acked = last_completed` and `last_sent = last_completed`. Send `DATA(frame, body)` in order starting at `last_completed + 1`, updating `last_sent` as you send each frame.
5. Concurrently read `CHECKPOINTED(pos)` while pipelining `DATA`. Verify `last_acked < pos <= last_sent`, then update `last_acked = pos`. You can release frames through `pos` if you recover only from the live store. If you keep older backups, retain every frame after the oldest position you may restore, at the sender or in independent storage.
6. After the last frame, send `END(total_frames)` and keep the read side open until Fitzroy closes. A write-side half-close after `END` is valid. Fitzroy sends a final `CHECKPOINTED(total_frames)` only when `total_frames` exceeds the last checkpointed position.

For raw sinks, Fitzroy enforces 30-second deadlines on network setup, partial input frames, `CHECKPOINTED` writes and graceful close after `END`. Recovery provides at-least-once frame processing and local sink socket writes: on replay, Fitzroy can emit results again when it wrote them after the last checkpoint before a crash. As with plain TCP, a raw TCP sink cannot confirm receipt or durability at the receiver.

### TCP connections

All endpoints require numeric IP addresses. Port zero lets the OS choose a listening port. The sink requires a nonzero port. The addresses `0.0.0.0` and `::` select all interfaces on the source. Pony connects to loopback for these addresses on the sink.

Use `TCPSourceConfig[A].u32_be` for a four-byte big-endian length. For another format, pass a [FramedSourceHandler](fitzroy/framed_source_handler.pony) to `TCPSourceConfig[A].framed`. At launch, Fitzroy calls `header_length()` to get the fixed header size. It must be between 1 byte and 1 MiB inclusive. For each record, `payload_length` receives the complete header and returns the body size. A header error stops the run.

The [decoder](fitzroy/source_handler.pony) receives one complete body, including an empty body for a zero length. A body can contain up to 1 MiB. The [encoder](fitzroy/tcp_sink_encoder.pony) receives a fresh writer and can return up to 64 buffers totaling at most 1 MiB. Empty buffers count toward the limit. A zero-byte result sends no bytes.

For raw sinks, each data connection setup phase has a 30-second deadline. These deadlines start after the optional status listener binds. Each status query has a separate five-second deadline. See [committed output](#committed-output) for receiver deadlines. The worker allows 30 seconds to complete a partial frame, 30 seconds for a pending write and 30 seconds to close the output connection. Time spent waiting for a window sweep while reads are paused does not count toward the partial frame deadline. The worker pauses each input after it reads a complete frame. It resumes that input after it processes the frame and completes all writes for it. During a merge, the other input can still read one frame or time out on a partial frame. After setup, an input can wait indefinitely between frames.

For plain TCP sources, close the sender's write side to end input. (Replay sources end input with `END(last_frame)`.) The receiver must read through the end of the stream and close its connection. The worker reports the number of decoded records on success. A TCP close cannot distinguish every network failure from normal end of input. The count cannot establish receipt at the peer.

A truncated or oversized frame, a decode error, an output limit violation or a data connection timeout stops the run. A status query timeout closes only that query connection. The run also fails if the worker detects a receiver close before it starts closing the output connection. On failure, the worker prints a diagnostic on stderr and sets a nonzero process exit code.

## Build and test

The test harness needs two physical CPU cores, Linux with kernel 5.3 or later and GNU Make. Run these commands from the project root.

```sh
corral fetch
make lint
make test
make test config=debug
```

`make build` compiles the examples, the test runner and fixtures in `build/release/`. Set `config=debug` to use `build/debug/`. Run `make integration` for process tests only. `make test` and `make integration` run tests sequentially. When tests overlap, a child process can keep another test’s socket open.

`make test` includes `make typecheck`. `make typecheck` compiles a valid application and checks the expected compiler errors from [invalid calls](tests/negative/negative.pony).

The longer topology tests, three checkpoint failure tests and the committed pair restart test use seed 42 by default. Set `FITZROY_TEST_SEED` to a decimal U64 without leading zeros to vary the pipelines, checkpoint interval and input words.

The topology tests check every combination of one to three stages from seven operations. In one fixed pipeline, each of the first three stages emits two values per input. Each of the next five emits one. They also use the seed to generate 32 pipelines with four to eight stages. The tests compare the final output with an independent model for direct execution and every possible split. They also check the number of transfers at each split.

The seeded committed pair test checks every record in the receiver snapshot. Both frames in the first interval produce multiple records. The record number continues across frames in an interval. The output number starts at one in each frame. The test also checks an empty interval and repeated words. Only the second frame produces output in the last interval of the first run. It checks the snapshot again after adding two frames on restart and after a restart with no new input.

Daily and manual CI runs repeat these seeded tests with the GitHub run ID as the seed. Copy the seed from the job log to repeat the run locally.

```sh
make config=debug build
export FITZROY_TEST_SEED=42
build/debug/tests --ponymaxthreads=2 --sequential --only=topology/seeded
build/debug/tests --ponymaxthreads=2 --sequential --only=integration/coord/seeded
build/debug/tests --ponymaxthreads=2 --sequential --only=integration/committed-launch/seeded
```

The two-worker replay load test checks every output and checkpoint acknowledgment. It restarts the workers to check the saved counts and starts them again with no new input. Each full interval has 128 frames. The first run ends with three more frames to force a partial checkpoint.

On its first run, the committed load test sends two frames per interval to two workers. The first frame produces three records. The second produces none. The first restart adds two frames and checkpoints each one separately. The second restart adds no input. After each run the test checks every record in the receiver snapshot. It also checks that each worker directory contains exactly `pair.lock`, `pair.epoch` and `pair.current`.

By default, both tests use two full intervals on the first run. Set `FITZROY_LOAD_INTERVALS` to a value from 1 to 1024 in decimal digits without leading zeros. Runs with more than two intervals have a ten-minute deadline.

The [Replay load workflow](.github/workflows/replay-load.yml) runs both tests with 1024 full intervals each in release mode on Mondays. You can also start it manually. To run both tests locally, use these commands.

```sh
make config=release build
FITZROY_LOAD_INTERVALS=1024 build/release/tests --sequential --ponymaxthreads=2 --only=integration/coord/load
FITZROY_LOAD_INTERVALS=1024 build/release/tests --sequential --ponymaxthreads=2 --only=integration/committed-launch/load
```
