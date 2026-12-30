# Examples

Each directory contains a Pony program. Start with passthrough, then try a custom header, filtering, keyed state, multiple sinks, rekeying, local aggregation, keyed windows, two keyed inputs, a computation with multiple outputs and finally checkpointing with the replay sender.

## [passthrough](passthrough/)

Reads length-prefixed records from a sender and forwards the bodies in order to a separate TCP receiver. It connects a `TCPSourceConfig.u32_be` source to a `TCPSinkConfig` sink with `Pipeline.to_sink`. Empty records contribute to the count even though they produce no bytes. Start here if you're new to the library.

## [short_frames](short_frames/)

Uses `TCPSourceConfig.framed` with a `FramedSourceHandler` to read a marker and a one-byte length. The receiver gets a newline after each body. An empty body produces a blank line.

## [multi_worker_forwarding](multi_worker_forwarding/)

Forwards each binary body through an identity stage and writes four zero bytes after it. Use `WorkerConfig` to split the source and sink across two processes. Add `status 0` to query each worker for cluster status, source IDs and partition assignments while it runs. Fitzroy supplies the worker codec for `Array[U8] val`.

## [multi_partition_detector](multi_partition_detector/)

Checks a separate sequence for each key and includes the last four numbers in each output frame. Use `key_by` with a `StateComputation` to detect gaps and duplicates. Run locally or on two workers with a codec for each reading type. Add checkpoint arguments to restore the histories on restart.

## [alerts_stateless](alerts_stateless/)

Uses `Pipeline.to` to filter amounts. The computation returns an empty iterator for an amount between −1000 and 1000 inclusive. Each other amount produces one alert. The worker counts every input frame.

## [alphabet](alphabet/)

Keeps a running total for each lowercase ASCII letter. Use this example to see how `key_by` selects state and how `to` changes the pipeline's output type from `Votes` to `LetterTotal`. The example registers a worker codec for each type.

## [two_sinks](two_sinks/)

Uses `local_key_by` to count votes for each letter and `Fitzroy.to_sinks` to send each total to two TCP receivers. One gets text and the other gets fixed-size binary records. Use one worker or split the computation and the encoders across two workers.

## [alerts_stateful](alerts_stateful/)

Changes the key between two state computations on one worker. The first `key_by` groups transactions by user and account. The second groups them by user. Each output shows both running totals.

## [alerts_local_aggregations](alerts_local_aggregations/)

Groups transactions into pairs per user with `local_key_by`. A filter on the source worker emits one update per complete pair. The sink worker counts transactions in complete pairs for each user. Pass `all` to pair transactions across users with `local_collect` and count them with `collect`.

## [local_totals](local_totals/)

Each of two workers keeps a subtotal per user for its own TCP source. Both branches use `collect` before `merge` to add each payment to a shared total. The optional `units` mode splits each left payment into unit amounts before the merge. Use `status` to count the users on each worker and check the shared total’s key count.

## [alerts_windowed](alerts_windowed/)

Totals five seconds of transactions per user and drops late transactions by default. Use `fire` or `oldest` for late transactions, `sliding` to show the window end, `count` to group up to four transactions or `ephemeral` to expire keys. Use `checkpoint` to save totals with a `StateCodec`, or `init` and `run` to commit alerts with an optional checkpoint interval. Add `status PORT` to a worker command to [count users](alerts_windowed/#count-users).

## [market_spread](market_spread/)

Uses `KeyedPipeline.merge` to check orders against quotes for the same symbol. Two TCP senders share one table of prices. A stateless stage sends only rejected orders to the receiver. Use `status` to count symbols in the shared table.

## [external_sender](external_sender/)

Queries the loopback status port of one worker and prints a JSON object. Use Wallaroo’s `--type state-entity-count-query` to count the keys at each stateful stage. You can also check cluster status, source IDs and stage assignments.

## [word_count](word_count/)

Splits frames into words with `Pipeline.to` and counts each word by key. Run on one or two workers with plain TCP or checkpoints. Add `status 0` to count distinct words on the worker that holds the counters. For a single worker with checkpoints, use `verify` to check a stopped copy or `archive` to publish a copy on a backup host.

## [replay_sender](replay_sender/)

Sends lines or length-prefixed frames from a file to a recoverable Fitzroy worker using the MessagePack replay protocol v1. Pair it with `word_count` in `checkpoint` mode to test `RESUME`, `DATA`, `CHECKPOINTED`, `END` and crash recovery.

## [receiver](receiver/)

Uses `Fitzroy.run_receiver` to initialize an output ledger, serve one session or read a snapshot. The walkthrough saves the ledger ID and prints the initial snapshot. Use the server with `committed_word_count` or another worker that uses the commit protocol. The snapshot guide shows how to identify results from `END`.

## [committed_word_count](committed_word_count/)

Uses `Fitzroy.to_committed_sink` with the Word Count stages and codecs. Run a single worker with `Fitzroy.build_committed_application` or split the pipeline across two workers with `Fitzroy.build_committed_pair`. Add `status 0` on any worker to count its restored keys before the sender connects. Restart and verify the saved counts in the receiver ledger.
