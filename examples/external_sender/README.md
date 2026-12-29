# Query a worker

Use `external_sender` to print one JSON reply from a Fitzroy status port. Run `make build` at the repository root. Start [Word Count](../word_count/#count-distinct-words) with `status 0` and keep the sender open. Wait for the receiver to print `red, 1`.

Replace `PORT` with the number on the worker's `status` line.

```sh
build/release/external_sender --json --external 127.0.0.1:PORT --type state-entity-count-query
```

The worker holds two distinct words at stage 2.

```json
{"2":2}
```

To see where the stages run, ask the same worker for its partitions. The short options work in any order.

```sh
build/release/external_sender -t partition-query -j -e 127.0.0.1:PORT
```

With one worker, the reply lists the word counter and the splitter.

```json
{"state_partitions":{"2":{"initializer":["2"]}},"stateless_partitions":{"1":{"initializer":["1"]}}}
```

Use one query name with `--type`.

| Query | Result |
| --- | --- |
| `cluster-status-query` | Processing phase and configured workers. Before startup completes, the reply can contain only `"processing_messages": false`. |
| `source-ids-query` | Source slots on this worker |
| `partition-query` | Step IDs by stage and worker |
| `partition-count-query` | Step counts by stage and worker |
| `stateless-partition-query` | Step IDs for stateless stages |
| `stateless-partition-count-query` | Step counts for stateless stages |
| `state-entity-count-query` | Number of keys per stateful stage |

Use [the worker status protocol](../../#query-cluster-status) to interpret the results. Query each worker separately. A reply describes one worker at the time it handles the query.

The command requires JSON mode and an IPv4 loopback address of `127.0.0.1`. Write the port in decimal from 1 through 65535 without leading zeros. The command allows five seconds to connect and six seconds for the reply. The two-byte reply ID and body together can occupy up to 1 MiB. The command checks the frame, the reply ID and the JSON object syntax. It does not check each field. On a query failure it writes a diagnostic to standard error and exits with status 1.
