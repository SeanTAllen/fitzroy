# Market Spread

Two senders share one table of prices. Orders enter the left input. Quotes enter the right input. The worker rejects an order if it has no quote for that symbol. It also rejects an order if the offer minus the bid reaches 0.05 or 5% of their midpoint. Only rejections reach the receiver.

## Run one order

Run `make build` at the project root. Use three terminals, OpenBSD netcat and Python 3. Start a receiver in the first terminal.

```sh
nc -l 127.0.0.1 9001 </dev/null | od -An -tx1
```

Start the worker in the second terminal.

```sh
build/release/market_spread 9001
```

In the third terminal, replace `LEFT` and `RIGHT` with the ports on the corresponding listening lines. Connect both senders within 30 seconds. Send one order and close the quote input without sending a quote.

```sh
python3 - LEFT RIGHT <<'PY'
import socket, struct, sys
with socket.create_connection(("127.0.0.1", int(sys.argv[1]))) as orders:
    with socket.create_connection(("127.0.0.1", int(sys.argv[2]))) as quotes:
        orders.sendall(struct.pack(">IBBI6s4sdd21s", 53, 1, 2, 258,
                                   b"ID1234", b"  AA", 2, 10,
                                   b"20160902-16:00:16.000"))
PY
```

The worker prints `records 1`. The receiver shows 59 bytes. The first four bytes are `00 00 00 37`, the body length. Both prices from the missing quote are zero. The last eight bytes give the decision time.

## Count symbols

To query the shared table, start the receiver as above and add `status 0` to the worker command.

```sh
build/release/market_spread 9001 status 0
```

The worker prints the status address before the two input addresses. Prepare the sender and query commands before you start the worker. Replace `PORT` with the status port. Run this query after the two listening lines and before you connect the senders.

```sh
build/release/external_sender --json --external 127.0.0.1:PORT --type state-entity-count-query
```

The reply is `{"1":0}`. Stage 1 stores one key per symbol across both inputs. Stage 2 filters the results and holds no keys. To query after an order, keep the order socket open until you finish the query. The [status queries](../../#query-cluster-status) use the same protocol for one or two inputs.

## Use Wallaroo data

Use the Market Spread fixed-width binary files. Each frame starts with a four-byte big-endian body length. Integers and binary64 values use big-endian byte order. Both inputs compare all four symbol bytes, including spaces.

| Body | Fields in wire order |
| --- | --- |
| Order, 53 bytes | Type 1, side 1 or 2, four-byte account, six-byte order ID, symbol, quantity, price, 21-byte time |
| Quote, 42 bytes | Type 2, symbol, 21-byte time, bid, offer |
| Rejection, 55 bytes | Side, account, order ID, symbol, quantity, price, bid, offer, eight-byte Unix time in nanoseconds |

Send initial and later quotes on the same connection. Each side accepts one connection. The worker applies the most recent quote it has processed for the symbol. Sending a quote before an order on different sockets cannot guarantee that the worker processes the quote first. The worker ignores the input timestamps. See [Merge two keyed inputs](../../#merge-two-keyed-inputs) for ordering and limits.
