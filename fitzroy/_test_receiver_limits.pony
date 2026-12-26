use buffered = "buffered"
use pt = "pony_test"

// Force the widest encodings independently of the MessagePack encoder.
primitive \nodoc\ _WideRecovery
  fun header(n: U32, kind: U64, session: U64): buffered.Writer =>
    let out: buffered.Writer = buffered.Writer
    out.u8(0xdd)
    out.u32_be(n)
    uint(out, 1)
    uint(out, kind)
    uint(out, session)
    out

  fun uint(out: buffered.Writer, v: U64) =>
    out.u8(0xcf)
    out.u64_be(v)

  fun bin(out: buffered.Writer, data: _Bytes) =>
    out.u8(0xc6)
    out.u32_be(data.size().u32())
    out.write(data)

  fun hello(id: _Bytes, lineage: _Bytes, stream: _Bytes, schema: _Bytes)
    : _Bytes
  =>
    let out = header(7, 32, U64.max_value())
    bin(out, id)
    bin(out, lineage)
    bin(out, stream)
    bin(out, schema)
    _Join(out.done())

  fun receipt(r: _LedgerReceipt): _Bytes =>
    let out: buffered.Writer = buffered.Writer
    out.u8(0xdd)
    out.u32_be(7)
    uint(out, r.epoch)
    uint(out, r.cp_id)
    uint(out, r.base)
    bin(out, r.previous)
    uint(out, r.position)
    uint(out, r.count)
    bin(out, r.digest)
    _Join(out.done())

  fun report(session: U64, head: _Bytes, kind: U64, next: _Bytes): _Bytes =>
    let out = header(7, 33, session)
    uint(out, U64.max_value())
    out.write(head)
    uint(out, kind)
    out.write(next)
    _Join(out.done())

class \nodoc\ iso _TestReceiverLimits is pt.UnitTest
  fun name(): String => "ledger/wire/limits"

  fun apply(h: pt.TestHelper) ? =>
    let f = _LedgerFixture
    let w = _WideRecovery
    let max = U64.max_value()
    let id: _Bytes = recover val Array[U8].init(0, 15) .> push(1) end
    let lineage = f.bytes(3, 16)
    let stream = f.bytes(255, 1_048_576)
    let schema = f.bytes(0, 1_048_576)
    let hello = w.hello(id, lineage, stream, schema)
    let limits = _ReceiverProtocol
    h.assert_eq[USize](2_097_236, hello.size())
    let wire = _ReceiverWire.open(_limit(h, limits.hello(), hello)?)?
    let b = wire.binding
    h.assert_eq[U64](max, wire.session)
    h.assert_array_eq[U8](id, b.receiver)
    h.assert_array_eq[U8](lineage, b.lineage)
    h.assert_true(String.from_array(stream) == b.stream)
    h.assert_true(String.from_array(schema) == b.schema)
    let encoded = _Join(wire.hello()?)
    let parser = _Frames(limits.hello())
    parser.append(encoded)
    let decoded = _ReceiverWire.open(parser.next() as _Bytes)?
    h.assert_true(b.matches(decoded.binding))
    h.assert_true(parser.empty())
    let tiny = w.hello(id, lineage, [0], [255])
    let both = _ReceiverWire.open(tiny)?.binding
    h.assert_array_eq[U8]([0], both.stream.array())
    h.assert_array_eq[U8]([255], both.schema.array())
    _bad_names(h, id, lineage)
    h.assert_error({()? => _ReceiverWire(b, 0)? })

    let head = f.first(b, max - 2)
    let next = f.second(b, max - 1 where pos = max, count = max / 28)
    let raw = w.receipt(next)
    let proof = _Join([_Join(w.header(4, 35, max).done()); raw])
    h.assert_eq[USize](156, proof.size())
    let decision = wire.decision(_limit(h, limits.decision(), proof)?)?
    _LedgerFixture.check(h, next, decision.receipt as _LedgerReceipt)
    let state = w.report(max, w.receipt(head), 1, raw)
    h.assert_eq[USize](298, state.size())
    let msg = wire.reply(_limit(h, limits.reply(), state)?)? as _ReceiverState
    h.assert_eq[U64](max, msg.quota)
    _CheckManifest.check(h, b, max, head, _LedgerPrepared(next), msg.state)?

  fun _limit(h: pt.TestHelper, limit: USize, bytes: _Bytes): _Bytes ? =>
    h.assert_eq[USize](limit, bytes.size())
    h.assert_error({()? => _ReceiverInput(bytes, limit - 1)? })
    let frames = _Frames(limit)
    frames.append(_prefix(limit))
    h.assert_true(frames.next() is None)
    h.assert_false(frames.empty())
    frames.append(bytes)
    let body = frames.next() as _Bytes
    h.assert_true(frames.empty())
    frames.append(_prefix(limit + 1))
    h.assert_true(frames.next() is _Oversized)
    body

  fun _prefix(n: USize): _Bytes =>
    let out: buffered.Writer = buffered.Writer
    out.u32_be(n.u32())
    _Join(out.done())

  fun _bad_names(h: pt.TestHelper, id: _Bytes, lineage: _Bytes) =>
    let f = _LedgerFixture
    let w = _WideRecovery
    let small: _Bytes = [0; 255]
    for bad in [f.bytes(0, 16); f.bytes(1, 15); f.bytes(1, 17)].values() do
      h.assert_error(
        {()? => _ReceiverWire.open(w.hello(bad, id, small, small))? })
      h.assert_error(
        {()? => _ReceiverWire.open(w.hello(id, bad, small, small))? })
    end
    for name' in [f.bytes(1, 0); f.bytes(1, 1_048_577)].values() do
      let first = w.hello(id, lineage, name', small)
      let last = w.hello(id, lineage, small, name')
      h.assert_error({()? => _ReceiverWire.open(first)? })
      h.assert_error({()? => _ReceiverWire.open(last)? })
    end
