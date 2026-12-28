use m = "msgpack"
use pt = "pony_test"

primitive \nodoc\ _TestPairWire
  fun request(control: _ToListener): _ToListener ? =>
    let chunks = _PairConnectorCodec.encode(control)?
    let data = _CutExample.unpack(chunks)?
    _PairListenerCodec.decode(data, m.ZeroCopyReader)? as _ToListener

  fun reply(control: _ToConnector): _ToConnector ? =>
    let chunks = _PairListenerCodec.encode(control)?
    let data = _CutExample.unpack(chunks)?
    _PairConnectorCodec.decode(data, m.ZeroCopyReader)?

  fun transfer(chunks: Array[ByteSeq] val, busy: _CoordBusy): _Bytes ? =>
    let bytes = _Join(_PairConnectorCodec.encode(busy)?)
    let packet = recover iso bytes.clone() end
    let frame = _Join(chunks)
    packet.copy_from(frame, 0, bytes.size(), frame.size())
    let peer: _TestWirePeer[_ListenerMessage] = _TestWirePeer[_ListenerMessage]
    let link =
      _Link[_ToConnector, _ListenerMessage](_PairListenerCodec, _WatchStub)
    link.receive(consume packet, peer)
    if (not link.finish()) or peer.failed then error end
    peer.messages(0)? as _CoordBusy
    if (peer.messages.size() != 2) or (peer.messages(1)? isnt _CoordData) then
      error
    end
    peer.body as _Bytes

class \nodoc\ _TestWirePeer[M: Any val] is _Peer[M]
  embed messages: Array[M] = Array[M]
  var failed: Bool = false
  var body: (_Bytes | None) = None

  fun readable(): Bool => true
  fun defer_drain(): Bool => false
  fun ref sent() => None
  fun ref fail(reason: String) => failed = true

  fun ref received(message: M, bytes: _Bytes) =>
    messages.push(message)
    body = bytes

primitive \nodoc\ _TestWireInput
  fun bytes(n: USize, b: U8 = 42): _Bytes =>
    recover val Array[U8].init(b, n) end

  fun change(data: _Bytes, i: USize, b: U8): _Bytes ? =>
    let copy = data.clone()
    copy(i)? = b
    consume copy

  fun reject(h: pt.TestHelper, data: _Bytes) =>
    let reader = m.ZeroCopyReader
    try
      _PairConnectorCodec.decode(data, reader)?
      h.fail("connector accepted invalid message")
    end
    h.assert_eq[USize](0, reader.size())
    try
      _PairListenerCodec.decode(data, reader)?
      h.fail("listener accepted invalid message")
    end
    h.assert_eq[USize](0, reader.size())

  fun startup(h: pt.TestHelper, data: _Bytes, kind: U8) ? =>
    let reader = m.ZeroCopyReader
    h.assert_eq[U8](kind, data(2)?)
    let raw = _CoordLinkCodec(_PairContract(_TestDeclaration())?)
    try
      raw.decode(data, reader)?
      h.fail("accepted committed startup as raw")
    end
    let connector = (kind == 16) or (kind == 18) or (kind == 20)
    try
      if connector then
        _PairListenerCodec.decode(data, reader)?
      else
        _PairConnectorCodec.decode(data, reader)?
      end
      h.fail("accepted startup in wrong direction")
    end
    for i in data.keys() do reject(h, data.trim(0, i)) end
    reject(h, _Join([data; [as U8: 0]]))
    reject(h, change(data, 0, data(0)? + 1)?)
    reject(h, change(data, 1, 1)?)
    reject(h, change(data, 2, 21)?)
    h.assert_eq[USize](0, reader.size())
    if connector then
      let c = _PairConnectorCodec.decode(data, reader)?
      match (kind, c)
      | (16, let _: _PairSummary)
      | (18, let _: _PairReady)
      | (20, let _: _PairReconciled) => None
      else error
      end
      h.assert_false(_PairConnectorCodec.allow_pipelined(c))
    else
      let l = _PairListenerCodec.decode(data, reader)?
      match (kind, l)
      | (17, let _: _PairProposal)
      | (19, let _: _PairAuthorization) => None
      else error
      end
      h.assert_false(_PairListenerCodec.allow_pipelined(l))
    end
    h.assert_eq[USize](0, reader.size())

class \nodoc\ iso _TestWireSummary is pt.UnitTest
  fun name(): String => "committed/coord/wire/summary"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWireInput
    let cid = f.bytes(16)
    let a = _claim(2, 5, 3, 11)
    let b = _claim(3, 9, 4, 12)
    let data = _valid(h, _PairSummary("w", cid, 6, false, a, b))?
    f.startup(h, data, 16)?
    for epoch in [as U64: 256; 65535; 65536].values() do
      _valid(h, _PairSummary("w", cid, epoch, false, a, b))?
    end
    let big: U64 = 0x1_0102_0304
    let current = _claim(big, big + 9, big + 1, 23)
    let prepared = _claim(big + 1, big + 20, big + 3, 45)
    _valid(h, _PairSummary("w", cid, big + 5, false, current, prepared))?
    _valid(h, _PairSummary("w", cid, 0, false, None, None))?
    _valid(h, _PairSummary("w", cid, 6, true, a, None))?
    _valid(h, _PairSummary("w", cid, 6, false, None, _claim(1, 2, 6, 7)))?
    _valid(h, _PairSummary("w", cid, 6, false, a, _claim(3, 6, 3, 8)))?
    let max = _Limits.description()
    let limit = String.from_array(f.bytes(max))
    _valid(h, _PairSummary(limit, cid, 1, false, None, None))?
    for wire in [""; limit + "x"].values() do
      _invalid(h, _PairSummary(wire, cid, 1, false, None, None))?
    end
    for cluster in [f.bytes(15); f.bytes(17); f.bytes(16, 0)].values() do
      _invalid(h, _PairSummary("w", cluster, 0, false, None, None))?
    end
    _invalid(h, _PairSummary("w", cid, 0, true, None, None))?
    _invalid(h, _PairSummary("w", cid, 0, false, a, None))?
    _invalid(h, _PairSummary("w", cid, 6, true, a, b))?
    _invalid(h, _PairSummary("w", cid, 6, false, None, a))?
    _invalid(h, _PairSummary("w", cid, 2, false, a, None))?
    _invalid(h, _PairSummary("w", cid, 3, false, a, b))?
    _invalid(h, _PairSummary("w", cid, 6, false, _claim(2, 1, 2, 9), None))?
    for bad in
      [ _claim(4, 8, 4, 9)
        _claim(3, 5, 4, 9)
        _claim(3, 8, 2, 9)
        _claim(3, 8, 4, 9, 31)
        _claim(3, 8, 4, 9, 33) ].values()
    do
      _invalid(h, _PairSummary("w", cid, 6, false, a, bad))?
    end
    f.reject(h, f.change(data, 25, 0xc0)?)
    f.reject(h, f.change(data, 26, 0x93)?)

  fun _claim(cp: U64, pos: U64, ep: U64, b: U8, n: USize = 32): _PairClaim =>
    _PairClaim(
      _ImageMeta(cp, pos, ep, _DigestBytes.zero()), _TestWireInput.bytes(n, b))

  fun _raw(s: _PairSummary): _Bytes =>
    let p = _RawPack
    p.push(0x98)
    p.uint(2)
    p.uint(16)
    p.bin(s.wire.array())
    p.bin(s.cluster)
    p.uint(s.epoch)
    p.push(if s.pending then 0xc3 else 0xc2 end)
    for claim in [s.current; s.prepared].values() do
      match \exhaustive\ claim
      | None => p.push(0xc0)
      | let c: _PairClaim =>
        p.push(0x94)
        p.uint(c.meta.cp_id)
        p.uint(c.meta.position)
        p.uint(c.meta.commit_epoch)
        p.bin(c.digest)
      end
    end
    p.done()

  fun _invalid(h: pt.TestHelper, s: _PairSummary) ? =>
    try
      _PairListenerCodec.encode(s)?
    else
      _TestWireInput.reject(h, _raw(s))
      return
    end
    h.fail("encoded invalid summary")
    error

  fun _valid(h: pt.TestHelper, s: _PairSummary): _Bytes ? =>
    let data = _CutExample.unpack(_PairListenerCodec.encode(s)?)?
    h.assert_array_eq[U8](_raw(s), data)
    let actual = _PairConnectorCodec.decode(data, m.ZeroCopyReader)?
      as _PairSummary
    h.assert_eq[String](s.wire, actual.wire)
    h.assert_array_eq[U8](s.cluster, actual.cluster)
    h.assert_eq[U64](s.epoch, actual.epoch)
    h.assert_eq[Bool](s.pending, actual.pending)
    _same(h, s.current, actual.current)?
    _same(h, s.prepared, actual.prepared)?
    data

  fun _same(h: pt.TestHelper, a: (_PairClaim | None), b: (_PairClaim | None))
    ?
  =>
    match (a, b)
    | (None, None) => None
    | (let x: _PairClaim, let y: _PairClaim) =>
      h.assert_eq[U64](x.meta.cp_id, y.meta.cp_id)
      h.assert_eq[U64](x.meta.position, y.meta.position)
      h.assert_eq[U64](x.meta.commit_epoch, y.meta.commit_epoch)
      h.assert_array_eq[U8](_DigestBytes.zero(), y.meta.peer_digest)
      h.assert_array_eq[U8](x.digest, y.digest)
    else error
    end
