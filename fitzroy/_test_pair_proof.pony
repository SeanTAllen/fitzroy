use m = "msgpack"
use pt = "pony_test"

class \nodoc\ iso _TestPairProof is pt.UnitTest
  fun name(): String => "committed/coord/wire/proof"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWireInput
    let cid = f.bytes(16)
    let digest = f.bytes(32, 9)
    let base = _PairProposal("w", _RecoverMsg(cid, 7, _ActionFresh))
    let fresh = _proof(h, base)?
    h.assert_array_eq[U8](
      _raw("w", 7, cid, 1, None), _CutExample.unpack(fresh)?)
    let discard = _RecoverMsg(cid, 7, _ActionDiscardPreparedAndFresh)
    _proof(h, _PairProposal("w", discard))?
    for cp in [as U64: 1; 2; 0x1_0000_0100; U64.max_value() - 1].values() do
      for pos in [cp; cp + 1].values() do
        let ep = U64.max_value()
        for action in
          [ as _RecoveryAction:
            _ActionRestoreCurrent(cp, pos, ep - 2, digest)
            _ActionDiscardPreparedAndRestoreCurrent(cp, pos, ep - 2, digest)
            _ActionRollForwardPrepared(cp, pos, ep - 2, digest) ].values()
        do
          _proof(h, _PairProposal("other", _RecoverMsg(cid, ep, action)))?
        end
      end
    end
    let target = _ActionRollForwardPrepared(2, 5, 4, digest)
    let proposal = _PairProposal("w", _RecoverMsg(cid, 7, target))
    let expected = _raw("w", 7, cid, 5, (2, 5, 4, digest))
    let chunks = _proof(h, proposal)?
    h.assert_array_eq[U8](expected, _CutExample.unpack(chunks)?)
    for kind in [as U8: 17; 18; 19; 20].values() do
      f.startup(h, f.change(expected, 2, kind)?, kind)?
    end
    f.reject(h, f.change(expected, 6, 0x95)?)
    f.reject(h, f.change(expected, 6, 0x98)?)
    f.reject(h, f.change(expected, 7, 1)?)
    f.reject(h, f.change(expected, 8, 11)?)
    f.reject(h, f.change(expected, 28, 1)?)
    let other = f.bytes(32)
    let changed_digest = _ActionRollForwardPrepared(2, 5, 4, other)
    for changed in
      [ _PairProposal("W", proposal.recover_msg)
        _PairProposal("w", _RecoverMsg(cid, 8, target))
        _PairProposal("w", _RecoverMsg(f.bytes(16, 8), 7, target))
        _PairProposal("w", _RecoverMsg(cid, 7, changed_digest)) ]
        .values()
    do
      let reply = _TestPairWire.reply(_PairReconciled(changed))?
      h.assert_false(proposal.matches((reply as _PairReconciled).proposal))
    end
    let max = String.from_array(f.bytes(_Limits.description()))
    _proof(h, _PairProposal(max, base.recover_msg))?
    for wire in [""; max + "x"].values() do
      let p = _PairProposal(wire, base.recover_msg)
      _bad(h, p, _raw(wire, 7, cid, 1, None))?
    end
    for bad in [f.bytes(15); f.bytes(17); f.bytes(16, 0)].values() do
      let p = _PairProposal("w", _RecoverMsg(bad, 7, _ActionFresh))
      _bad(h, p, _raw("w", 7, bad, 1, None))?
    end
    for (pos, ep, dig) in
      [ as (U64, U64, _Bytes):
        (1, 4, digest)
        (5, 7, digest)
        (5, 4, f.bytes(31))
        (5, 4, f.bytes(33)) ].values()
    do
      let action = _ActionRestoreCurrent(2, pos, ep, dig)
      let p = _PairProposal("w", _RecoverMsg(cid, 7, action))
      _bad(h, p, _raw("w", 7, cid, 3, (2, pos, ep, dig)))?
      if pos == 1 then
        let raw = _CoordLinkCodec(_PairContract(_TestDeclaration())?)
        let parts = raw.encode(_CoordRecover(p.recover_msg))?
        let body = _CutExample.unpack(parts)?
        raw.decode(body, m.ZeroCopyReader)? as _CoordRecover
      end
    end

  fun _proof(h: pt.TestHelper, p: _PairProposal): Array[ByteSeq] val ? =>
    let request = _TestPairWire.request(p)? as _PairProposal
    let ready = _TestPairWire.reply(_PairReady(p))? as _PairReady
    let auth = _TestPairWire.request(_PairAuthorization(p))?
      as _PairAuthorization
    let done = _TestPairWire.reply(_PairReconciled(p))? as _PairReconciled
    h.assert_true(p.matches(request))
    h.assert_true(p.matches(ready.accepted))
    h.assert_true(p.matches(auth.proposal))
    h.assert_true(p.matches(done.proposal))
    _PairConnectorCodec.encode(p)?

  fun _bad(h: pt.TestHelper, p: _PairProposal, data: _Bytes) ? =>
    _TestWireInput.reject(h, data)
    try _PairConnectorCodec.encode(p)? else return end
    h.fail("encoded invalid recovery proposal")
    error

  fun _raw(
    wire: String,
    ep: U64,
    cid: _Bytes,
    kind: U64,
    target: ((U64, U64, U64, _Bytes) | None))
    : _Bytes
  =>
    let p = _RawPack
    p.push(0x94)
    p.uint(2)
    p.uint(17)
    p.bin(wire.array())
    p.push(if target is None then 0x95 else 0x99 end)
    p.uint(2)
    p.uint(10)
    p.bin(cid)
    p.uint(ep)
    p.uint(kind)
    match target
    | (let cp: U64, let pos: U64, let epoch: U64, let dig: _Bytes) =>
      p.uint(cp)
      p.uint(pos)
      p.uint(epoch)
      p.bin(dig)
    end
    p.done()
