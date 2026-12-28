use m = "msgpack"
use pt = "pony_test"

class \nodoc\ iso _TestPairLink is pt.UnitTest
  fun name(): String => "committed/coord/wire/link"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWireInput
    let msg = _RecoverMsg(f.bytes(16), 7, _ActionFresh)
    let done = _PairReconciled(_PairProposal("w", msg))
    let busy = _Join(_PairListenerCodec.encode(_CoordBusy(7, 0))?)
    let reply = _Join(_PairListenerCodec.encode(done)?)
    let peer = _feed(_Join([busy; reply]))
    h.assert_false(peer.failed)
    h.assert_eq[USize](2, peer.messages.size())
    peer.messages(0)? as _CoordBusy
    peer.messages(1)? as _PairReconciled
    for extra in [busy; busy.trim(0, 1)].values() do
      let failed = _feed(_Join([reply; extra]))
      h.assert_true(failed.failed)
      h.assert_eq[USize](0, failed.messages.size())
    end
    let job = _PairContract(_TestDeclaration())?
    let raw = _CoordLinkCodec(job)
    let state = _ListenerDiskState(None, None, None)
    for startup in
      [ as _CoordStartup:
        _CoordHello(state)
        _CoordReady(7)
        _CoordStarted(7)
        _CoordRecover(msg) ].values()
    do
      f.reject(h, _CutExample.unpack(raw.encode(startup)?)?)
    end
    let listener = _PairListenerCodec
    let connector = _PairConnectorCodec
    h.assert_eq[USize](_Wire.limit_v2(), listener.limit())
    h.assert_eq[USize](_Wire.limit_v2(), connector.limit())
    let reader = m.ZeroCopyReader
    let data: _Bytes = [0x97; 2; 1; 3; 4; 5; 6; 7]
    try
      connector.decode(data, reader)?
      h.fail("connector accepted data")
    end
    h.assert_eq[USize](0, reader.size())
    h.assert_true(listener.decode(data, reader)? is _CoordData)
    h.assert_eq[USize](0, reader.size())
    h.assert_false(listener.allow_pipelined(_CoordData))
    let reject = _CoordReject("reason")
    let sent = _TestPairWire.request(reject)? as _CoordReject
    let received = _TestPairWire.reply(reject)? as _CoordReject
    h.assert_eq[String]("reason", sent.reason)
    h.assert_eq[String]("reason", received.reason)
    h.assert_false(listener.allow_pipelined(sent))
    h.assert_false(connector.allow_pipelined(received))
    for request in
      [ as _ToListener:
        _CoordPrepare(7, 1, 3)
        _CoordCommit(7, 1)
        _CoordEnd(7, 1, 3)
        _CoordConfirm(7, 1, 3) ].values()
    do
      let body = _CutExample.unpack(connector.encode(request)?)?
      try
        connector.decode(body, reader)?
        h.fail("connector accepted its own request")
      end
      h.assert_false(listener.allow_pipelined(listener.decode(body, reader)?))
    end
    for response in
      [ as _ToConnector:
        _CoordPrepared(7, 1, f.bytes(32))
        _CoordCommitted(7, 1)
        _CoordDrained(7, 1, 3)
        _CoordCredit(7, 1) ].values()
    do
      let body = _CutExample.unpack(listener.encode(response)?)?
      try
        listener.decode(body, reader)?
        h.fail("listener accepted its own reply")
      end
      let signal = connector.decode(body, reader)?
      h.assert_false(connector.allow_pipelined(signal))
    end
    for n in [as U64: 1; 128; 256; 65536; 0x1_0000_0000; U64.max_value()]
      .values()
    do
      let b = _CoordBusy(n, n - 1)
      let c = _CoordCredit(n, n)
      h.assert_eq[USize](1, listener.encode(b)?.size())
      h.assert_eq[USize](1, connector.encode(b)?.size())
      h.assert_eq[USize](1, listener.encode(c)?.size())
      let l = _TestPairWire.request(b)? as _CoordBusy
      let r = _TestPairWire.reply(b)? as _CoordBusy
      let credit = _TestPairWire.reply(c)? as _CoordCredit
      h.assert_eq[U64](n, l.epoch)
      h.assert_eq[U64](n - 1, l.sequence)
      h.assert_eq[U64](n, r.epoch)
      h.assert_eq[U64](n - 1, r.sequence)
      h.assert_eq[U64](n, credit.epoch)
      h.assert_eq[U64](n, credit.sequence)
    end
    _TestPairWire.request(_CoordBusy(0, 0))?
    for bad in
      [ as _ToConnector:
        _CoordBusy(0, 1)
        _CoordCredit(0, 1)
        _CoordCredit(1, 0) ].values()
    do
      try
        listener.encode(bad)?
        h.fail("accepted invalid heartbeat or credit")
      end
    end

  fun _feed(data: _Bytes): _TestWirePeer[_ToConnector] =>
    let peer: _TestWirePeer[_ToConnector] = _TestWirePeer[_ToConnector]
    let link = _Link[_ToListener, _ToConnector](_PairConnectorCodec, _WatchStub)
    link.receive(recover iso data.clone() end, peer)
    link.finish()
    peer
