use files = "files"
use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestPairTCP is pt.UnitTest
  let _fault: Bool
  let _cancel: (_CoordRole | None)

  new iso create(fault: Bool) =>
    _fault = fault
    _cancel = None

  new iso cancel(role: _CoordRole) =>
    _fault = false
    _cancel = role

  fun name(): String =>
    match _cancel
    | _CoordConnectorRole => "pair/tcp/cancel-connector"
    | _CoordListenerRole => "pair/tcp/cancel-listener"
    else
      if _fault then "pair/tcp/promote" else "pair/tcp/restart" end
    end

  fun apply(h: pt.TestHelper) ? =>
    let paths = _TCPPaths(h)?
    h.long_test(time.Nanos.from_seconds(45))
    h.dispose_when_done(_TCPRun(h, paths, 0, _fault, _cancel))

class \nodoc\ val _TCPPaths
  let left: files.FilePath
  let right: files.FilePath
  let ledger: files.FilePath
  let cluster: _Bytes

  new val create(h: pt.TestHelper) ? =>
    left = _ReceiverFixture.root(h)?
    right = _ReceiverFixture.root(h)?
    ledger = _ReceiverFixture.root(h)?
    _LedgerStorage.init(ledger, _ReceiverFixture.gen()) as _Bytes
    let c = _PairContract.identity(_CutExample(), _CoordConnectorRole, 3)?
    let l = _PairContract.identity(_CutExample(), _CoordListenerRole, 3)?
    cluster = _PairStorage.init_connector(left, c) as _Bytes
    _PairStorage.init_listener(right, l, cluster) as _Bytes

  fun receipt(): _LedgerReceipt ? =>
    let lock =
      _LedgerStorage.load(ledger, _ReceiverFixture.id()) as _LockedLedger
    lock.dispose()
    (lock.manifest as _LedgerState).head as _LedgerReceipt

  fun check(h: pt.TestHelper, pos: U64) ? =>
    let io = _SnapshotProbe
    let snap = _LedgerSnapshot(ledger, io)
    let read = _PullSnapshot(h, snap, io)
    try
      h.assert_eq[U64](pos, (read() as _SnapshotHeader).position)
      if pos >= 2 then
        _interval(h, read, 1, 2, [""; ""; "\x00z=1"])?
      end
      if pos >= 3 then _interval(h, read, 2, 3, [])? end
      if pos >= 4 then _interval(h, read, 3, 4, ["\x00x=3"])? end
      h.assert_true(read() is _SnapshotEnd)
      read.retired()
    else
      snap.dispose()
      error
    end

  fun _interval(
    h: pt.TestHelper,
    read: _PullSnapshot,
    cp: U64,
    pos: U64,
    records: Array[String] val)
    ?
  =>
    let start = read() as _SnapshotInterval
    h.assert_eq[U64](cp, start.cp_id)
    h.assert_eq[U64](pos, start.position)
    h.assert_eq[U64](records.size().u64(), start.count)
    for (i, expected) in records.pairs() do
      let r = read() as _ProvisionalRecord
      h.assert_eq[U64](pos, r.frame)
      h.assert_eq[U64](i.u64() + 1, r.sequence)
      h.assert_eq[U64](i.u64() + 1, r.ordinal)
      h.assert_array_eq[U8](expected.array(), r.payload)
    end

actor \nodoc\ _TCPRun is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver
    & _PairObserver & _ReceiverObserver)
  let _h: pt.TestHelper
  let _paths: _TCPPaths
  let _from: U64
  let _fault: Bool
  let _cancel: (_CoordRole | None)
  let _prior: (_LedgerReceipt | None)
  let _receiver: _ServeReceiver
  var _worker: (_PairLaunch | None) = None
  var _peer: (_PairLaunch | None) = None
  var _spec: (_CommittedCoordSpec | None) = None
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _frames: _Frames = _Frames(_ReplayWire.limit())
  embed _acks: Array[U64] = Array[U64]
  var _ready: Bool = false
  var _resumed: Bool = false
  var _closed: Bool = false
  var _left: Bool = false
  var _right: Bool = false
  var _received: Bool = false
  var _done: Bool = false

  new create(
    h: pt.TestHelper,
    paths: _TCPPaths,
    pos: U64,
    fault: Bool = false,
    cancel: (_CoordRole | None) = None,
    prior: (_LedgerReceipt | None) = None)
  =>
    _h = h
    _paths = paths
    _from = pos
    _fault = fault
    _cancel = cancel
    _prior = prior
    let ops = if fault then recover iso _LedgerTrace("promote") end end
    _receiver =
      _ServeReceiver(
        net.TCPListenAuth(h.env.root),
        paths.ledger,
        _ReceiverFixture.id(),
        0,
        4096,
        this,
        consume ops)

  be listening(port: U16) =>
    if _done then return end
    try
      let every: U64 = if _from >= 3 then 1 else 2 end
      let app = _CutExample()
      _spec =
        _PairContract(
          app, _CoordConnectorRole, 3 where every = every, port = port)?
      let spec =
        _PairContract(
          app, _CoordListenerRole, 3 where every = every, port = port)?
      _peer =
        _PairLaunch.listen(
          _h.env.root, _paths.right, spec, _paths.cluster, 0, this)
    else _fail("could not construct worker specs")
    end

  be peer_listening(port: U16) =>
    if _done then return end
    try
      let spec = _spec as _CommittedCoordSpec
      _worker =
        _PairLaunch.connect(
          _h.env.root, _paths.left, spec, _paths.cluster, port, this)
    else _fail("missing connector spec")
    end

  be sender_listening(port: U16) =>
    if _done then return end
    if _cancel isnt None then
      _h.assert_false(_closed)
      _closed = true
      try
        let who = if _cancel is _CoordConnectorRole then _worker else _peer end
        (who as _PairLaunch).dispose()
      else _fail("worker missing at cancellation")
      end
      return
    end
    let auth = net.TCPConnectAuth(_h.env.root)
    _socket =
      net.TCPConnection.client(auth, "127.0.0.1", port.string(), "", this, this)

  be sender_ready() =>
    _h.assert_false(_ready)
    _ready = true

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _fail("sender connection failed")

  fun ref _on_connected() => None

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _frames.receive(consume data)
    try
      while true do
        match _frames.next()
        | None => break
        | let bytes: _Bytes => _reply(bytes)?
        else error
        end
      end
    else _fail("invalid sender exchange")
    end
    net.KeepReading

  fun ref _reply(bytes: _Bytes) ? =>
    if not _resumed then
      (let pos, let stream) = _ReplayTestMsg.decode_resume(bytes)?
      _h.assert_eq[U64](_from, pos)
      _h.assert_eq[String]("s", stream)
      _resumed = true
      _paths.check(_h, _from)?
      let batch = recover iso Array[ByteSeq] end
      let last: U64 = if _from < 3 then 3 else 4 end
      var i = _from
      while i < last do
        let body = _CutExample.inputs()(i.usize())?
        i = i + 1
        batch.push(_ReplayTestMsg.framed_data(i, body.array())?)
      end
      if _from != 3 then batch.push(_ReplayTestMsg.framed_end(last)) end
      let write: Array[ByteSeq] val = consume batch
      if _socket.send(write) isnt net.SendAccepted then error end
    else
      _acks.push(_ReplayTestMsg.decode_checkpointed(bytes)?)
      if _from == 3 then
        if _socket.send(_ReplayTestMsg.framed_end(4)) isnt net.SendAccepted then
          error
        end
      end
    end

  fun ref _on_closed() =>
    _h.assert_true(_resumed and _frames.empty())
    let expected: Array[U64] val =
      if _fault or (_from == 4) then []
      elseif _from == 0 then [2; 3]
      elseif _from == 2 then [3]
      else [4]
      end
    _h.assert_array_eq[U64](expected, _acks)
    _closed = true
    _join()

  be worker_finished(role: _CoordRole, result: _PairResult) =>
    match \exhaustive\ result
    | let err: String =>
      if _cancel isnt None then
        let reason =
          if _cancel is role then "peer / cancelled"
          else "peer / connection lost"
          end
        _h.assert_eq[String](reason, err)
      elseif not _fault then _fail(err)
      end
    | let count: U64 =>
      _h.assert_true((not _fault) and (_cancel is None))
      _h.assert_eq[U64](if _from < 3 then 3 else 4 end, count)
    end
    if role is _CoordConnectorRole then
      _h.assert_false(_left)
      _left = true
    else
      _h.assert_false(_right)
      _right = true
    end
    _join()

  be finished(result: _ReceiverResult) =>
    _h.assert_false(_received)
    match \exhaustive\ result
    | _ReceiverConfirmed =>
      _h.assert_true((not _fault) and (_cancel is None))
    | let f: _ReceiverFailure =>
      if _fault then
        _h.assert_eq[String](
          "receiver / commit / checkpoint 1 / " +
            "receiver / promote / 1 / rename failed",
          f.detail)
      else _fail(f.detail)
      end
    | let err: String =>
      if _cancel isnt None then
        _h.assert_eq[String]("receiver / connection lost", err)
      else _fail(err)
      end
    end
    _received = true
    _join()

  fun ref _join() =>
    if _done or not (_closed and _left and _right and _received) then return end
    _done = true
    _h.assert_eq[Bool](_cancel is None, _ready)
    try
      if _cancel isnt None then
        _paths.check(_h, 0)?
        _h.dispose_when_done(_TCPRun(_h, _paths, 0))
      elseif _fault then
        _paths.check(_h, 0)?
        _h.dispose_when_done(_TCPRun(_h, _paths, 2))
      elseif _from < 3 then
        _paths.check(_h, 3)?
        _h.dispose_when_done(_TCPRun(_h, _paths, 3))
      elseif _from == 3 then
        _paths.check(_h, 4)?
        _h.dispose_when_done(
          _TCPRun(_h, _paths, 4 where prior = _paths.receipt()?))
      else
        _paths.check(_h, 4)?
        _h.assert_true(_paths.receipt()?.matches(_prior as _LedgerReceipt))
        _h.complete(true)
      end
    else
      _h.fail("unexpected committed ledger")
      _h.complete(false)
    end

  fun ref _fail(reason: String) =>
    if _done then return end
    _h.fail(reason)
    _h.complete(false)
    _stop()

  be dispose() => _stop()

  fun ref _stop() =>
    if _done then return end
    _done = true
    match _worker
    | let worker: _PairLaunch => worker.dispose()
    end
    match _peer
    | let peer: _PairLaunch => peer.dispose()
    end
    _receiver.dispose()
    if _cancel is None then _socket.hard_close() end
