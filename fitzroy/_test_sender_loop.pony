use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestSenderLoop is pt.UnitTest
  let _cancel: Bool

  new iso create(cancel: Bool) => _cancel = cancel

  fun name(): String =>
    if _cancel then "replay/paired/cancel-bound"
    else "replay/paired/loopback"
    end

  fun apply(h: pt.TestHelper) =>
    h.long_test(time.Nanos.from_seconds(10))
    h.dispose_when_done(_SenderLoop(h, _cancel))

actor \nodoc\ _SenderLoop is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver
    & _InputObserver & _SenderAddress)
  let _h: pt.TestHelper
  let _cancel: Bool
  let _start: _InputTurn = _InputTurn(7)
  let _record: _InputTurn = _InputTurn(8)
  let _commit: _InputTurn = _InputTurn(8)
  let _source: _ReplaySource
  embed _target: _SourceTarget
  embed _frames: _Frames = _Frames(_ReplayWire.limit())
  var _socket: net.TCPConnection = net.TCPConnection.none()
  var _bound: Bool = false
  var _ready: Bool = false
  var _submitted: Bool = false
  var _saved: Bool = false
  var _resumed: Bool = false
  var _acked: Bool = false
  var _closed: Bool = false
  var _settled: Bool = false

  new create(h: pt.TestHelper, cancel: Bool) =>
    _h = h
    _cancel = cancel
    let bind = _SenderBind(net.TCPListenAuth(h.env.root), "127.0.0.1", 0, this)
    _source = _ReplaySource.paired(this, "s", 1, _start, bind)
    _target = _SourceTarget(_source, _start)
    h.dispose_when_done(_source)

  be input_listening(source: _ReplaySource, port: U16) =>
    _h.assert_true(source is _source)
    _h.assert_false(_bound)
    _h.assert_true(port > 0)
    _bound = true
    if _cancel then
      _target.cancel()
      _target.cancel()
    else
      let auth = net.TCPConnectAuth(_h.env.root)
      _socket =
        net.TCPConnection.client(
          auth, "127.0.0.1", port.string(), "", this, this)
    end

  be input_ready(source: _ReplaySource) =>
    _h.assert_true(source is _source)
    _h.assert_true(_bound and not _cancel)
    _h.assert_false(_ready)
    _ready = true

  be input_record(source: _ReplaySource, turn: _InputTurn, body: _Bytes) =>
    _h.assert_true(source is _source)
    _h.assert_true(_ready and not _submitted)
    _h.assert_true(turn is _start)
    _h.assert_array_eq[U8]("/x".array(), body)
    _submitted = true
    _target.completed(_record)

  be input_checkpoint(source: _ReplaySource, turn: _InputTurn) =>
    _h.assert_true(source is _source)
    _h.assert_true(_submitted and not _saved)
    _h.assert_true(turn is _record)
    _saved = true
    _target.committed(_commit)

  be input_settled(source: _ReplaySource, result: (_InputTurn | String)) =>
    _h.assert_true(source is _source)
    _h.assert_false(_settled)
    _settled = true
    if _cancel then
      _h.assert_true(_bound and not _ready)
      match result
      | let reason: String => _h.assert_eq[String]("input / cancelled", reason)
      else _h.fail("input reported success after cancellation")
      end
      _h.complete(true)
    else
      match \exhaustive\ result
      | let reason: String =>
        _h.fail(reason)
        _h.complete(false)
      | let turn: _InputTurn =>
        _h.assert_true(_saved and (turn is _commit))
        if _closed then _h.complete(true) end
      end
    end

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _h.complete(false)

  fun ref _on_connected() => None

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _frames.receive(consume data)
    try
      while true do
        match _frames.next()
        | None => break
        | let body: _Bytes => _reply(body)?
        else error
        end
      end
    else
      _h.fail("unexpected sender reply")
      _h.complete(false)
    end
    net.KeepReading

  fun ref _reply(body: _Bytes) ? =>
    if not _resumed then
      (let pos, let stream) = _ReplayTestMsg.decode_resume(body)?
      _h.assert_eq[U64](7, pos)
      _h.assert_eq[String]("s", stream)
      _resumed = true
      let bytes: Array[ByteSeq] val =
        [ _ReplayTestMsg.framed_data(8, "/x".array())?
          _ReplayTestMsg.framed_end(8) ]
      if _socket.send(bytes) isnt net.SendAccepted then error end
    elseif not _acked then
      _h.assert_eq[U64](8, _ReplayTestMsg.decode_checkpointed(body)?)
      _acked = true
    else error
    end

  fun ref _on_closed() =>
    _h.assert_true(_acked and _frames.empty())
    _closed = true
    if _settled then _h.complete(true) end
