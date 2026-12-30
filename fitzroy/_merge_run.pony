use net = "net"
use time = "time"

// A client can connect to a configured port before the other listener
// reports its bind result. Hold that connection muted until both bind.
class _MergeGate
  var _left: Bool = false
  var _right: Bool = false
  var _opened: Bool = false

  fun ref started() => _opened = true

  fun ref bound(side: _InputSide) =>
    if side is _LeftInput then _left = true else _right = true end

  fun both_bound(): Bool => _left and _right
  fun ready(): Bool => both_bound() and _opened

  // Reserve the fixed port before the OS chooses the other port.
  fun can_bind(port: U16, other: U16): Bool =>
    (port != 0) or (other == 0) or _left or _right

class _MergePort
  let config: _Endpoints
  var listener: (_MergeListener | None) = None
  var source: (_MergeSource | None) = None
  var port: (String | None) = None
  embed gate: _MergeGate = _MergeGate
  var _reading: Bool = false

  new create(config': _Endpoints) => config = config'

  fun ref start(env: Env, side: _InputSide) =>
    if _reading or (not gate.ready()) then return end
    _reading = true
    match listener
    | let owner: _MergeListener => owner.dispose()
    end
    env.out.print("ready " + side.label())
    env.out.flush()
    credit()

  fun credit() =>
    match source
    | let worker: _MergeSource => worker.credit()
    else _Unreachable()
    end

  fun abort() =>
    match listener
    | let owner: _MergeListener => owner.abort()
    end

actor _MergeRun is (_SinkOwner & _MergePump & _Watch)
  let _env: Env
  let _label: String
  let _status: (_StatusListener | None)
  let _sink: _LocalSink
  embed _startup: _Startup = _Startup(this)
  embed _left: _MergePort
  embed _right: _MergePort
  embed _turns: _MergeTurns
  var _stopped: Bool = false
  var _scheduled: Bool = false

  new create(
    env: Env,
    label: String,
    launch: _MergedLaunch,
    left: _Endpoints,
    right: _Endpoints,
    status: (_StatusListener | None) = None)
  =>
    _status = status
    _env = env
    _label = label + " / " + left.source + " + " + right.source
    _left = _MergePort(left)
    _right = _MergePort(right)
    (let a, let b) = launch.bind()
    _turns = _MergeTurns(a, b)
    _sink = _OpenOutputs(this, net.TCPConnectAuth(env.root), left)
    _startup.start()

  be query(client: _StatusClient, request: _WorkerQuery) =>
    if _stopped then
      client.dispose()
      return
    end
    match \exhaustive\ request
    | _ClusterQuery =>
      let ready = _left.gate.ready() or _right.gate.ready()
      client.reply(_turns.status(ready), false)
    | _SourceIdsQuery =>
      client.merged_sources(
        _left.config.source,
        _right.config.source,
        _left.port isnt None,
        _right.port isnt None)
    | _EntityCountQuery => client.entities(_turns.key_counts())
    end

  fun _stop_status() =>
    match _status
    | let listener: _StatusListener => listener.stop()
    end

  fun ref _port(side: _InputSide): _MergePort =>
    if side is _LeftInput then _left else _right end

  be connected() =>
    if _stopped then return end
    _listen()

  fun ref _listen() =>
    if (_left.listener is None) and
      _left.gate.can_bind(_left.config.port, _right.config.port)
    then
      _left.listener =
        _MergeListener(this, _env.root, _LeftInput, _left.config)
    end
    if (_right.listener is None) and
      _right.gate.can_bind(_right.config.port, _left.config.port)
    then
      _right.listener =
        _MergeListener(this, _env.root, _RightInput, _right.config)
    end

  be bound(side: _InputSide, port: String) =>
    if _stopped then return end
    _port(side).port = port
    _left.gate.bound(side)
    _right.gate.bound(side)
    _listen()
    match (_left.port, _right.port)
    | (let a: String, let b: String) =>
      _env.out.print("listening left " + _left.config.host + " " + a)
      _env.out.print("listening right " + _right.config.host + " " + b)
      _env.out.flush()
    end
    _start_ready()

  be started(side: _InputSide, source: _MergeSource) =>
    if _stopped then return end
    let port = _port(side)
    port.source = source
    port.gate.started()
    _start_ready()

  fun ref _start_ready() =>
    if _left.gate.ready() and _right.gate.ready() then _startup.dispose() end
    _left.start(_env, _LeftInput)
    _right.start(_env, _RightInput)

  be frame(side: _InputSide, data: _Bytes) =>
    if _stopped then return end
    _turns.offer(side, data)
    _pump()

  be ended(side: _InputSide) =>
    if _stopped then return end
    _turns.finish(side)
    _pump()

  be written() =>
    if (not _stopped) and _turns.written() then _pump() end

  be _resume() =>
    _scheduled = false
    if not _stopped then _pump() end

  fun ref _pump() =>
    if _scheduled then return end
    _advance(_turns, _sink)

  fun ref _credit(side: _InputSide) => _port(side).credit()

  fun ref _drain() => _sink.drain(_turns.records())

  fun ref _schedule() =>
    _scheduled = true
    _resume()

  be expired(timer: time.Timer tag, fired: Bool) =>
    match _startup.expired(timer, fired)
    | let reason: String => _fail(reason)
    end

  be drained() =>
    if _stopped then return end
    _stopped = true
    _stop_status()
    _env.out.print("records " + _turns.records().string())

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    if _stopped then return end
    _stopped = true
    _startup.dispose()
    _stop_status()
    _left.abort()
    _right.abort()
    _sink.dispose()
    _env.err.print(_label + " / " + reason)
    _env.exitcode(1)
