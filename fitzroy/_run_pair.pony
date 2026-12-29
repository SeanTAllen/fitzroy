use files = "files"

actor _RunPair is _PairObserver
  let _env: Env
  let _label: String
  let _host: String
  let _launch: _PairLaunch
  embed _status: _PairStatus

  new create(
    env: Env,
    label: String,
    dir: files.FilePath,
    spec: _CommittedCoordSpec,
    cluster: _Bytes,
    port: U16,
    output: _ReceiverStdout iso)
  =>
    _env = env
    _label = label
    _host = spec.endpoints.host
    _status = _PairStatus(consume output)
    _launch =
      match \exhaustive\ spec.role
      | _CoordConnectorRole =>
        _PairLaunch.connect(env.root, dir, spec, cluster, port, this)
      | _CoordListenerRole =>
        _PairLaunch.listen(env.root, dir, spec, cluster, port, this)
      end

  be peer_listening(port: U16) =>
    _progress(["peer 127.0.0.1 "; port.string(); "\n"])

  be sender_listening(port: U16) =>
    _progress(["listening "; _host; " "; port.string(); "\n"])

  be sender_ready() => _progress(["ready\n"])

  fun ref _progress(line: Array[ByteSeq] val) =>
    if _status.cancel_after_write(line) then _launch.dispose() end

  be worker_finished(role: _CoordRole, result: _PairResult) =>
    _PairCommand.report(_env, _label, _status.finish(result))

class _PairStatus
  let _out: _ReceiverStdout
  var _failure: (String | None) = None

  new create(output: _ReceiverStdout) => _out = output

  fun ref cancel_after_write(line: Array[ByteSeq] val): Bool =>
    if _failure isnt None then return false end
    _failure = _out.write(line)
    _failure isnt None

  fun ref finish(result: _PairResult): (String | None) =>
    // A worker can finish before it processes the cancellation.
    if _failure is None then
      _failure =
        match \exhaustive\ result
        | let count: U64 => _out.write(["records "; count.string(); "\n"])
        | let err: String => err
        end
    end
    _out.finish(_failure)
