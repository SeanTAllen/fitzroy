use files = "files"

type _PendingPair is (files.FilePath, _CommittedCoordSpec, _Bytes, U16)

actor _RunPair is (_PairObserver & _StatusOwner)
  let _env: Env
  let _label: String
  let _host: String
  var _launch: (_PendingPair | _PairLaunch | None) = None
  var _status: (_StatusListener | None) = None
  embed _output: _PairStatus

  new create(
    env: Env,
    label: String,
    dir: files.FilePath,
    spec: _CommittedCoordSpec,
    cluster: _Bytes,
    port: U16,
    output: _ReceiverStdout iso,
    status: ((U16, _Partitions) | None) = None)
  =>
    _env = env
    _label = label
    _host = spec.endpoints.host
    _output = _PairStatus(consume output)
    match status
    | (let requested: U16, let parts: _Partitions) =>
      _launch = (dir, spec, cluster, port)
      _status = _StatusListener(env.root, this, requested, parts)
    else _start(dir, spec, cluster, port)
    end

  fun ref _start(
    dir: files.FilePath,
    spec: _CommittedCoordSpec,
    cluster: _Bytes,
    port: U16)
  =>
    _launch =
      match \exhaustive\ spec.role
      | _CoordConnectorRole =>
        _PairLaunch.connect(_env.root, dir, spec, cluster, port, this)
      | _CoordListenerRole =>
        _PairLaunch.listen(_env.root, dir, spec, cluster, port, this)
      end

  be status_bound(port: U16) =>
    match _launch
    | (let dir: files.FilePath, let spec: _CommittedCoordSpec,
      let cluster: _Bytes, let peer: U16) =>
      if not _StatusPort.available(port, spec.endpoints, peer) then
        _finish("status / port conflict")
        return
      end
      match _output.announce(port)
      | let err: String => _finish(err)
      else _start(dir, spec, cluster, peer)
      end
    end

  be failed(reason: String) =>
    match _launch
    | let _: _PendingPair => _finish(reason)
    end

  be status_lost() =>
    _env.err.print(_label + " / status / listener closed")

  be status_query(client: _StatusClient) => _query(client, _ClusterQuery)
  be source_ids_query(client: _StatusClient) => _query(client, _SourceIdsQuery)

  be entity_count_query(client: _StatusClient) =>
    _query(client, _EntityCountQuery)

  fun _query(client: _StatusClient, request: _WorkerQuery) =>
    match _launch
    | let job: _PairLaunch if _status isnt None => job.query(client, request)
    else client.dispose()
    end

  fun ref _stop_status() =>
    match _status = None
    | let listener: _StatusListener => listener.stop()
    end

  be peer_listening(port: U16) =>
    _progress(["peer 127.0.0.1 "; port.string(); "\n"])

  be sender_listening(port: U16) =>
    _progress(["listening "; _host; " "; port.string(); "\n"])

  be sender_ready() => _progress(["ready\n"])

  fun ref _progress(line: Array[ByteSeq] val) =>
    match _launch
    | let job: _PairLaunch if _output.cancel_after_write(line) =>
      _stop_status()
      job.dispose()
    end

  be worker_finished(role: _CoordRole, result: _PairResult) =>
    _finish(result)

  fun ref _finish(result: _PairResult) =>
    if _launch is None then return end
    _launch = None
    _stop_status()
    _PairCommand.report(_env, _label, _output.finish(result))

class _PairStatus
  let _out: _ReceiverStdout
  var _failure: (String | None) = None

  new create(output: _ReceiverStdout) => _out = output

  fun ref announce(port: U16): (String | None) =>
    _out.write(["status 127.0.0.1 "; port.string(); "\n"])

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
