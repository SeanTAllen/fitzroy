use files = "files"
use net = "net"

primitive _ReceiverCLI
  fun apply(env: Env) =>
    (let path, let command) =
      match \exhaustive\ _ReceiverArgs(env.args)
      | let err: String =>
        report(env, err)
        return
      | (let path_arg: String, let op: _ReceiverCommand) => (path_arg, op)
      end
    let stdout =
      try _CommandStdout(env.root)?
      else
        report(env, "receiver / stdout / open failed")
        return
      end
    let auth = files.FileAuth(env.root)
    match \exhaustive\ command
    | _InitReceiver =>
      let output: _ReceiverStdout = consume stdout
      let dir = files.FilePath(auth, path, _rw())
      let result =
        match \exhaustive\ _LedgerStorage.init(dir)
        | let id: _Bytes => output.write([_ReceiverHex(id); "\n"])
        | _StoreLocked => "receiver / storage / locked"
        | let err: String => err
        end
      report(env, output.finish(result))
    | let read: _ReadReceiver =>
      let dir = files.FilePath(auth, path, _ro())
      _PrintReceiver(env, dir, read.id, consume stdout)
    | let listen: _ListenReceiver =>
      let dir = files.FilePath(auth, path, _rw())
      _RunReceiver(env, dir, listen, consume stdout)
    end

  fun report(env: Env, result: (String | None)) =>
    match result
    | let err: String =>
      env.err.print(err)
      env.exitcode(1)
    end

  fun _ro(): files.FileCaps val =>
    recover val
      files.FileCaps
        .> set(files.FileRead)
        .> set(files.FileLookup)
        .> set(files.FileStat)
        .> set(files.FileSeek)
    end

  fun _rw(): files.FileCaps val =>
    recover val
      files.FileCaps
        .> set(files.FileRead)
        .> set(files.FileLookup)
        .> set(files.FileStat)
        .> set(files.FileWrite)
        .> set(files.FileCreate)
        .> set(files.FileRemove)
        .> set(files.FileRename)
        .> set(files.FileSync)
        .> set(files.FileChmod)
    end

actor _RunReceiver is _ReceiverObserver
  let _env: Env
  let _service: _ServeReceiver
  embed _status: _ReceiverStatus

  new create(
    env: Env,
    dir: files.FilePath,
    listen: _ListenReceiver,
    output: _ReceiverStdout iso,
    ops: (_LedgerOps iso | None) = None)
  =>
    _env = env
    _status = _ReceiverStatus(consume output)
    _service =
      _ServeReceiver(
        net.TCPListenAuth(env.root),
        dir,
        listen.id,
        listen.port,
        listen.quota,
        this,
        consume ops)

  be listening(port: U16) =>
    if not _status.ready(port) then _service.dispose() end

  be finished(result: _ReceiverResult) =>
    _ReceiverCLI.report(_env, _status.finish(result))

class _ReceiverStatus
  let _out: _ReceiverStdout
  var _error: (String | None) = None

  new create(output: _ReceiverStdout) => _out = output

  fun ref ready(port: U16): Bool =>
    _error = _out.write(["listening 127.0.0.1 "; port.string(); "\n"])
    _error is None

  fun ref finish(result: _ReceiverResult): (String | None) =>
    // A connection can finish before the service processes the cancellation.
    let failure =
      match \exhaustive\ _error
      | let problem: String => problem
      | None =>
        match \exhaustive\ result
        | _ReceiverConfirmed => _out.write(["confirmed\n"])
        | let err: _ReceiverFailure => err.detail
        | let err: String => err
        end
      end
    _out.finish(failure)
