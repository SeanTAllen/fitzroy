use files = "files"

actor _PrintReceiver
  let _env: Env
  embed _reader: _SnapshotPrinter

  new create(
    env: Env,
    dir: files.FilePath,
    id: _Bytes,
    output: _ReceiverStdout iso)
  =>
    _env = env
    _reader = _SnapshotPrinter(_LedgerSnapshot(dir), id, consume output)
    _next()

  be _next() =>
    match \exhaustive\ _reader.step()
    | _StepProgress => _next()
    | _StepDone => None
    | let err: String => _ReceiverCLI.report(_env, err)
    end

class _SnapshotPrinter
  let _input: _LedgerSnapshot
  let _id: _Bytes
  let _out: _ReceiverStdout
  var _position: U64 = 0

  new create(input: _LedgerSnapshot, id: _Bytes, output: _ReceiverStdout) =>
    _input = input
    _id = id
    _out = output

  fun ref step(): (_StepProgress | _StepDone | String) =>
    let result =
      match \exhaustive\ _input.step()
      | _StepProgress => return _StepProgress
      | let header: _SnapshotHeader => _header(header)
      | let interval: _SnapshotInterval => _interval(interval)
      | let record: _ProvisionalRecord => _record(record)
      | _SnapshotEnd => return _end()
      | _LedgerClosed => "receiver / snapshot / closed"
      | let err: String => err
      end
    match \exhaustive\ result
    | None => _StepProgress
    | let err: String =>
      _input.dispose()
      _out.finish(err)
      err
    end

  fun ref _header(h: _SnapshotHeader): (String | None) =>
    if not _DigestBytes.equal(_id, h.receiver) then
      return "receiver / snapshot / identity mismatch"
    end
    _position = h.position
    let id: String = _ReceiverHex(h.receiver)
    let pos: String = h.position.string()
    match \exhaustive\ h.binding
    | None => _out.write(["snapshot 1 "; id; " "; pos; "\nunbound\n"])
    | let b: _LedgerBinding =>
      let prefix = if h.terminal then "snapshot 2 " else "snapshot 1 " end
      _out.write(
        [ prefix; id; " "; pos; "\nbinding "; _ReceiverHex(b.lineage)
          " "; _ReceiverHex(b.stream.array()); " "
          _ReceiverHex(b.schema.array())
          "\n" ])
    end

  fun ref _interval(i: _SnapshotInterval): (String | None) =>
    _out.write(
      [ "interval "; i.epoch.string(); " "; i.cp_id.string(); " "
        i.position.string(); " "; i.count.string(); "\n" ])

  fun ref _record(r: _ProvisionalRecord): (String | None) =>
    let payload: String =
      if r.payload.size() == 0 then "-" else _ReceiverHex(r.payload) end
    _out.write(
      [ "record "; r.sequence.string(); " "; r.frame.string(); " "
        r.ordinal.string(); " "; payload; "\n" ])

  fun ref _end(): (_StepDone | String) =>
    let err = _out.write(["end "; _position.string(); "\n"])
    match \exhaustive\ _out.finish(err)
    | let failure: String => failure
    | None => _StepDone
    end
