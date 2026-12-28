// Recovery accepts connector pending only with a listener preparation
// from the same epoch. Validate PREPARED before creating the file.
class _PairWriter is _ImageOutput
  let _dir: _PairDirectory
  let _prefix: String
  var _file: (_PendingFile[_PairNames] | None) = None
  var _failure: (String | None) = None

  new create(d: _PairDirectory, prefix: String) =>
    _dir = d
    _prefix = prefix

  fun ref writev(data: Array[ByteSeq] val): Bool =>
    match _file
    | let f: _PendingFile[_PairNames] => f.output.writev(data)
    else
      match \exhaustive\ _OpenPending[_PairNames](_dir, _prefix)
      | let err: String =>
        _failure = err
        false
      | let file: _PendingFile[_PairNames] =>
        _file = file
        if file.io.fail("write") then
          _failure = "checkpoint / storage / write pending failed"
          return false
        end
        file.output.writev(data)
      end
    end

  fun ref begin(result: (_Snapshot | String)): (_WritingPair | String) =>
    match \exhaustive\ result
    | let job: _Snapshot =>
      match _file
      | let file: _PendingFile[_PairNames] =>
        file.io.after("write")
        _WritingPair._create(file, job)
      else
        job.abort()
        "checkpoint / storage / missing pending file"
      end
    | let err: String =>
      let reason =
        match _failure
        | let specific: String => specific
        else err
        end
      match _file
      | let file: _PendingFile[_PairNames] =>
        match file.close()
        | let failed: String => return reason + " / " + failed
        end
      end
      reason
    end

class _WritingPair
  let _file: _PendingFile[_PairNames]
  var _job: (_Snapshot | None)

  new _create(file: _PendingFile[_PairNames], job: _Snapshot) =>
    _file = file
    _job = job

  fun ref abort(): (String | None) =>
    match _job = None
    | let job: _Snapshot =>
      job.abort()
      _file.close()
    end

  fun ref _fail(reason: String): String =>
    match abort()
    | let err: String => reason + " / " + err
    else reason
    end

  fun ref step(): (_StepProgress | _Bytes | String) =>
    let job =
      match _job
      | let active: _Snapshot => active
      else return "checkpoint / write / publication closed"
      end
    match \exhaustive\ job.step()
    | _StepProgress =>
      _file.io.after("step")
      _StepProgress
    | let err: String => _fail(err)
    | _StepDone =>
      let digest =
        match job.digest()
        | let sum: _Bytes => sum
        else return _fail("checkpoint / write / missing digest")
        end
      match _file.publish()
      | let err: String => _fail(err)
      else
        _job = None
        digest
      end
    end
