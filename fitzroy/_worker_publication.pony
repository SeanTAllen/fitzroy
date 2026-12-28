primitive _OpenPublication
  fun apply(
    d: _OutputDirectory,
    turn: _OutputTurn,
    vote: _OutputPrepared,
    pause: _DriverPause)
    : (_WorkerPublication | String)
  =>
    match \exhaustive\ _OpenPending[_OutputNames](d, "publish-")
    | let err: String => err
    | let file: _PendingFile[_OutputNames] =>
      _WorkerPublication._create(file, turn, vote, pause)
    end

class _WorkerPublication
  let _file: _PendingFile[_OutputNames]
  let turn: _OutputTurn
  let vote: _OutputPrepared
  let pause: _DriverPause
  var _snapshot: (_Snapshot | None) = None

  new _create(
    file: _PendingFile[_OutputNames],
    turn': _OutputTurn,
    vote': _OutputPrepared,
    pause': _DriverPause)
  =>
    _file = file
    turn = turn'
    vote = vote'
    pause = pause'

  fun ref start(
    spec: _CommittedSpec,
    decision: _WorkerDecision,
    driver: _Driver,
    max_entries: USize,
    max_bytes: USize)
    : (String | None)
  =>
    if _file.io.fail("write") then
      return "checkpoint / storage / write pending failed"
    end
    match \exhaustive\ _CommittedImage.snapshot(
      spec, decision, vote, driver, pause, _file.output, max_entries, max_bytes)
    | let err: String => err
    | let snapshot: _Snapshot =>
      _snapshot = snapshot
      _file.io.after("write")
    end

  fun ref step(): (_StepProgress | _StepDone | String) =>
    let snapshot =
      match _snapshot
      | let active: _Snapshot => active
      else return "checkpoint / storage / no snapshot"
      end
    match \exhaustive\ snapshot.step()
    | let err: String => err
    | _StepProgress =>
      _file.io.after("step")
      _StepProgress
    | _StepDone =>
      _snapshot = None
      match _file.publish()
      | let err: String => err
      else _StepDone
      end
    end

  fun ref abort(): (String | None) =>
    match _snapshot = None
    | let snapshot: _Snapshot => snapshot.abort()
    end
    _file.close()
