use files = "files"

class \nodoc\ _ResolutionRestart
  let _root: files.FilePath
  let _dir: files.FilePath
  let _point: String
  let _binding: _LedgerBinding
  let _head: _LedgerReceipt
  let _pending: _LedgerReceipt

  new create(root: files.FilePath, dir: files.FilePath, point: String) ? =>
    _root = root
    _dir = dir
    _point = point
    _binding = _SegmentFixture.binding()?
    (_head, _pending) = _WriterRestart.receipts(_binding)?

  fun _cleanup(): Bool => _point.at("reclaim")

  fun _abort(): Bool =>
    _cleanup() or _point.at("abort-") or _point.at("drop")

  fun _decision(epoch: U64, commit: Bool): _WorkerDecision =>
    let r = if commit then _pending else _head end
    _WorkerDecision.checkpoint(_binding, epoch, r)

  fun _path(name: String): files.FilePath ? =>
    _ReceiverFixture.path(_dir, name)?

  fun _saved(name: String): files.FilePath ? =>
    _ReceiverFixture.path(_root, "saved-" + name)?

  fun crash() ? =>
    if _point.at("bind-") then
      _LedgerStorage.init(_dir, _ReceiverFixture.gen()) as _Bytes
      let kill = _KillLedger(_root, "fence-" + _point.substring(5))
      _Resolution.session(_dir, 101, kill)?.dispose()
      error
    end
    if _cleanup() then _Resolution.remnants(_dir)?
    else _WriterFixture.seed(_dir, false)?
    end
    for name in ["committed.1"; "attempt.9.2"].values() do
      _CoordApp.write_raw(_saved(name)?, _ReadAllBytes(_path(name)?)?)?
    end
    let io = _KillLedger(_root, _point)
    let session = _Resolution.session(_dir, 101, io)?
    session.reconcile(_decision(101, not _abort()))
    error

  fun repeat_crash() ? =>
    _interrupted()?
    match _point
    | "promote" =>
      let attempt = _Resolution.session(_dir, 102)?
      if attempt.reconcile(_decision(102, false)) isnt _LedgerDiverged then
        error
      end
      _check(_prepared(102)?, _Promoted, "committed.2")?
      let kill = _KillLedger(_root, "head-rename")
      _Resolution.session(_dir, 103, kill)?.reconcile(_decision(103, true))
    | "abort-rename" =>
      let kill = _KillLedger(_root, "reclaim-aborted")
      _Resolution.session(_dir, 102, kill)?.dispose()
    end
    error

  fun verify() ? =>
    match _point
    | "bind-close" | "bind-rename" => return _bind()?
    | "promote" => _check(_committed(103)?, None, "committed.2")?
    | "abort-rename" => _check(_aborted(101)?, None, "")?
    else _interrupted()?
    end
    let waiting = _Resolution.session(_dir, 104)?
    let decision = _decision(104, not _abort())
    (waiting.reconcile(decision) as _ReadyLedger).dispose()
    if _abort() then _check(_aborted(104)?, None, "")?
    else _check(_committed(104)?, None, "committed.2")?
    end
    _RestartOutput(_dir, _binding, if _abort() then 3 else 7 end)?

  fun _bind() ? =>
    let other = _Resolution.other(_binding)?
    let bound = _RestoreLedger(_binding, 101, None, None) as _LedgerState
    let owner =
      if _point == "bind-close" then
        _check(_UnboundLedger(_binding.receiver)?, None, "", bound)?
        other
      else
        _check(bound, None, "")?
        let v = _Resolution.open(_dir)?
        if v.fence(other, 104) isnt _LedgerMismatch then error end
        _binding
      end
    let verified = _Resolution.open(_dir)?
    let waiting = verified.fence(owner, 104) as _FencedLedger
    let genesis = _WorkerDecision.genesis(owner, 104)
    (waiting.reconcile(genesis) as _ReadyLedger).dispose()
    _check(_RestoreLedger(owner, 104, None, None) as _LedgerState, None, "")?
    _RestartOutput(_dir, owner, 0)?

  fun _prepared(fence: U64): _LedgerState ? =>
    let p = _LedgerPrepared(_pending)
    _RestoreLedger(_binding, fence, _head, p) as _LedgerState

  fun _committed(fence: U64): _LedgerState ? =>
    _RestoreLedger(_binding, fence, _pending, None) as _LedgerState

  fun _aborted(fence: U64): _LedgerState ? =>
    let a = _LedgerAborted(_pending)
    _RestoreLedger(_binding, fence, _head, a) as _LedgerState

  fun _interrupted() ? =>
    match _point
    | "reclaim-aborted" | "reclaim-scratch" | "reclaimed" =>
      let scratch = _point == "reclaim-aborted"
      _check(_aborted(100)?, None, "" where scratch = scratch)?
    | "promote" | "promoted" =>
      _check(_prepared(101)?, _Promoted, "committed.2")?
    | "drop-attempt" | "dropped" => _check(_aborted(101)?, None, "")?
    else
      let promoted = _point.at("head-")
      let changing = _point.at("fence-")
      let name = if promoted then "committed.2" else "attempt.9.2" end
      let next =
        if changing then _prepared(101)?
        elseif promoted then _committed(101)?
        else _aborted(101)?
        end
      if _point.contains("-rename") or _point.contains("-publish") then
        let at = if changing then _AtAttempt end
        _check(next, at, name)?
      else
        let at = if promoted then _Promoted else _AtAttempt end
        let current = _prepared(if changing then 100 else 101 end)?
        let temp = if _point.contains("-create") then _EmptyTemp else next end
        _check(current, at, name, temp)?
      end
    end

  fun _check(
    expected: _LedgerManifest,
    location: (_PreparedLocation | None),
    segment: String,
    temp: (_EmptyTemp | _LedgerState | None) = None,
    scratch: Bool = false)
    ?
  =>
    let names = Array[String]
    names.append(["receiver"; "receiver.lock"])
    let bytes = _LedgerManifestFile.encode(expected) as _Bytes
    _compare("receiver", bytes)?
    if not _point.at("bind-") then
      names.push("committed.1")
      _compare("committed.1", _ReadAllBytes(_saved("committed.1")?)?)?
    end
    if segment.size() > 0 then
      names.push(segment)
      _compare(segment, _ReadAllBytes(_saved("attempt.9.2")?)?)?
    end
    if scratch then
      names.push("attempt.100.2")
      _compare("attempt.100.2", "scratch".array())?
    end
    match \exhaustive\ temp
    | _EmptyTemp =>
      names.push("receiver.tmp")
      if files.FileInfo(_path("receiver.tmp")?)?.size != 0 then error end
    | let t: _LedgerState =>
      names.push("receiver.tmp")
      _compare("receiver.tmp", _LedgerManifestFile.encode(t) as _Bytes)?
    | None => None
    end
    let dir = files.Directory(_dir)?
    try
      if dir.entries()?.size() != names.size() then error end
      for name in names.values() do
        let info = dir.infoat(name)?
        if (not info.file) or info.symlink then error end
        if (name == "receiver.lock") and (info.size != 0) then error end
      end
    else error
    then
      dir.dispose()
    end
    let v = _Resolution.open(_dir)?
    v.dispose()
    if v.location isnt location then error end
    let actual = _LedgerManifestFile.encode(v.manifest) as _Bytes
    if not _DigestBytes.equal(bytes, actual) then error end

  fun _compare(name: String, expected: _Bytes) ? =>
    let actual = _ReadAllBytes(_path(name)?)?
    if not _DigestBytes.equal(expected, actual) then error end

primitive \nodoc\ _EmptyTemp

primitive \nodoc\ _RestartOutput
  fun apply(dir: files.FilePath, binding: _LedgerBinding, position: U64) ? =>
    let input = _LedgerSnapshot(dir)
    let header = _pull(input)? as _SnapshotHeader
    if (header.position != position) or
      (not binding.matches(header.binding as _LedgerBinding))
    then error
    end
    if position >= 3 then
      _interval(input, 1, 2, 3, 1)?
      _record(input, 1, 1, "seen")?
    end
    if position == 7 then
      _interval(input, 2, 9, 7, 2)?
      _record(input, 1, 4, "")?
      _record(input, 2, 4, "held")?
    end
    if _pull(input)? isnt _SnapshotEnd then error end

  fun _pull(input: _LedgerSnapshot): _SnapshotResult ? =>
    var i: USize = 0
    while i < 32 do
      let result = input.step()
      if result isnt _StepProgress then return result end
      i = i + 1
    end
    error

  fun _interval(
    input: _LedgerSnapshot,
    cp: U64,
    epoch: U64,
    position: U64,
    count: U64)
    ?
  =>
    let r = _pull(input)? as _SnapshotInterval
    if (r.cp_id != cp) or (r.epoch != epoch) or
      (r.position != position) or (r.count != count)
    then error
    end

  fun _record(input: _LedgerSnapshot, n: U64, frame: U64, data: String) ? =>
    let r = _pull(input)? as _ProvisionalRecord
    if (r.sequence != n) or (r.ordinal != n) or (r.frame != frame) or
      (not _DigestBytes.equal(r.payload, data.array()))
    then error
    end
