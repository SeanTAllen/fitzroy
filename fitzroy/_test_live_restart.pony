use files = "files"

class \nodoc\ _KillLive is _LedgerOps
  embed _kill: _KillLedger
  var armed: Bool = false
  var _records: USize = 0

  new create(root: files.FilePath, point: String) =>
    _kill = _KillLedger(root, point)

  fun ref fail_unlock(): Bool => false
  fun ref fail(point: String): Bool => false

  fun ref after(point: String) =>
    if not armed then return end
    if point == "attempt-record" then
      _records = _records + 1
      _kill.after(point + "-" + _records.string())
    else
      _kill.after(point)
    end

class \nodoc\ _LiveRestart
  let _root: files.FilePath
  let _dir: files.FilePath
  let _point: String
  let _binding: _LedgerBinding
  let _head: _LedgerReceipt
  let _data: _Bytes
  let _original: _LedgerReceipt

  new create(root: files.FilePath, dir: files.FilePath, point: String) ? =>
    _root = root
    _dir = dir
    _point = point
    _binding = _SegmentFixture.binding()?
    _head = _Live.seal(_binding, 3, None, 1, 1, [])?
    _data = _LedgerFixture.bytes(42, 65_420)
    _original = _Live.seal(_binding, 3, _head, 3, 5, ["".array(); _data])?

  fun _path(name: String): files.FilePath ? =>
    _ReceiverFixture.path(_dir, name)?

  fun _prepare(ready: _ReadyLedger, r: _LedgerReceipt): _PreparedLedger ? =>
    let k = _Live.request(r)
    let w = _Live.start(ready, k, 65_476)?
    w.add(k, 1, 3, 1, []) as None
    // The first chunk fills the buffer. The final byte forces a flush
    // and stays in memory until the receiver seals the attempt.
    let a = _data.trim(0, 65_419)
    let b = _data.trim(65_419)
    w.add(k, 2, 3, 2, [a; b]) as None
    w.prepare(k, r) as _PreparedLedger

  fun crash() ? =>
    _LedgerStorage.init(_dir, _ReceiverFixture.gen()) as _Bytes
    let hook = _KillLive(_root, _point)
    let ready = _Live.empty(_Live.ready(_dir, 3 where io = hook)?, 1)?
    hook.armed = true
    let p = _prepare(ready, _original)?
    let decision = _Live.decision(_original)?
    // Model the worker decision outside the receiver directory.
    let marker = _ReceiverFixture.path(_root, "decided")?
    _CoordApp.write_raw(marker, decision.receipt.digest)?
    hook.after("decision")
    (p.commit(decision) as _ReadyLedger).dispose()
    error

  fun verify() ? =>
    let marker = _ReceiverFixture.path(_root, "decided")?
    let decided =
      _point.at("head-") or _point.at("promote") or (_point == "decision")
    if marker.exists() != decided then error end
    if decided and
      (not _DigestBytes.equal(_ReadAllBytes(marker)?, _original.digest))
    then error
    end
    _interrupted(decided)?
    let worker = if decided then _original else _head end
    let owner = _Live.ready(_dir, 4, worker)?
    let final' =
      if decided then
        owner.dispose()
        _original
      else
        let replacement =
          _Live.seal(_binding, 4, _head, 3, 5, ["".array(); _data])?
        _Live.commit(_prepare(owner, replacement)?, replacement)?.dispose()
        replacement
      end
    let state = _state(4, final', None)?
    _check(state, None, "committed.2", _image(final'))?
    _replay(final')?

  fun _state(fence: U64, head: _LedgerReceipt, next: _LedgerNext)
    : _LedgerState ?
  =>
    _RestoreLedger(_binding, fence, head, next) as _LedgerState

  fun _image(r: _LedgerReceipt): _Bytes =>
    _LiveImage(r, 3, ["".array(); _data])

  fun _interrupted(decided: Bool) ? =>
    let prior = _state(3, _head, None)?
    let pending = _state(3, _head, _LedgerPrepared(_original))?
    let committed = _state(3, _original, None)?
    let attempt = "attempt.3.2"
    let dest = "committed.2"
    let full = _image(_original)
    match _point
    | "attempt-create" | "attempt-header" | "attempt-record-1" =>
      _check(prior, None, attempt, [])?
    | "attempt-record-2" | "attempt-trailer" =>
      _check(prior, None, attempt, full.trim(0, 65_536))?
    | "attempt-flush" | "attempt-sync" | "attempt-close" | "attempt-publish" =>
      _check(prior, None, attempt, full)?
    | "prepare-rename" | "prepare-publish" | "decision" =>
      _check(pending, _AtAttempt, attempt, full)?
    | "promote" | "promoted" =>
      _check(pending, _Promoted, dest, full)?
    | "head-rename" | "head-publish" =>
      _check(committed, None, dest, full)?
    else
      let next = if decided then committed else pending end
      let temp: _Bytes =
        if _point.contains("-create") then []
        else _LedgerManifestFile.encode(next) as _Bytes
        end
      if decided then _check(pending, _Promoted, dest, full, temp)?
      else _check(prior, None, attempt, full, temp)?
      end
    end

  fun _check(
    state: _LedgerState,
    at: (_PreparedLocation | None),
    name: String,
    image: _Bytes,
    tmp: (_Bytes | None) = None)
    ?
  =>
    let expected = _LedgerManifestFile.encode(state) as _Bytes
    _compare("receiver", expected)?
    _compare("receiver.lock", [])?
    _compare("committed.1", _LiveImage(_head, 1, []))?
    _compare(name, image)?
    match tmp
    | let data: _Bytes => _compare("receiver.tmp", data)?
    end
    let dir = files.Directory(_dir)?
    try
      let count: USize = if tmp is None then 4 else 5 end
      if dir.entries()?.size() != count then error end
    else error
    then
      dir.dispose()
    end
    let verified = _Resolution.open(_dir)?
    verified.dispose()
    if verified.location isnt at then error end
    let actual = _LedgerManifestFile.encode(verified.manifest) as _Bytes
    if not _DigestBytes.equal(expected, actual) then error end

  fun _compare(name: String, expected: _Bytes) ? =>
    let path = _path(name)?
    let info = files.FileInfo(path)?
    if (not info.file) or info.symlink or (info.size != expected.size()) then
      error
    end
    if expected.size() > 0 then
      if not _DigestBytes.equal(expected, _ReadAllBytes(path)?) then error end
    end

  fun _replay(final': _LedgerReceipt) ? =>
    let input = _LedgerSnapshot(_dir)
    let read = _RestartOutput
    let header = read._pull(input)? as _SnapshotHeader
    if (header.position != 5) or
      (not _binding.matches(header.binding as _LedgerBinding))
    then error
    end
    read._interval(input, 1, 3, 1, 0)?
    read._interval(input, 2, final'.epoch, 5, 2)?
    read._record(input, 1, 3, "")?
    read._record(input, 2, 3, String.from_array(_data))?
    if read._pull(input)? isnt _SnapshotEnd then error end
