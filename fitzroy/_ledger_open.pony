use files = "files"

primitive _AtAttempt
primitive _Promoted
type _PreparedLocation is (_AtAttempt | _Promoted)

// A promoted file can still be awaiting publication of the new head.
// Only the worker's durable decision can resolve that preparation.
class _VerifiedLedger
  var _dir: (_LedgerDirectory | None)
  let manifest: _LedgerManifest
  let location: (_PreparedLocation | None)

  new _create(
    dir: _LedgerDirectory,
    manifest': _LedgerManifest,
    location': (_PreparedLocation | None))
  =>
    _dir = dir
    manifest = manifest'
    location = location'

  fun ref fence(binding: _LedgerBinding, session: U64)
    : (_FencedLedger | _LedgerFailure)
  =>
    match \exhaustive\ _dir = None
    | None => _LedgerClosed
    | let d: _LedgerDirectory =>
      match \exhaustive\ _FenceLedger(d, manifest, binding, session)
      | let state: _LedgerState => _FencedLedger._create(d, state, location)
      | let err: (_LedgerError | String) =>
        d.dispose()
        err
      end
    end

  fun ref dispose() =>
    match _dir = None
    | let d: _LedgerDirectory => d.dispose()
    end

primitive _LedgerSuccessor
  // At the maximum input position, no new interval can start. The next
  // checkpoint's committed file must still be absent.
  fun apply(head: (_LedgerReceipt | None)): (U64 | None) =>
    match \exhaustive\ head
    | None => U64(1)
    | let h: _LedgerReceipt => try h.cp_id +? 1 end
    end

class _CheckingSuccessor
  let dir: _LedgerDirectory
  let manifest: _LedgerManifest

  new create(prefix: _VerifyingPrefix) =>
    dir = prefix.dir
    manifest = prefix.manifest

  fun ref check(): (_ReadingPreparation | None | String) =>
    (let head, let pending) =
      match \exhaustive\ manifest
      | let _: _UnboundLedger => (None, None)
      | let s: _LedgerState => (s.head, s.next)
      end
    let cp =
      match \exhaustive\ _LedgerSuccessor(head)
      | None => return None
      | let n: U64 => n
      end
    let name = _LedgerNames.committed(cp)
    let promoted =
      match \exhaustive\ _exists(name, "committed-stat")
      | let err: String => return failure(cp, err)
      | let present: Bool => present
      end
    match \exhaustive\ pending
    | None | let _: _LedgerAborted =>
      if promoted then failure(cp, "unexpected promotion") end
    | let p: _LedgerPrepared =>
      let attempt = _LedgerNames.attempt(p.receipt.epoch, cp)
      match \exhaustive\ _exists(attempt, "attempt-stat")
      | let err: String => failure(cp, err)
      | true =>
        if promoted then failure(cp, "two prepared files")
        else _open(attempt, p.receipt, _AtAttempt)
        end
      | false =>
        if promoted then _open(name, p.receipt, _Promoted)
        else failure(cp, "missing preparation")
        end
      end
    end

  fun ref _exists(name: String, point: String): (Bool | String) =>
    let result =
      if dir.io.fail(point) then _StatError
      else _StorageUtil.stat_at(dir.dir, name)
      end
    let found =
      match \exhaustive\ result
      | _StatError => return point + " failed"
      | _StatMissing => false
      | let info: files.FileInfo =>
        if not _StorageUtil.is_regular(info) then
          return point + " invalid file"
        end
        true
      end
    dir.io.after(point)
    found

  fun ref _open(name: String, receipt: _LedgerReceipt, at: _PreparedLocation)
    : (_ReadingPreparation | String)
  =>
    let cp = receipt.cp_id
    let io = dir.io
    let result =
      if io.fail("prepared-open") then "open failed"
      else _StorageUtil.open_regular_sized(dir.dir, dir.fd, name)
      end
    (let fd, let size) =
      match \exhaustive\ result
      | let _: String => return failure(cp, "open failed")
      | (let file: _OwnedFD, let n: USize) => (file, n)
      end
    io.after("prepared-open")
    let opened =
      if io.fail("prepared-header") then _SegmentIOError
      else _Segment.expected(_FileImageInput(fd, size), receipt)
      end
    match \exhaustive\ opened
    | let err: _SegmentError =>
      close(fd)
      failure(cp, "header " + _SegmentReason(err))
    | let r: _SegmentReader =>
      io.after("prepared-header")
      _ReadingPreparation(this, fd, r, at)
    end

  fun ref close(fd: _OwnedFD): Bool =>
    let closed = fd.close_checked()
    dir.io.after("prepared-close")
    closed and (not dir.io.fail("prepared-close"))

  fun failure(cp: U64, message: String): String =>
    "receiver / successor / " + cp.string() + " / " + message

class _ReadingPreparation
  let slot: _CheckingSuccessor
  let fd: _OwnedFD
  let reader: _SegmentReader
  let location: _PreparedLocation

  new create(
    slot': _CheckingSuccessor,
    fd': _OwnedFD,
    reader': _SegmentReader,
    location': _PreparedLocation)
  =>
    slot = slot'
    fd = fd'
    reader = reader'
    location = location'

  fun ref step(): (_StepProgress | _StepDone | String) =>
    let io = slot.dir.io
    let cp = reader.cp_id()
    if io.fail("prepared-next") then return slot.failure(cp, "read failed") end
    match \exhaustive\ reader.next()
    | let err: _SegmentError =>
      slot.failure(cp, "read " + _SegmentReason(err))
    | let _: _ProvisionalRecord =>
      io.after("prepared-record")
      _StepProgress
    | let _: _LedgerReceipt =>
      io.after("prepared-trailer")
      _StepDone
    end

type _OpeningPhase is
  ( None
  | _VerifyingPrefix
  | _CheckingSuccessor
  | _ReadingPreparation
  | _LedgerClosed )

type _OpenResult is
  (_StepProgress | _VerifiedLedger | _StoreLocked | _LedgerClosed | String)

// Each step processes at most one manifest, segment header, record or trailer.
// A successful open transfers the lifetime lock to the verified handle.
class _OpenLedger
  let _path: files.FilePath
  let _expected: _Bytes
  let _ops: (_LedgerOps | None)
  var _phase: _OpeningPhase = None

  new create(
    path: files.FilePath,
    expected: _Bytes,
    ops: (_LedgerOps | None) = None)
  =>
    _path = path
    _expected = expected
    _ops = ops

  fun ref step(): _OpenResult =>
    let result =
      match \exhaustive\ _phase
      | None => _load()
      | let v: _VerifyingPrefix =>
        match \exhaustive\ v.verifier.step()
        | _StepProgress => _StepProgress
        | _StepDone =>
          _phase = _CheckingSuccessor(v)
          _StepProgress
        | _LedgerClosed => "receiver / verify / scan closed"
        | let err: String => err
        end
      | let slot: _CheckingSuccessor =>
        match \exhaustive\ slot.check()
        | let err: String => err
        | None => _finish(slot, None)
        | let scan: _ReadingPreparation =>
          _phase = scan
          _StepProgress
        end
      | let scan: _ReadingPreparation => _read(scan)
      | _LedgerClosed => return _LedgerClosed
      end
    match result
    | _StoreLocked | let _: String => dispose()
    end
    result

  fun ref dispose() =>
    match \exhaustive\ _phase = _LedgerClosed
    | let v: _VerifyingPrefix =>
      v.verifier.dispose()
      v.dir.dispose()
    | let slot: _CheckingSuccessor => slot.dir.dispose()
    | let scan: _ReadingPreparation =>
      scan.slot.close(scan.fd)
      scan.slot.dir.dispose()
    | None | _LedgerClosed => None
    end

  fun ref _load(): (_StepProgress | _StoreLocked | String) =>
    match \exhaustive\ _LedgerStorage._load(_path, _expected, _ops)
    | let err: (_StoreLocked | String) => err
    | (let dir: _LedgerDirectory, let manifest: _LedgerManifest) =>
      _phase = _VerifyingPrefix(dir, manifest)
      _StepProgress
    end

  fun ref _read(scan: _ReadingPreparation)
    : (_StepProgress | _VerifiedLedger | String)
  =>
    match \exhaustive\ scan.step()
    | let r: (_StepProgress | String) => r
    | _StepDone =>
      let slot = scan.slot
      _phase = slot
      if not slot.close(scan.fd) then
        return slot.failure(scan.reader.cp_id(), "close failed")
      end
      _finish(slot, scan.location)
    end

  fun ref _finish(slot: _CheckingSuccessor, at: (_PreparedLocation | None))
    : (_VerifiedLedger | String)
  =>
    // A previous process could have died between rename and directory sync.
    match _LedgerManifestIO.sync(slot.dir, "verified")
    | let err: String => return err
    end
    _phase = _LedgerClosed
    _VerifiedLedger._create(slot.dir, slot.manifest, at)
