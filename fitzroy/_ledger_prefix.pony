class _PrefixFile
  let fd: _OwnedFD
  let reader: _SegmentReader
  let preview: (_SegmentPreview | None)

  new create(
    fd': _OwnedFD,
    reader': _SegmentReader,
    preview': (_SegmentPreview | None))
  =>
    fd = fd'
    reader = reader'
    preview = preview'

type _PrefixResult is
  ( _StepProgress
  | _SnapshotInterval
  | _ProvisionalRecord
  | _StepDone
  | _LedgerClosed
  | String )

// The directory belongs to the caller. Only the active segment belongs to
// this pass. In particular, a retired verifier cannot close a replay file.
class _PrefixScan
  let _dir: _LedgerDirectory
  let _head: (_LedgerReceipt | None)
  let _replay: Bool
  var _prior: (_LedgerReceipt | None) = None
  var _file: (_PrefixFile | None | _LedgerClosed) = None

  new create(dir: _LedgerDirectory, manifest: _LedgerManifest, replay: Bool) =>
    _dir = dir
    _head =
      match \exhaustive\ manifest
      | let s: _LedgerState => s.head
      | let _: _UnboundLedger => None
      end
    _replay = replay

  fun ref dispose() =>
    match _file = _LedgerClosed
    | let active: _PrefixFile => _close(active.fd)
    end

  fun ref step(): _PrefixResult =>
    if _file is _LedgerClosed then return _LedgerClosed end
    if _dir.fd.fd() < 0 then
      dispose()
      return "receiver / prefix / directory closed"
    end
    match \exhaustive\ _head
    | None =>
      dispose()
      _StepDone
    | let target: _LedgerReceipt =>
      let result =
        match _file
        | let active: _PrefixFile => _next(active, target)
        else _open(target)
        end
      match result
      | _StepDone | let _: String => dispose()
      end
      result
    end

  fun ref _open(target: _LedgerReceipt)
    : (_StepProgress | _SnapshotInterval | String)
  =>
    let cp =
      match _prior
      | let p: _LedgerReceipt =>
        try p.cp_id +? 1
        else return _error(p.cp_id, "checkpoint exhausted")
        end
      else U64(1)
      end
    let io = _dir.io
    if io.fail("segment-open") then return _error(cp, "open failed") end
    let name = _LedgerNames.committed(cp)
    (let fd, let size) =
      match \exhaustive\
        _StorageUtil.open_regular_sized(_dir.dir, _dir.fd, name)
      | let _: String => return _error(cp, "open failed")
      | (let opened: _OwnedFD, let n: USize) => (opened, n)
      end
    io.after("segment-open")
    match \exhaustive\ _start(fd, size, target.binding)
    | let err: String =>
      _close(fd)
      _error(cp, err)
    | let active: _PrefixFile =>
      _file = active
      io.after("header")
      match \exhaustive\ active.preview
      | let p: _SegmentPreview =>
        _SnapshotInterval._create(active.reader.epoch(), cp, p)
      | None => _StepProgress
      end
    end

  fun ref _start(fd: _OwnedFD, size: USize, binding: _LedgerBinding)
    : (_PrefixFile | String)
  =>
    let io = _dir.io
    let preview =
      if _replay then
        match \exhaustive\ _ReadPreview(fd, _dir.dir.path.caps, io)
        | let err: String => return err
        | let p: _SegmentPreview => p
        end
      end
    if io.fail("header") then return "header read failed" end
    // The size only limits prefetch. The reader still checks EOF.
    let input = _FileImageInput(fd, size)
    match \exhaustive\ _Segment.after(input, binding, _prior)
    | let err: _SegmentError => "header " + _SegmentReason(err)
    | let reader: _SegmentReader => _PrefixFile(fd, reader, preview)
    end

  fun ref _next(active: _PrefixFile, target: _LedgerReceipt)
    : (_StepProgress | _ProvisionalRecord | _StepDone | String)
  =>
    let cp = active.reader.cp_id()
    let io = _dir.io
    if io.fail("next") then return _error(cp, "read failed") end
    match \exhaustive\ active.reader.next()
    | let err: _SegmentError => _error(cp, "read " + _SegmentReason(err))
    | let record: _ProvisionalRecord =>
      io.after("record")
      if _replay then record else _StepProgress end
    | let receipt: _LedgerReceipt =>
      _file = None
      if not _close(active.fd) then return _error(cp, "close failed") end
      io.after("trailer")
      match active.preview
      | let p: _SegmentPreview =>
        if not p.matches(receipt) then
          return _error(cp, "trailer changed")
        end
      end
      if cp == target.cp_id then
        if not target.matches(receipt) then
          return _error(cp, "committed receipt mismatch")
        end
        _StepDone
      else
        _prior = receipt
        _StepProgress
      end
    end

  fun ref _close(fd: _OwnedFD): Bool =>
    let closed = fd.close_checked()
    _dir.io.after("segment-close")
    closed and (not _dir.io.fail("segment-close"))

  fun _error(cp: U64, message: String): String =>
    let pass = if _replay then "replay" else "verify" end
    "receiver / " + pass + " / " + cp.string() + " / " + message

primitive _SegmentReason
  fun apply(problem: _SegmentError): String =>
    match \exhaustive\ problem
    | _SegmentVersion => "unsupported version"
    | _SegmentIOError => "I/O error"
    | _SegmentDigestError => "digest failed"
    | _LedgerInvalid => "invalid data"
    | _LedgerMismatch => "mismatch"
    | _LedgerStale => "stale epoch"
    | _LedgerExhausted => "checkpoint exhausted"
    | _LedgerClosed => "segment closed"
    | _LedgerOrder => "out of order"
    | _LedgerQuota => "quota exceeded"
    | _MeasureRecordTooLarge => "record too large"
    | _MeasureTooManyBuffers => "too many buffers"
    end

// A writer still needs to check the successor and its durability after
// this pass. Only the committed prefix through the supplied head is known.
class _PrefixVerifier
  embed _scan: _PrefixScan

  new create(dir: _LedgerDirectory, manifest: _LedgerManifest) =>
    _scan = _PrefixScan(dir, manifest, false)

  fun ref step(): (_StepProgress | _StepDone | _LedgerClosed | String) =>
    match \exhaustive\ _scan.step()
    | let r: (_StepProgress | _StepDone | _LedgerClosed | String) => r
    | let _: (_SnapshotInterval | _ProvisionalRecord) =>
      _Unreachable()
      dispose()
      "receiver / verify / unexpected output"
    end

  fun ref dispose() => _scan.dispose()
