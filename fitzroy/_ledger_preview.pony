use files = "files"

use @pony_os_lseek[I64](fd: I32, offset: I64, base: I32) if posix

class val _SnapshotInterval
  let epoch: U64
  let cp_id: U64
  let position: U64
  let count: U64

  new val _create(epoch': U64, cp_id': U64, preview: _SegmentPreview) =>
    epoch = epoch'
    cp_id = cp_id'
    position = preview.position
    count = preview.count

class val _SegmentPreview
  let position: U64
  let count: U64
  let _digest: _Bytes

  new val _create(bytes: _Bytes) ? =>
    if bytes.read_u64(0)? != 0 then error end
    position = _u64(bytes, 8)?
    count = _u64(bytes, 16)?
    _digest = bytes.trim(24)

  fun tag _u64(bytes: _Bytes, offset: USize): U64 ? =>
    let raw = bytes.read_u64(offset)?
    ifdef littleendian then raw.bswap() else raw end

  fun matches(receipt: _LedgerReceipt): Bool =>
    (position == receipt.position) and (count == receipt.count) and
      _DigestBytes.equal(_digest, receipt.digest)

// Replay must report the record count and end position before the first
// record. Both fields are in the segment trailer.
primitive _ReadPreview
  fun apply(fd: _OwnedFD, caps: files.FileCaps box, io: _LedgerIO)
    : (_SegmentPreview | String)
  =>
    if not caps(files.FileSeek) then return "missing seek permission" end
    let size: USize = 56
    let start =
      if io.fail("seek") then I64(-1) else _seek(fd, -size.i64(), 2) end
    if start < 0 then return "trailer seek failed" end
    if start < _Segment.header_size().i64() then return "segment too short" end
    if io.fail("preview") then return "trailer read failed" end
    let preview =
      match \exhaustive\ _ExactRead(_FileImageInput(fd, 1), size)
      | let bytes: _Bytes =>
        try _SegmentPreview._create(bytes)?
        else return "invalid trailer"
        end
      | let _: _ReadFailure => return "trailer read failed"
      end
    io.after("preview")
    if io.fail("rewind") or (_seek(fd, 0, 0) != 0) then
      return "rewind failed"
    end
    preview

  fun _seek(fd: _OwnedFD box, offset: I64, base: I32): I64 =>
    ifdef posix then
      var result: I64 = -1
      repeat
        result = @pony_os_lseek(fd.fd(), offset, base)
      until (result >= 0) or (not _StorageUtil.is_eintr()) end
      result
    else -1
    end
