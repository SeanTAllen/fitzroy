use crypto = "crypto"
use files = "files"

interface ref _ImageInput
  fun ref read(len: USize): Array[U8] iso^
  fun errno(): files.FileErrNo

// All entries and the position remain provisional until finish succeeds.
class _ImageReader
  let _input: _ImageInput
  embed _cursor: _ImageCursor
  let _empty: _Bytes = []

  new create(
    input: _ImageInput,
    limits: Array[USize] val,
    digest: crypto.Digest)
  =>
    _input = input
    _cursor = _ImageCursor(limits, digest)

  fun ref header(description: String): (_ImageError | None) =>
    try
      _cursor.header(description)?
      let magic = _Image.magic()
      if String.from_array(_take(magic.size())?) != magic then
        _cursor.reject(_ImageInvalid)?
      end
      let size = _length(_take(4)?, 0)?
      if (size == 0) or (size > _Limits.description()) then
        _cursor.reject(_ImageInvalid)?
      end
      if String.from_array(_take(size)?) != description then
        _cursor.reject(_ImageMismatch)?
      end
      _cursor.start(_count()?)
    else _cursor.failure()
    end

  fun position(): U64 => _cursor.position()

  fun ref section(): (U64 | _ImageError) =>
    try
      _cursor.expect_section()?
      let count = _count()?
      _cursor.section(count)?
      count
    else _cursor.failure()
    end

  // Returns a flat 3-tuple to avoid per-entry tuple boxing. Check the
  // third element before reading key or value bytes.
  fun ref entry(): (String, _Bytes, (_ImageError | None)) =>
    try
      _cursor.entry()?
      let sizes = _take(_Image.entry_header_size())?
      let key = _length(sizes, 0)?
      let value = _length(sizes, 4)?
      if (key > _Limits.bytes()) or (value > _Limits.bytes()) then
        _cursor.reject(_ImageInvalid)?
      end
      let key_bytes = _take(key)?
      let val_bytes = _take(value)?
      (String.from_array(key_bytes), val_bytes, None)
    else
      ("", _empty, _cursor.failure())
    end

  fun ref finish(): (_ImageError | None) =>
    try
      let digest = _cursor.finish()?
      if String.from_array(_read(digest.size())?) != String.from_array(digest)
      then
        _cursor.reject(_ImageInvalid)?
      end
      let extra = _input.read(1)
      match _input.errno()
      | files.FileEOF =>
        if extra.size() != 0 then _cursor.reject(_ImageIOError)? end
      | files.FileOK =>
        if extra.size() == 0 then _cursor.reject(_ImageIOError)? end
        _cursor.reject(_ImageInvalid)?
      else _cursor.reject(_ImageIOError)?
      end
    else _cursor.failure()
    end

  fun _length(bytes: _Bytes, offset: USize): USize ? =>
    let raw = bytes.read_u32(offset)?
    (ifdef littleendian then raw.bswap() else raw end).usize()

  fun ref _count(): U64 ? =>
    let raw = _take(8)?.read_u64(0)?
    ifdef littleendian then raw.bswap() else raw end

  fun ref _take(size: USize): _Bytes ? =>
    let bytes = _read(size)?
    _cursor.append(bytes)?
    bytes

  fun ref _read(size: USize): _Bytes ? =>
    if size == 0 then return _empty end
    let first = _part(size)?
    if first.size() == size then return consume first end
    first.reserve(size)
    // File.read allocates the requested length even on a short read.
    // Bound the sum of the requests to three times the field size.
    var previous = first.size()
    while first.size() < size do
      let more: _Bytes = _part((size - first.size()).min(2 * previous))?
      previous = more.size()
      first.copy_from(more, 0, first.size(), more.size())
    end
    consume first

  fun ref _part(size: USize): Array[U8] iso^ ? =>
    let bytes = _input.read(size)
    // A failed file read can return an array of the requested size.
    match _input.errno()
    | files.FileOK =>
      if (bytes.size() == 0) or (bytes.size() > size) then
        _cursor.reject(_ImageIOError)?
      end
    | files.FileEOF => _cursor.reject(_ImageInvalid)?
    else _cursor.reject(_ImageIOError)?
    end
    consume bytes
