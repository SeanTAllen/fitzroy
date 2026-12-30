use buffered = "buffered"
use crypto = "crypto"
use files = "files"

interface ref _ImageInput
  fun ref read(len: USize): Array[U8] iso^
  fun errno(): files.FileErrNo

// All entries, position, and v2 metadata remain provisional until finish
// succeeds.
class _ImageReader
  let _input: _ImageInput
  embed _cursor: _ImageCursor
  let _empty: _Bytes = []
  var _meta: (_ImageMeta | None) = None
  var _finished_digest: (_Bytes | None) = None

  new create(
    input: _ImageInput,
    limits: Array[USize] val,
    digest': (crypto.Digest | None))
  =>
    _input = input
    _cursor = _ImageCursor(limits, digest')

  fun meta(): (_ImageMeta | None) => _meta
  fun digest(): (_Bytes | None) => _finished_digest

  fun ref _read_prefix(magic: String, description: String) ? =>
    _cursor.header(description)?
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

  fun ref header(description: String): (_ImageError | None) =>
    try
      _read_prefix(_Image.magic(), description)?
      _cursor.start(_count()?)
    else _cursor.failure()
    end

  fun ref header_v2(description: String, role: _CoordRole)
    : (_ImageError | None)
  =>
    try
      _read_prefix(_Image.magic_v2(), description)?
      let trailer = _take(57)?
      let pos = _u64(trailer, 0)?
      let cp_id = _u64(trailer, 8)?
      let commit_epoch = _u64(trailer, 16)?
      let role_byte = trailer(24)?
      let peer_digest = trailer.trim(25, 57)
      if role_byte != _CoordRoleByte(role) then
        _cursor.reject(_ImageInvalid)?
      end
      let parsed = _ImageMeta(cp_id, pos, commit_epoch, peer_digest)
      if not parsed.valid_for(role) then
        _cursor.reject(_ImageInvalid)?
      end
      _meta = parsed
      _cursor.start(pos)
    else _cursor.failure()
    end

  // Keep the receipt provisional until the same reader verifies EOF.
  fun ref _header_committed(spec: _CommittedSpec, saved: _WorkerEpoch)
    : (_LedgerReceipt | _ImageError)
  =>
    try
      _read_prefix(_CommittedImage.magic(), spec.description)?
      let pos = _count()?
      let cp_id = _count()?
      let epoch = _count()?
      let lineage = _take(16)?
      if (epoch == 0) or (epoch > saved.epoch) or
        (not _DigestBytes.equal(lineage, saved.lineage))
      then
        _cursor.reject(_ImageInvalid)?
      end
      _read_receipt(
        spec.binding(lineage)?, pos, cp_id, epoch, spec.replay.windowed)?
    else _cursor.failure()
    end

  fun ref _read_receipt(
    binding: _LedgerBinding,
    pos: U64,
    cp_id: U64,
    epoch: U64,
    windowed: Bool = false)
    : _LedgerReceipt ?
  =>
    let r: buffered.Reader = buffered.Reader
    r.append(_take(_ReceiptBytes.size())?)
    let receipt =
      try _ReceiptBytes.read(r, binding)?
      else
        _cursor.reject(_ImageInvalid)?
        error
      end
    if (not receipt.valid()) or (receipt.terminal() and not windowed) or
      (windowed and (pos == U64.max_value())) or
      (receipt.position != pos) or (receipt.cp_id != cp_id) or
      (receipt.epoch != epoch)
    then
      _cursor.reject(_ImageInvalid)?
    end
    _cursor.start(pos)
    receipt

  fun ref _header_pair(spec: _CommittedCoordSpec, saved: _EpochRecord)
    : (_ImageMeta | _LedgerReceipt | _ImageError)
  =>
    try
      _read_prefix(_PairImage.magic(), spec.description)?
      let pos = _count()?
      let cp_id = _count()?
      let epoch = _count()?
      let role = _take(1)?(0)?
      let cluster = _take(16)?
      if (role != _CoordRoleByte(spec.role)) or
        (not _DigestBytes.equal(cluster, saved.cluster_id)) or
        (cp_id == 0) or (pos < cp_id) or (epoch == 0) or (epoch > saved.epoch)
      then
        _cursor.reject(_ImageInvalid)?
      end
      match \exhaustive\ spec.role
      | _CoordConnectorRole =>
        if epoch > saved.min_peer_epoch then _cursor.reject(_ImageInvalid)? end
        let decision = _ImageMeta(cp_id, pos, epoch, _take(32)?)
        _cursor.start(pos)
        decision
      | _CoordListenerRole =>
        _read_receipt(spec.binding(cluster)?, pos, cp_id, epoch)?
      end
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
      let computed = _cursor.finish()?
      if not _DigestBytes.equal(_read(computed.size())?, computed) then
        _cursor.reject(_ImageInvalid)?
      end
      match _ExactRead.eof(_input)
      | let err: _ReadFailure => _cursor.reject(err)?
      end
      _finished_digest = computed
      None
    else _cursor.failure()
    end

  fun _length(bytes: _Bytes, offset: USize): USize ? =>
    let raw = bytes.read_u32(offset)?
    (ifdef littleendian then raw.bswap() else raw end).usize()

  fun _u64(bytes: _Bytes, offset: USize): U64 ? =>
    let raw = bytes.read_u64(offset)?
    ifdef littleendian then raw.bswap() else raw end

  fun ref _count(): U64 ? =>
    _u64(_take(8)?, 0)?

  fun ref _take(size: USize): _Bytes ? =>
    let bytes = _read(size)?
    _cursor.append(bytes)?
    bytes

  fun ref _read(size: USize): _Bytes ? =>
    if size == 0 then return _empty end
    match \exhaustive\ _ExactRead(_input, size)
    | let data: _Bytes => data
    | let err: _ReadFailure =>
      _cursor.reject(err)?
      error
    end

type _ReadFailure is (_ImageInvalid | _ImageIOError)

primitive _ExactRead
  fun apply(input: _ImageInput, size: USize): (_Bytes | _ReadFailure) =>
    if size == 0 then return recover val Array[U8] end end
    let first = input.read(size)
    match _check(input.errno(), size, first.size())
    | let err: _ReadFailure => return err
    end
    if first.size() == size then return consume first end
    first.reserve(size)
    // File.read allocates the requested length even on a short read.
    // Bound the sum of the requests to three times the field size.
    var previous = first.size()
    while first.size() < size do
      let request = (size - first.size()).min(2 * previous)
      let more: _Bytes = input.read(request)
      match _check(input.errno(), request, more.size())
      | let err: _ReadFailure => return err
      end
      previous = more.size()
      first.copy_from(more, 0, first.size(), more.size())
    end
    consume first

  fun eof(input: _ImageInput): (_ReadFailure | None) =>
    let extra = input.read(1)
    match input.errno()
    | files.FileEOF =>
      if extra.size() != 0 then return _ImageIOError end
      None
    | files.FileOK =>
      if extra.size() == 0 then return _ImageIOError end
      _ImageInvalid
    else _ImageIOError
    end

  fun _check(errno: files.FileErrNo, requested: USize, got: USize)
    : (_ReadFailure | None)
  =>
    // A failed file read can return an array of the requested size.
    match errno
    | files.FileOK =>
      if (got == 0) or (got > requested) then return _ImageIOError end
      None
    | files.FileEOF => _ImageInvalid
    else _ImageIOError
    end
