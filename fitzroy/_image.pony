use crypto = "crypto"

primitive _ImageIOError
primitive _ImageDigestError
primitive _ImageInvalid
primitive _ImageMismatch
primitive _ImageOrderError

type _ImageError is
  ( _ImageIOError | _ImageDigestError | _ImageInvalid | _ImageMismatch
    | _ImageOrderError )

class val _ImageMeta
  let cp_id: U64
  let position: U64
  let commit_epoch: U64
  let peer_digest: _Bytes

  new val create(
    cp_id': U64,
    position': U64,
    commit_epoch': U64,
    peer_digest': _Bytes)
  =>
    cp_id = cp_id'
    position = position'
    commit_epoch = commit_epoch'
    peer_digest = peer_digest'

  fun valid_for(role: _CoordRole): Bool =>
    if (cp_id == 0) or (position == 0) or (commit_epoch == 0) then
      return false
    end
    if peer_digest.size() != 32 then return false end
    match \exhaustive\ role
    | _CoordConnectorRole => true
    | _CoordListenerRole => _DigestBytes.is_zero(peer_digest)
    end

  fun matches_position(other: _ImageMeta): Bool =>
    (cp_id == other.cp_id) and (position == other.position) and
      (commit_epoch == other.commit_epoch)

  fun matches(other: _ImageMeta): Bool =>
    matches_position(other) and
      _DigestBytes.equal(peer_digest, other.peer_digest)

  fun follows(prev: (_ImageMeta | None)): Bool =>
    match \exhaustive\ prev
    | None => cp_id == 1
    | let base: _ImageMeta =>
      let next_ok = try (base.cp_id +? 1) == cp_id else false end
      next_ok and (position > base.position) and
        (commit_epoch >= base.commit_epoch)
    end

primitive _DigestBytes
  fun zero(): _Bytes =>
    recover val Array[U8].init(0, 32) end

  fun is_zero(bytes: _Bytes): Bool =>
    if bytes.size() != 32 then return false end
    var i: USize = 0
    while i < 32 do
      try
        if bytes(i)? != 0 then return false end
      else
        _Unreachable()
        return false
      end
      i = i + 1
    end
    true

  fun equal(a: _Bytes, b: _Bytes): Bool =>
    crypto.ConstantTimeCompare(a, b)

  fun sha256(data: String): _Bytes ? =>
    crypto.Digest.sha256()? .> append(data)?.final()?

// v1 (FZCP\x01): magic, description length, description, and completed
// input frame position, followed by one section per keyed stage in
// application order. v2 (FZCP\x02): appends cp_id, commit_epoch, worker
// role byte, and 32-byte peer_digest after position, followed by one
// section per keyed stage owned by that worker. Images store keys and
// state unencrypted and end with an unkeyed SHA-256 digest that detects
// corruption or truncation. The digest does not authenticate against
// tampering. Protect checkpoint storage against unauthorized writes.
primitive _Image
  fun magic(): String => "FZCP\x01"
  fun magic_v2(): String => "FZCP\x02"
  fun section_header_size(): USize => 8
  fun entry_header_size(): USize => 8

  fun writer(
    output: _ImageOutput,
    description: String,
    limits: Array[USize] val,
    position: U64)
    : (_ImageWriter | _ImageError)
  =>
    try
      let stream = _ImageWriter(output, limits, crypto.Digest.sha256()?)
      match stream.header(description, position)
      | let problem: _ImageError => problem
      else stream
      end
    else _ImageDigestError
    end

  fun writer_v2(
    output: _ImageOutput,
    description: String,
    limits: Array[USize] val,
    meta: _ImageMeta,
    role: _CoordRole)
    : (_ImageWriter | _ImageError)
  =>
    try
      let stream = _ImageWriter(output, limits, crypto.Digest.sha256()?)
      match stream.header_v2(description, meta, role)
      | let problem: _ImageError => problem
      else stream
      end
    else _ImageDigestError
    end

  fun reader(
    input: _ImageInput,
    description: String,
    limits: Array[USize] val)
    : (_ImageReader | _ImageError)
  =>
    try
      let stream = _ImageReader(input, limits, crypto.Digest.sha256()?)
      match stream.header(description)
      | let problem: _ImageError => problem
      else stream
      end
    else _ImageDigestError
    end

  fun reader_v2(
    input: _ImageInput,
    description: String,
    limits: Array[USize] val,
    role: _CoordRole)
    : (_ImageReader | _ImageError)
  =>
    try
      let stream = _ImageReader(input, limits, crypto.Digest.sha256()?)
      match stream.header_v2(description, role)
      | let problem: _ImageError => problem
      else stream
      end
    else _ImageDigestError
    end

  // Reads only the header; does not verify the body, SHA-256 digest, or EOF.
  fun probe_v2(
    input: _ImageInput,
    description: String,
    role: _CoordRole)
    : (_ImageMeta | _ImageError)
  =>
    let empty_limits: Array[USize] val = []
    let stream = _ImageReader(input, empty_limits, None)
    match stream.header_v2(description, role)
    | let problem: _ImageError => problem
    else
      match stream.meta()
      | let found: _ImageMeta => found
      else
        _Unreachable()
        _ImageInvalid
      end
    end

// The reader and writer follow the same section order. A failed
// operation can leave a partial record on disk. Never resume it.
class _ImageCursor
  let _limits: Array[USize] val
  let _digest: (crypto.Digest | None)
  var _position: U64 = 0
  var _started: Bool = false
  var _stage: USize = 0
  var _remaining: U64 = 0
  var _closed: Bool = false
  var _failure: (_ImageError | None) = None

  new create(limits: Array[USize] val, digest: (crypto.Digest | None)) =>
    _limits = limits
    _digest = digest

  fun position(): U64 => _position

  fun ref reject(reason: _ImageError) ? =>
    if _failure is None then _failure = reason end
    error

  fun ref failure(): _ImageError =>
    match _failure
    | let problem: _ImageError => problem
    else
      _failure = _ImageOrderError
      _ImageOrderError
    end

  fun ref header(description: String) ? =>
    if _started or (_failure isnt None) then error end
    if (description.size() == 0) or
      (description.size() > _Limits.description())
    then
      reject(_ImageInvalid)?
    end
    _started = true

  fun ref start(position': U64) => _position = position'

  fun ref _active() ? =>
    if (not _started) or _closed or (_failure isnt None) then error end

  fun ref expect_section() ? =>
    _active()?
    if (_remaining != 0) or (_stage >= _limits.size()) then error end

  fun ref section(count: U64) ? =>
    if (count > _limits(_stage)?.u64()) or
      ((_position == 0) and (count != 0))
    then
      reject(_ImageInvalid)?
    end
    _remaining = count
    _stage = _stage + 1

  fun ref entry() ? =>
    _active()?
    if _remaining == 0 then error end
    _remaining = _remaining - 1

  fun ref append(data: ByteSeq) ? =>
    match \exhaustive\ _digest
    | let digest: crypto.Digest =>
      try digest.append(data)? else reject(_ImageDigestError)? end
    | None => None
    end

  fun ref finish(): _Bytes ? =>
    _active()?
    if (_remaining != 0) or (_stage != _limits.size()) then error end
    _closed = true
    match \exhaustive\ _digest
    | let digest: crypto.Digest =>
      try digest.final()?
      else
        reject(_ImageDigestError)?
        error
      end
    | None =>
      reject(_ImageOrderError)?
      error
    end
