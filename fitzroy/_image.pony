use crypto = "crypto"

primitive _ImageIOError
primitive _ImageDigestError
primitive _ImageInvalid
primitive _ImageMismatch
primitive _ImageOrderError

type _ImageError is
  ( _ImageIOError | _ImageDigestError | _ImageInvalid | _ImageMismatch
    | _ImageOrderError )

// FZCP, version, description length, description, and number of
// completed input frames. One section per keyed stage follows in
// application order. Images store keys and state unencrypted and end
// with an unkeyed SHA-256 digest that detects corruption or truncation.
// The digest does not authenticate against tampering. Protect
// checkpoint storage against unauthorized writes.
primitive _Image
  fun magic(): String => "FZCP\x01"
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

// The reader and writer follow the same section order. A failed
// operation can leave a partial record on disk. Never resume it.
class _ImageCursor
  let _limits: Array[USize] val
  let _digest: crypto.Digest
  var _position: U64 = 0
  var _started: Bool = false
  var _stage: USize = 0
  var _remaining: U64 = 0
  var _closed: Bool = false
  var _failure: (_ImageError | None) = None

  new create(limits: Array[USize] val, digest: crypto.Digest) =>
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
    try _digest.append(data)? else reject(_ImageDigestError)? end

  fun ref finish(): _Bytes ? =>
    _active()?
    if (_remaining != 0) or (_stage != _limits.size()) then error end
    _closed = true
    try _digest.final()?
    else
      reject(_ImageDigestError)?
      error
    end
