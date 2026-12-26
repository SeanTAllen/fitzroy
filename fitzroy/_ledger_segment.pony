use buffered = "buffered"
use crypto = "crypto"

primitive _SegmentVersion
primitive _SegmentIOError
primitive _SegmentDigestError

type _SegmentError is
  ( _SegmentVersion
  | _SegmentIOError
  | _SegmentDigestError
  | _LedgerInvalid
  | _LedgerMismatch
  | _LedgerStale
  | _LedgerExhausted
  | _LedgerIntervalError )

// The header identifies the predecessor before a reader pulls any records.
// The digest covers the binding and the entire segment up to the digest.
class val _SegmentHeader
  let binding: _LedgerBinding
  let epoch: U64
  let cp_id: U64
  let base: U64
  let previous: _Bytes

  new val create(
    binding': _LedgerBinding,
    epoch': U64,
    cp_id': U64,
    base': U64,
    previous': _Bytes)
  =>
    binding = binding'
    epoch = epoch'
    cp_id = cp_id'
    base = base'
    previous = previous'

  fun bytes(): _Bytes =>
    let w: buffered.Writer = buffered.Writer
    w.write("FZLS\x01")
    w.u64_be(epoch)
    w.u64_be(cp_id)
    w.u64_be(base)
    w.write(previous)
    let out = recover trn String(w.size()) end
    for part in w.done().values() do out.append(part) end
    let result: String val = consume out
    result.array()

  fun digest(header: _Bytes): crypto.Digest ? =>
    let w: buffered.Writer = buffered.Writer
    w.write(binding.receiver)
    w.write(binding.lineage)
    w.u32_be(binding.stream.size().u32())
    w.write(binding.stream)
    w.u32_be(binding.schema.size().u32())
    w.write(binding.schema)
    let sum = crypto.Digest.sha256()?
    for part in w.done().values() do sum.append(part)? end
    sum.append(header)?
    sum

  fun val receipt(position: U64, count: U64, sum: _Bytes): _LedgerReceipt =>
    _LedgerReceipt(binding, epoch, cp_id, base, previous, position, count, sum)

primitive _Segment
  fun header_size(): USize => 61

  fun sealer(
    binding: _LedgerBinding,
    epoch: U64,
    head: (_LedgerReceipt | None),
    quota: U64)
    : (_SegmentSealer | _SegmentError)
  =>
    _start(None, binding, epoch, head, quota)

  fun writer(
    output: _ImageOutput,
    binding: _LedgerBinding,
    epoch: U64,
    head: (_LedgerReceipt | None),
    quota: U64)
    : (_SegmentWriter | _SegmentError)
  =>
    match \exhaustive\ _start(output, binding, epoch, head, quota)
    | let stream: _SegmentSealer => _SegmentWriter._create(stream)
    | let err: _SegmentError => err
    end

  fun _start(
    output: (_ImageOutput | None),
    binding: _LedgerBinding,
    epoch: U64,
    head: (_LedgerReceipt | None),
    quota: U64)
    : (_SegmentSealer | _SegmentError)
  =>
    match _check_head(binding, head)
    | let err: _SegmentError => return err
    end
    match \exhaustive\ _next(binding, epoch, head)
    | let err: _SegmentError => err
    | let header: _SegmentHeader =>
      let bytes = header.bytes()
      let sum = try header.digest(bytes)? else return _SegmentDigestError end
      match output
      | let out: _ImageOutput =>
        if not out.writev([bytes]) then return _SegmentIOError end
      end
      _SegmentSealer._create(header, quota, sum, output)
    end

  fun expected(input: _ImageInput, receipt: _LedgerReceipt)
    : (_SegmentReader | _SegmentError)
  =>
    if not receipt.valid() then return _LedgerInvalid end
    let header =
      _SegmentHeader(
        receipt.binding,
        receipt.epoch,
        receipt.cp_id,
        receipt.base,
        receipt.previous)
    match \exhaustive\ _header(input)
    | let err: _SegmentError => err
    | let bytes: _Bytes => _open(input, bytes, header, receipt)
    end

  // A replacement after an abort can also follow the same head. For committed
  // replay, verify the chain through the captured manifest's head receipt.
  fun after(
    input: _ImageInput,
    binding: _LedgerBinding,
    head: (_LedgerReceipt | None))
    : (_SegmentReader | _SegmentError)
  =>
    match _check_head(binding, head)
    | let err: _SegmentError => return err
    end
    match \exhaustive\ _header(input)
    | let err: _SegmentError => err
    | let bytes: _Bytes =>
      let raw =
        try bytes.read_u64(5)?
        else
          _Unreachable()
          return _LedgerInvalid
        end
      let epoch = ifdef littleendian then raw.bswap() else raw end
      match \exhaustive\ _next(binding, epoch, head)
      | let problem: _SegmentError => problem
      | let h: _SegmentHeader => _open(input, bytes, h, None)
      end
    end

  fun _check_head(binding: _LedgerBinding, head: (_LedgerReceipt | None))
    : (_SegmentError | None)
  =>
    match head
    | let h: _LedgerReceipt =>
      if not binding.matches(h.binding) then return _LedgerMismatch end
      if not h.valid() then return _LedgerInvalid end
      if (h.cp_id == U64.max_value()) or (h.position == U64.max_value()) then
        return _LedgerExhausted
      end
    end
    None

  fun _next(
    binding: _LedgerBinding,
    epoch: U64,
    head: (_LedgerReceipt | None))
    : (_SegmentHeader | _SegmentError)
  =>
    if epoch == 0 then return _LedgerInvalid end
    match \exhaustive\ head
    | None => _SegmentHeader(binding, epoch, 1, 0, _DigestBytes.zero())
    | let h: _LedgerReceipt =>
      if epoch < h.epoch then return _LedgerStale end
      try _SegmentHeader(binding, epoch, h.cp_id +? 1, h.position, h.digest)
      else
        _Unreachable()
        _LedgerExhausted
      end
    end

  fun _header(input: _ImageInput): (_Bytes | _SegmentError) =>
    match \exhaustive\ _ExactRead(input, header_size())
    | _ImageInvalid => _LedgerInvalid
    | _ImageIOError => _SegmentIOError
    | let data: _Bytes =>
      if String.from_array(data.trim(0, 4)) != "FZLS" then
        return _LedgerInvalid
      end
      try
        if data(4)? != 1 then return _SegmentVersion end
      else _Unreachable()
      end
      data
    end

  fun _open(
    input: _ImageInput,
    bytes: _Bytes,
    header: _SegmentHeader,
    receipt: (_LedgerReceipt | None))
    : (_SegmentReader | _SegmentError)
  =>
    if not _DigestBytes.equal(bytes, header.bytes()) then
      return _LedgerMismatch
    end
    let sum = try header.digest(bytes)? else return _SegmentDigestError end
    _SegmentReader._create(input, header, receipt, sum)
