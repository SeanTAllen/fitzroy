use buffered = "buffered"
use crypto = "crypto"

// The receiver needs the worker's complete receipt. An input position alone
// cannot reveal that the receiver missed the last result for a frame.
class _SegmentWriter
  let _stream: _SegmentSealer

  new _create(stream: _SegmentSealer) => _stream = stream

  fun ref add(
    sequence: U64,
    frame: U64,
    ordinal: U64,
    chunks: Array[ByteSeq] val)
    : (_SegmentError | None)
  =>
    _stream.add(sequence, frame, ordinal, chunks)

  fun ref finish(worker: _LedgerReceipt): (_LedgerReceipt | _SegmentError) =>
    _stream._finish(worker.position, worker)

class _SegmentSealer
  let _header: _SegmentHeader
  embed _interval: _LedgerInterval
  let _digest: crypto.Digest
  let _output: (_ImageOutput | None)
  embed _writer: buffered.Writer = buffered.Writer
  var _closed: Bool = false

  new _create(
    header: _SegmentHeader,
    quota: U64,
    digest: crypto.Digest,
    output: (_ImageOutput | None))
  =>
    _header = header
    _interval = _LedgerInterval(header.base, quota)
    _digest = digest
    _output = output

  fun ref record(frame: U64, chunks: Array[ByteSeq] val)
    : (U64, U64, (_SegmentError | None))
  =>
    if _closed then return (0, 0, _LedgerClosed) end
    (let seq, let ord, let failure) = _interval.coordinates(frame)
    match failure
    | let err: (_LedgerOrder | _LedgerClosed) =>
      _closed = true
      (0, 0, err)
    else (seq, ord, add(seq, frame, ord, chunks))
    end

  fun ref add(
    sequence: U64,
    frame: U64,
    ordinal: U64,
    chunks: Array[ByteSeq] val)
    : (_SegmentError | None)
  =>
    if _closed then return _LedgerClosed end
    _closed = true
    (let size, let failure) = _interval.add(sequence, frame, ordinal, chunks)
    match failure
    | let err: _LedgerIntervalError => return err
    end
    _writer.u64_be(sequence)
    _writer.u64_be(frame)
    _writer.u64_be(ordinal)
    _writer.u32_be(size.u32())
    _writer.reserve_chunks(1 + chunks.size())
    let parts = _writer.done()
    parts.append(chunks)
    let data: Array[ByteSeq] val = consume parts
    try
      for part in data.values() do
        if part.size() > 0 then _digest.append(part)? end
      end
    else return _SegmentDigestError
    end
    match _output
    | let out: _ImageOutput =>
      if not out.writev(data) then return _SegmentIOError end
    end
    _closed = false
    None

  fun ref finish(position: U64): (_LedgerReceipt | _SegmentError) =>
    _finish(position, None)

  fun ref _finish(position: U64, worker: (_LedgerReceipt | None))
    : (_LedgerReceipt | _SegmentError)
  =>
    if _closed then return _LedgerClosed end
    _closed = true
    let count =
      match \exhaustive\ _interval.finish(position)
      | (_, let total: U64) => total
      | let err: (_LedgerOrder | _LedgerClosed) => return err
      end
    // Sequence zero ends the records, including an interval with no results.
    _writer.u64_be(0)
    _writer.u64_be(position)
    _writer.u64_be(count)
    let trailer: Array[ByteSeq] trn = _writer.done()
    let sum =
      try
        for part in trailer.values() do _digest.append(part)? end
        _digest.final()?
      else return _SegmentDigestError
      end
    let receipt = _header.receipt(position, count, sum)
    match worker
    | let r: _LedgerReceipt =>
      if not receipt.matches(r) then return _LedgerMismatch end
    end
    match _output
    | let out: _ImageOutput =>
      trailer.push(sum)
      if not out.writev(consume trailer) then return _SegmentIOError end
    end
    receipt
