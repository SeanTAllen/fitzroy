use buffered = "buffered"
use files = "files"

primitive \nodoc\ _Live
  fun ready(
    dir: files.FilePath,
    epoch: U64,
    head: (_LedgerReceipt | None) = None,
    io: (_LedgerOps | None) = None)
    : _ReadyLedger ?
  =>
    let b = _SegmentFixture.binding()?
    let evidence =
      match \exhaustive\ head
      | let r: _LedgerReceipt => _WorkerDecision.checkpoint(b, epoch, r)
      | None => _WorkerDecision.genesis(b, epoch)
      end
    _Resolution.session(dir, epoch, io)?.reconcile(evidence) as _ReadyLedger

  fun request(receipt: _LedgerReceipt): _LedgerRequest =>
    _LedgerRequest(receipt.binding, receipt.epoch, receipt.cp_id)

  fun decision(r: _LedgerReceipt): _LiveCommit ? =>
    let copy = _LedgerFixture.copy(r)?
    _LiveCommit(request(copy), copy)

  fun start(r: _ReadyLedger, k: _LedgerRequest, quota: U64 = U64.max_value())
    : _WritingLedger ?
  =>
    r.begin(k, quota) as _WritingLedger

  fun commit(p: _PreparedLedger, receipt: _LedgerReceipt): _ReadyLedger ? =>
    p.commit(decision(receipt)?) as _ReadyLedger

  fun seal(
    binding: _LedgerBinding,
    epoch: U64,
    prior: (_LedgerReceipt | None),
    frame: U64,
    position: U64,
    records: Array[_Bytes] val)
    : _LedgerReceipt ?
  =>
    let sealer =
      _Segment.sealer(binding, epoch, prior, U64.max_value()) as _SegmentSealer
    for (index, payload) in records.pairs() do
      let n = index.u64() + 1
      sealer.add(n, frame, n, [payload]) as None
    end
    sealer.finish(position) as _LedgerReceipt

  fun expect(
    s: _History, frame: U64, r: _LedgerReceipt, data: Array[_Bytes] val)
  =>
    s.receipts.push(r)
    s.intervals.push(_ExpectedInterval(r.epoch, frame, r.position, data))

  fun empty(ready': _ReadyLedger, position: U64): _ReadyLedger ? =>
    let s = ready'.state
    let r = seal(s.binding, s.fence, s.head, position, position, [])?
    let k = request(r)
    let p = start(ready', k, 0)?.prepare(k, r) as _PreparedLedger
    commit(p, r)?

class \nodoc\ _LiveCase
  let d: files.FilePath
  let s: _History
  let io: _ResolutionProbe
  let ready: _ReadyLedger
  let k: _LedgerRequest
  let r: _LedgerReceipt

  new create(dir: files.FilePath, epoch: U64 = 3) ? =>
    d = dir
    s = _History(d)?
    io = _ResolutionProbe(d)
    ready = _Live.ready(d, epoch where io = io)?
    r = _Live.seal(s.binding, epoch, None, 2, 4, ["".array(); "abc".array()])?
    k = _Live.request(r)
    _Live.expect(s, 2, r, ["".array(); "abc".array()])
    io.reset()

  fun ref start(): _WritingLedger ? => _Live.start(ready, k, 59)?

  fun ref write(): _WritingLedger ? =>
    let w = start()?
    w.add(k, 1, 2, 1, []) as None
    w.add(k, 2, 2, 2, ["a"; "bc"]) as None
    w

  fun ref prepare(): _PreparedLedger ? =>
    write()?.prepare(k, r) as _PreparedLedger

  fun ref commit(): _ReadyLedger ? => _Live.commit(prepare()?, r)?

// Build expected bytes from the worker's receipt and unsplit records,
// independently of the receiver's buffering and segment writer.
primitive \nodoc\ _LiveImage
  fun apply(r: _LedgerReceipt, frame: U64, data: Array[_Bytes] val): _Bytes =>
    let w = buffered.Writer
    w.write("FZLS\x01")
    w.u64_be(r.epoch)
    w.u64_be(r.cp_id)
    w.u64_be(r.base)
    w.write(r.previous)
    for (i, payload) in data.pairs() do
      w.u64_be(i.u64() + 1)
      w.u64_be(frame)
      w.u64_be(i.u64() + 1)
      w.u32_be(payload.size().u32())
      w.write(payload)
    end
    w.u64_be(0)
    w.u64_be(r.position)
    w.u64_be(r.count)
    w.write(r.digest)
    let bytes = recover trn Array[U8](w.size()) end
    for chunk in w.done().values() do
      let part =
        match \exhaustive\ chunk
        | let text: String => text.array()
        | let raw: _Bytes => raw
        end
      bytes.copy_from(part, 0, bytes.size(), part.size())
    end
    consume bytes
