use pt = "pony_test"

class \nodoc\ _TestReconciliationFixture
  let h: pt.TestHelper
  let c: _TestPairDisk
  let l: _TestPairDisk
  let store: _History
  let selected: (_LedgerReceipt | None)
  let extra: (_LedgerReceipt | None)
  let current: (_Bytes | None)
  let prepared: (_Bytes | None)
  let source: (_Bytes | None)
  let roll: Bool

  new create(
    h': pt.TestHelper,
    action: String,
    promoted: Bool = false,
    epoch: U64 = 7,
    position: U64 = 1)
    ?
  =>
    h = h'
    let sample = _PairFixture.counters()?
    let b = sample.right.binding(_TestWorkerFixture.id())?
    let s = _History(_ReceiverFixture.root(h)?, b)?
    store = s
    roll = (action == "roll") or (action == "replace")
    let prior =
      (action == "restore") or (action == "discard") or (action == "replace")
    let pending =
      roll or (action == "abort") or (action == "discard") or
        (action == "only")
    if prior or pending then s.add(7, 1, position, ["first".array()])? end
    if prior and pending then s.add(7, 2, 2, ["second".array()])? end
    let cut: USize = if prior then 1 else 0 end
    let head = s.head(cut)?
    let next =
      if pending then
        if not promoted then
          _WriterFixture.move(s, cut + 1, "attempt.7." + (cut + 1).string())?
        end
        s.receipts(cut)?
      end
    let successor =
      match next
      | let r: _LedgerReceipt => _LedgerPrepared(r)
      end
    s.put(_RestoreLedger(b, 7, head, successor) as _LedgerState)?
    selected = if roll then next else head end
    extra = if not roll then next end
    let f = _PairBytes
    current =
      match head
      | let r: _LedgerReceipt => f.listener(sample.right, r, position)?
      end
    prepared =
      match next
      | let r: _LedgerReceipt if action != "only" =>
        f.listener(sample.right, r, r.position, r.cp_id)?
      end
    source =
      match if roll then prepared else current end
      | let bytes: _Bytes =>
        let r = selected as _LedgerReceipt
        f.connector(sample.left, f.digest(bytes), r.position, r.cp_id)?
      end
    c = _TestPairDisk(h, sample.left, epoch where current = source)?
    l = _TestPairDisk(h, sample.right, epoch, 0, current, prepared)?

  fun ref activate(epoch: U64, io: (_LedgerOps | None) = None)
    : (_RestoredConnector, _RestoredListener) ?
  =>
    let pair = _TestActivation(c, l where b = io)?
    let sum =
      match if roll then prepared else current end
      | let data: _Bytes => _PairBytes.digest(data)
      end
    pair.activate(h, epoch, selected, sum)?

  fun ref files(moved: Bool, removed: Bool) ? =>
    _TestEpoch.file(h, c, "pair.current", source)?
    _TestEpoch.file(h, c, "pair.prepared", None)?
    let expected = if moved then prepared else current end
    _TestEpoch.file(h, l, "pair.current", expected)?
    let pending = if not (removed or moved) then prepared end
    _TestEpoch.file(h, l, "pair.prepared", pending)?

  fun ref locks(epoch: U64, held: Bool) ? =>
    _TestEpoch.disk(h, c, epoch, epoch, held)?
    _TestEpoch.disk(h, l, epoch, 0, held)?

  fun ref verify(epoch: U64) ? =>
    locks(epoch, false)?
    files(roll, true)?
    let next =
      match extra
      | let r: _LedgerReceipt => _LedgerAborted(r)
      end
    _Resolution.check(h, store, epoch, count(), next)?

  fun count(): USize =>
    match selected
    | let r: _LedgerReceipt => r.cp_id.usize()
    else 0
    end
