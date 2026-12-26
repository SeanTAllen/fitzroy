use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestResolutionHistory is pt.UnitTest
  fun name(): String => "ledger/resolution/history"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    for cut in [as USize: 0; 1].values() do
      for mode in ["none"; "abort"; "attempt"; "promoted"].values() do
        for commit in [true; false].values() do
          _ResolveCase(h, root, cut, mode, commit, 42)?
        end
      end
    end
    let gen = recover pt.Generators.u16() end
    h.for_all[U16](gen)(
      {(sample, check)(root) =>
        let cut = sample.usize() % 4
        let mode = if (sample and 4) == 0 then "attempt" else "promoted" end
        try _ResolveCase(check, root, cut, mode, (sample and 8) == 0, sample)?
        else check.fail("unexpected recovery result")
        end
      })?

primitive \nodoc\ _ResolveCase
  fun apply(
    h: _SnapCheck,
    root: files.FilePath,
    cut: USize,
    mode: String,
    commit: Bool,
    sample: U16)
    ?
  =>
    let d = files.FilePath.mkdtemp(root, "resolve")?
    let s = _History(d)?
    var i: USize = 0
    while i <= cut do
      let frame = (3 * i.u64()) + 1
      let data: _Bytes = [sample.u8(); 0; i.u8()]
      let records: Array[_Bytes] val =
        match (sample >> ((2 * i) + 4).u16()) and 3
        | 0 => []
        | 1 => ["".array()]
        | 2 => [data]
        else [data; "".array()]
        end
      s.add(i.u64() + 1, frame, frame + 2, records)?
      i = i + 1
    end
    let receipt = s.receipts(cut)?
    let name: String =
      "attempt." + (cut + 1).string() + "." + (cut + 1).string()
    let file = s.file(cut + 1)?
    let bytes = _ReadAllBytes(file)?
    let next =
      match mode
      | "none" =>
        if not file.remove() then error end
        None
      | "promoted" => _LedgerPrepared(receipt)
      | "attempt" =>
        _WriterFixture.move(s, cut + 1, name)?
        _LedgerPrepared(receipt)
      | "abort" =>
        _WriterFixture.move(s, cut + 1, name)?
        _LedgerAborted(receipt)
      else error
      end
    s.publish(cut, next)?
    let epoch = U64(101) + (sample.u64() >> 12)
    if epoch > 101 then _Resolution.session(d, 101)?.dispose() end
    let io = _ResolutionProbe(d)
    let waiting = _Resolution.session(d, epoch, io)?
    _CheckManifest.check(
      h, s.binding, epoch, s.head(cut)?, next, waiting.state)?
    let verified = if commit then cut + 1 else cut end
    let worker = _Resolution.decision(s, epoch, verified)?
    let result = waiting.reconcile(worker)
    let prepared = (mode == "attempt") or (mode == "promoted")
    if (commit and (not prepared)) or ((not commit) and (mode == "promoted"))
    then
      h.assert_true(result is _LedgerDiverged)
      io.idle(h)
      let at = if mode == "promoted" then _Promoted end
      _Resolution.check(h, s, epoch, cut, next, at)?
      if mode == "promoted" then
        h.assert_array_eq[U8](bytes, _ReadAllBytes(file)?)
        _Resolution.recover_at(s, epoch + 1, cut + 1)?.dispose()
        _Resolution.check(h, s, epoch + 1, cut + 1, None)?
      end
      return
    end
    let ready = result as _ReadyLedger
    h.assert_true(_WriterFixture.held(d))
    ready.dispose()
    let last =
      if commit then
        h.assert_array_eq[U8](bytes, _ReadAllBytes(file)?)
        h.assert_eq[Bool](mode == "attempt", io.tried("promote"))
        None
      elseif mode == "attempt" then
        h.assert_false(file.exists())
        _LedgerAborted(receipt)
      else
        io.idle(h)
        next
      end
    h.assert_false(_ReceiverFixture.path(d, name)?.exists())
    h.assert_true(io.locked)
    _CheckManifest.check(
      h, s.binding, epoch, s.head(verified)?, last, ready.state)?
    _Resolution.check(h, s, epoch, verified, last)?
