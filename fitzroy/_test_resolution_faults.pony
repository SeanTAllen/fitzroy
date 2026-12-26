use pt = "pony_test"

class \nodoc\ iso _TestResolutionFaults is pt.UnitTest
  fun name(): String => "ledger/resolution/faults"

  fun apply(h: pt.TestHelper) ? =>
    _repeat(h, true)?
    _repeat(h, false)?
    for phase in ["fence"; "head"; "abort"; "cleanup"].values() do
      let steps = Array[String]
      if phase == "cleanup" then
        steps.append(["reclaim-aborted"; "reclaim-scratch"; "reclaimed"])
      else
        if phase == "head" then
          steps.append(["promotion-stat"; "promote"; "promoted"])
        end
        for op in
          [ "clean"; "create"; "write"; "flush"; "sync"; "close"; "rename"
            "publish" ].values()
        do
          steps.push(phase + "-" + op)
        end
        if phase == "abort" then steps.append(["drop-attempt"; "dropped"]) end
      end
      let prefix = Array[String]
      for point in steps.values() do
        prefix.push(point)
        _case(h, phase, point, prefix)?
      end
      if phase != "cleanup" then _case(h, phase, "", prefix)? end
    end

  fun _repeat(h: pt.TestHelper, commit: Bool) ? =>
    let d = _ReceiverFixture.root(h)?
    let s = _WriterFixture.seed(d, false)?
    _Resolution.recover_at(s, 101, if commit then 2 else 1 end)?.dispose()
    let probe = _ResolutionProbe(d)
    let before = _WriterInventory(d)?
    (let dir, let manifest) =
      _LedgerStorage._load(d, s.binding.receiver, probe)
        as (_LedgerDirectory, _LedgerManifest)
    try
      let state = manifest as _LedgerState
      let exact = _LedgerFixture.copy(s.receipts(1)?)?
      let other = s.receipts(0)?
      probe.reset()
      if commit then
        h.assert_true(_PublishLedgerHead(
          dir, state, 101, exact, _AtAttempt) is state)
        h.assert_true(_PublishLedgerHead(
          dir, state, 101, other, _AtAttempt) is _LedgerConflict)
      else
        h.assert_true(_PublishAbort(dir, state, 101, exact) is state)
        h.assert_true(_PublishAbort(dir, state, 101, other) is _LedgerConflict)
      end
      probe.idle(h)
      before.check(h)?
    else error
    then
      dir.dispose()
    end

  fun _case(
    h: pt.TestHelper,
    phase: String,
    point: String,
    prefix: Array[String] box)
    ?
  =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let cleanup = phase == "cleanup"
    let s =
      if cleanup then _Resolution.remnants(d)?
      else _WriterFixture.seed(d, false)?
      end
    let io = _ResolutionProbe(d, point)
    let commit = (phase == "head") or (phase == "fence")
    let cut: USize = if commit then 2 else 1 end
    let success = point.size() == 0
    if cleanup or (phase == "fence") then
      let v = _Resolution.open(d, io)?
      let result = v.fence(s.binding, 101)
      if success then (result as _FencedLedger).dispose()
      else result as String
      end
      h.assert_true(v.fence(s.binding, 102) is _LedgerClosed, point)
    else
      let active = _Resolution.session(d, 101, io)?
      let worker = _Resolution.decision(s, 101, cut)?
      let result = active.reconcile(worker)
      if success then (result as _ReadyLedger).dispose()
      else result as String
      end
      h.assert_true(active.reconcile(worker) is _LedgerClosed, point)
    end
    h.assert_eq[Bool](not success, io.hit, point)
    h.assert_array_eq[String](prefix, io.attempted, point)
    h.assert_true(io.locked, point)
    if not success then h.assert_false(io.completed(point), point) end
    let fence: U64 =
      if cleanup or
        ((phase == "fence") and (not success) and (point != "fence-publish"))
      then 100
      else 101
      end
    let moved =
      (phase == "head") and
        ((point == "promoted") or point.at("head-") or success)
    let published = (phase == "head") and (success or (point == "head-publish"))
    let aborted =
      cleanup or ((phase == "abort") and
        (success or (point == "abort-publish") or (point == "drop-attempt") or
          (point == "dropped")))
    let removed =
      if cleanup then point != "reclaim-aborted"
      else (phase == "abort") and (success or (point == "dropped"))
      end
    let a = f.path(d, "attempt.9.2")?
    let b = f.path(d, "attempt.100.2")?
    h.assert_eq[Bool](not (removed or moved), a.exists(), point)
    h.assert_eq[Bool](cleanup and (point != "reclaimed"), b.exists(), point)
    h.assert_eq[Bool](moved, s.file(2)?.exists(), point)
    let r = s.receipts(1)?
    if published then _Resolution.check(h, s, fence, 2, None)?
    elseif aborted then _Resolution.check(h, s, fence, 1, _LedgerAborted(r))?
    else
      let at = if moved then _Promoted else _AtAttempt end
      _Resolution.check(h, s, fence, 1, _LedgerPrepared(r), at)?
    end
    _Resolution.recover_at(s, 102, cut)?.dispose()
    h.assert_false(a.exists() or b.exists(), point)
    h.assert_false(f.path(d, "receiver.tmp")?.exists(), point)
    let next = if not commit then _LedgerAborted(r) end
    _Resolution.check(h, s, 102, cut, next)?
