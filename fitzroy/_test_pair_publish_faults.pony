use pt = "pony_test"

class \nodoc\ iso _TestPairPublishFaults is pt.UnitTest
  fun name(): String => "committed/coord/live/faults"

  fun apply(h: pt.TestHelper) ? =>
    let s = _PairFixture.counters()?
    let one = s.save(h)?
    (let run, let meta) = one.resume(h, s)?
    run.run("a")? as None
    let next = _PairSample(s.left, s.right, run, 8, s.receipt, meta)?
    let two = next.save(h)?
    let both =
      "sync pending failed / checkpoint / storage / close pending failed"
    let early =
      "write pending failed / checkpoint / storage / close pending failed"
    let faults =
      [ ("create", "create pending failed")
        ("write", "write pending failed")
        ("flush", "flush pending failed")
        ("sync", "sync pending failed")
        ("close", "close pending failed")
        ("rename", "rename pending failed")
        ("confirm", "directory sync failed")
        ("invalid", both)
        ("write-close", early)
        ("cancel", "")
        ("cancel-close", "close pending failed")
        ("progress", "")
        ("short", "") ]
    for role in [_CoordListenerRole; _CoordConnectorRole].values() do
      for (point, reason) in faults.values() do
        try
          let mode = _TestPairPublishFault(h, role, point, reason)
          mode(s, one)?
          mode(next, two, one, s.receipt)?
        else h.fail("unexpected publication result at " + point)
        end
      end
    end

class \nodoc\ _TestPairPublishFault
  let h: pt.TestHelper
  let role: _CoordRole
  let point: String
  let reason: String

  new create(h': pt.TestHelper, r: _CoordRole, p: String, err: String) =>
    h = h'
    role = r
    point = p
    reason = err

  fun apply(
    s: _PairSample,
    image: _SavedPair,
    old: (_SavedPair | None) = None,
    head: (_LedgerReceipt | None) = None)
    ?
  =>
    let epoch = s.sender.epoch
    let source = role is _CoordConnectorRole
    let before =
      match old
      | let p: _SavedPair => p.connector
      end
    let prior =
      match old
      | let p: _SavedPair => p.listener
      end
    let extra = if source then image.listener end
    let c = _TestPairDisk(h, s.left, epoch where current = before)?
    let l = _TestPairDisk(h, s.right, epoch, 0, prior, extra)?
    let path = if source then c else l end
    let prefix = if source then "decide-" else "prepare-" end
    let fail_cancel = point == "cancel-close"
    let fault = if fail_cancel then "close" else point end
    let io = _TestPublishProbe(h, path.dir, fault, prefix, "pair.lock")
    if point == "short" then io.limits = [1; 3; 1] end
    let f = _TestLivePair
    let dir = f.open(path.dir, role, io)?
    let msg = _CoordPrepared(epoch, s.request.cp_id, image.digest)
    let result =
      if source then f.decide(dir, s, msg) else f.prepare(dir, s) end
    let cancelled = (point == "cancel") or (point == "progress")
    let success = point == "short"
    let terminal = "checkpoint / write / publication closed"
    let stale =
      match \exhaustive\ result
      | let job: (_PreparingPair | _DecidingPair) =>
        if cancelled or fail_cancel then
          if point == "progress" then f.step(job) as _StepProgress end
          if fail_cancel then _error(job.abort() as String)
          else job.abort() as None
          end
          job.abort() as None
        elseif success then
          let ready = f.finish(job)?
          if source then ready as _DecidedPair
          else (ready as _PreparedPair).abort()
          end
          _trace(io)?
        else
          _error(f.finish(job)? as String)
        end
        h.assert_eq[String](terminal, f.step(job) as String, point)
        job
      | let err: String =>
        h.assert_true((point == "create") or point.at("write"))
        _error(err)
        None
      end
    h.assert_eq[Bool](not (cancelled or success), io.hit)
    let closed: USize =
      if (point == "create") or (point == "invalid") then 0 else 1 end
    h.assert_eq[USize](closed, io.closes)
    h.assert_true(path.open() is _StoreLocked)
    h.assert_true(s.source.is_paused(s.left_pause))
    h.assert_true(s.dest.is_paused(s.right_pause))
    let moved = (point == "confirm") or success
    let decided = moved and source
    let voted = moved or source
    let selected = if decided then image.connector else before end
    let held = if voted then image.listener end
    _TestEpoch.file(h, c, "pair.current", selected)?
    _TestEpoch.file(h, l, "pair.current", prior)?
    _TestEpoch.file(h, l, "pair.prepared", held)?
    let pending = _TestWorkerFixture.file(path.dir, "pair.pending")?
    h.assert_eq[Bool]((point != "create") and (not moved), pending.exists())
    dir.dispose()
    let retry = _TestActivation(c, l)?
    let target = if decided then s.receipt else head end
    let digest =
      if decided then image.digest
      else
        match old
        | let p: _SavedPair => p.digest
        end
      end
    (let left, let right) = retry.activate(h, epoch + 1, target, digest)?
    match stale
    | let job: (_PreparingPair | _DecidingPair) =>
      h.assert_eq[String](terminal, f.step(job) as String, point)
      job.abort() as None
    end
    h.assert_true(path.open() is _StoreLocked)
    h.assert_false(pending.exists())
    _TestEpoch.file(h, c, "pair.current", selected)?
    _TestEpoch.file(h, l, "pair.prepared", held)?
    left.dispose()
    right.dispose()

  fun _error(err: String) =>
    h.assert_eq[String]("checkpoint / storage / " + reason, err, point)

  fun _trace(io: _TestPublishProbe) ? =>
    h.assert_true((io.writer as _ScriptedRawWriter).calls > 3)
    let calls = io.done
    h.assert_eq[String]("create", calls(0)?)
    h.assert_eq[String]("write", calls(1)?)
    h.assert_eq[String]("step", calls(2)?)
    let n = calls.size() - 5
    h.assert_array_eq[String](
      ["flush"; "sync"; "close"; "rename"; "confirm"], calls.slice(n))
