use pt = "pony_test"

class \nodoc\ iso _TestCommittedGuard is pt.UnitTest
  fun name(): String => "checkpoint/committed/guard"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestCommittedFixture
    let job = _TestWorkerFixture.spec()?
    let l = _LedgerFixture
    let b = job.binding(_TestWorkerFixture.id())?
    let other = job.binding(_TestWorkerFixture.other())?
    let head = l.first(b, 7)
    let d = _WorkerDecision.checkpoint(b, 7, head)
    let vote = l.second(b, 7)
    let valid = f.prepared(d, vote)
    let driver: _Driver = job.replay._bind_at(20)
    let old = driver.pause() as _DriverPause
    h.assert_true(driver.unpause(old))
    let token = driver.pause() as _DriverPause
    let altered = _LedgerReceipt(b, 7, 1, 0, l.bytes(0), 10, 1, head.digest)
    let bad_head = _LedgerReceipt(b, 7, 1, 0, l.bytes(1), 10, 2, head.digest)
    let max = U64.max_value()
    let terminal = _WorkerDecision.checkpoint(b, max, head)
    let invalid = _WorkerDecision.checkpoint(b, 7, bad_head)
    let foreign = _WorkerDecision.checkpoint(other, 7, head)
    let stale = _WorkerDecision.checkpoint(b, 6, head)
    let changed = _WorkerDecision.checkpoint(b, 7, altered)
    let inconsistent = "checkpoint / write / inconsistent output decision"
    (let genesis, let first) = f.first(job, 20, 1)?
    let empty = _WorkerDecision.genesis(other, 7)
    _reject(
      h,
      job,
      genesis,
      f.prepared(empty, first.receipt),
      driver,
      token,
      inconsistent,
      "foreign genesis")
    let ordinary: _Driver = job.replay._bind_at(head.position)
    let paused = ordinary.pause() as _DriverPause
    let final = l.second(b, 7 where pos = head.position)
    h.assert_true(final.follows(head))
    _reject(
      h, job, d, f.prepared(d, final), ordinary, paused, inconsistent, "END")
    let cases_bad =
      [
        f.prepared(foreign, vote)
        f.prepared(stale, vote)
        f.prepared(changed, vote)
        f.prepared(d, vote, _LedgerPrepared(vote))
        f.prepared(d, vote, _LedgerAborted(vote))
        f.prepared(d, l.second(other, 7))
        f.prepared(d, l.second(b, 8))
        f.prepared(d, l.second(b, 7, 3))
        f.prepared(d, l.second(b, 7 where base = 11))
        f.prepared(d, l.second(b, 7 where previous = l.bytes(9)))
        f.prepared(d, l.second(b, 7 where pos = 21))
        f.prepared(d, l.second(b, 7 where count = max))
      ]
    for (i, bad) in cases_bad.pairs() do
      _reject(h, job, d, bad, driver, token, inconsistent, "vote " + i.string())
    end
    _reject(
      h, job, invalid, f.prepared(invalid, vote), driver, token, inconsistent)
    _reject(
      h,
      job,
      terminal,
      f.prepared(terminal, l.second(b, max)),
      driver,
      token,
      inconsistent)
    let wrong = _CommittedSpec(job.replay, job.receiver, "other")?
    _reject(h, wrong, d, valid, driver, token, inconsistent)
    let revised = f.job(_CoordApp.two_keyed(), "r2")?
    _reject(
      h,
      revised,
      d,
      valid,
      driver,
      token,
      "checkpoint / write / incompatible driver")
    _reject(
      h, job, d, valid, driver, old, "checkpoint / write / driver not paused")
    h.assert_true(driver.is_paused(token))
    for entries in [as USize: 0; 1].values() do
      let bytes = 1 - entries
      let output = _CaptureImage
      let result =
        _CommittedImage.snapshot(
          job, d, valid, driver, token, output, entries, bytes)
      let detail: String = "entry budget " + entries.string()
      f.rejected(h, result, "checkpoint / write / invalid budget", detail)
      h.assert_eq[USize](0, output.writes)
      h.assert_true(driver.is_paused(token))
      let input = _ReadImage([])
      let read = _CommittedImage.restore(job, f.saved()?, input, entries, bytes)
      f.rejected(h, read, "checkpoint / read / invalid budget", detail)
      h.assert_eq[USize](0, input.reads)
    end
    let output = _CaptureImage
    let ok =
      _CommittedImage.snapshot(job, d, valid, driver, token, output)
        as _Snapshot
    _FinishSnap(h, ok)?
    let reading =
      _CommittedImage.restore(job, f.saved()?, _ReadImage(output.data()))
        as _CommittedRestore
    f.finish(h, reading, vote)?
    _coordinated(h, job)?

  fun _coordinated(h: pt.TestHelper, job: _CommittedSpec) ? =>
    let app = _CoordApp.two_keyed()
    let spec =
      app._coordinated_spec("Worker", "r1", _CoordConnectorRole, 7)
        as _CoordinatedSpec
    let driver: _Driver = _CoordApp.bind_fresh(spec, 7)?
    _CollectOutputs(h, driver, "a")?
    let token = driver.pause() as _DriverPause
    (let d, let p) = _TestCommittedFixture.first(job, token.position, 1)?
    _reject(
      h, job, d, p, driver, token, "checkpoint / write / incompatible driver")

  fun _reject(
    h: pt.TestHelper,
    job: _CommittedSpec,
    d: _WorkerDecision,
    p: _OutputPrepared,
    driver: _Driver,
    token: _DriverPause,
    expected: String,
    context: String = "snapshot",
    loc: SourceLoc = __loc)
  =>
    let out = _CaptureImage
    let held = driver.is_paused(token)
    let result = _CommittedImage.snapshot(job, d, p, driver, token, out)
    _TestCommittedFixture.rejected(h, result, expected, context, loc)
    h.assert_eq[USize](0, out.writes)
    h.assert_eq[Bool](held, driver.is_paused(token))
