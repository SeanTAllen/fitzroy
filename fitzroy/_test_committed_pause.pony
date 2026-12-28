use pt = "pony_test"

class \nodoc\ _ReplacePause is _ImageOutput
  let _driver: _Driver
  let _old: _DriverPause
  var _remaining: USize
  var current: (_DriverPause | _DriverPauseError) = _DriverStopped

  new create(driver: _Driver, token: _DriverPause, writes: USize) =>
    _driver = driver
    _old = token
    _remaining = writes

  fun ref writev(data: Array[ByteSeq] val): Bool =>
    _remaining = _remaining - 1
    if _remaining == 0 then
      if not _driver.unpause(_old) then return false end
      current = _driver.pause()
    end
    true

class \nodoc\ iso _TestCommittedPause is pt.UnitTest
  fun name(): String => "checkpoint/committed/pause"

  fun apply(h: pt.TestHelper) ? =>
    let job = _TestWorkerFixture.spec()?
    let driver: _Driver = job.replay.bind()
    let count = _CollectOutputs(h, driver, "a,b")?.size().u64()
    (let d, let p) = _TestCommittedFixture.first(job, 1, count)?
    let token = driver.pause() as _DriverPause
    let out = _CaptureImage
    let work =
      _CommittedImage.snapshot(job, d, p, driver, token, out, 1, 1)
        as _Snapshot
    _FinishSnap(h, work)?
    let digest = work.digest() as _Bytes
    let data = out.data()
    h.assert_array_eq[U8](data.trim(data.size() - 32), digest)
    h.assert_true(work._take_pause() is None)
    h.assert_eq[String](
      "checkpoint / write / driver not paused",
      work._release_pause() as String)
    work.abort()
    h.assert_eq[String](
      "checkpoint / write / snapshot already finished",
      work.step() as String)
    h.assert_true(driver.is_paused(token))
    h.assert_array_eq[U8](digest, work.digest() as _Bytes)
    let writes = out.writes
    h.assert_true(writes > 2)
    var n: USize = 1
    while n <= writes do
      let fail = _CaptureImage(n)
      let start = _CommittedImage.snapshot(job, d, p, driver, token, fail)
      let reason = "checkpoint / write / IO failed"
      let context: String = "write " + n.string()
      let f = _TestCommittedFixture
      if n == 1 then
        f.rejected(h, start, reason, context)
      else
        match \exhaustive\ start
        | let err: String => h.fail("early failure at " + context + " / " + err)
        | let snapshot: _Snapshot =>
          f.rejected(h, snapshot.step(), reason, context)
          snapshot.abort()
          f.rejected(h, snapshot.step(), reason, context)
          h.assert_true(snapshot.digest() is None)
        end
      end
      h.assert_eq[USize](n, fail.writes)
      h.assert_true(driver.is_paused(token))
      n = n + 1
    end
    let cancel =
      _CommittedImage.snapshot(job, d, p, driver, token, _CaptureImage, 1, 1)
        as _Snapshot
    h.assert_true(cancel.step() is _StepProgress)
    cancel.abort()
    cancel.abort()
    h.assert_eq[String](
      "checkpoint / write / snapshot aborted",
      cancel.step() as String)
    h.assert_true(cancel.digest() is None)
    h.assert_true(driver.is_paused(token))

    let swap = _ReplacePause(driver, token, writes)
    let stale =
      _CommittedImage.snapshot(job, d, p, driver, token, swap) as _Snapshot
    _TestCommittedFixture.rejected(
      h,
      stale.step(),
      "checkpoint / write / driver not paused",
      "token changed during trailer")
    h.assert_true(stale.digest() is None)
    h.assert_true(driver.is_paused(swap.current as _DriverPause))
    h.assert_true(driver.unpause(swap.current as _DriverPause))
    for auto in [true; false].values() do
      _legacy(h, driver, auto)?
    end

  fun _legacy(h: pt.TestHelper, driver: _Driver, auto: Bool) ? =>
    let ready = _Checkpoint._prepare_snapshot(driver, 1, 1) as _PreparedSnapshot
    let work = ready._start(_CaptureImage, auto) as _Snapshot
    h.assert_true(work.step() is _StepProgress)
    work.abort()
    h.assert_true(driver.idle())
    let second =
      _Checkpoint._prepare_snapshot(driver, 64, 4096) as _PreparedSnapshot
    let failed = second._start(_CaptureImage(2), auto) as _Snapshot
    h.assert_eq[String](
      "checkpoint / write / IO failed",
      failed.step() as String)
    h.assert_true(driver.idle())
    let third =
      _Checkpoint._prepare_snapshot(driver, 64, 4096) as _PreparedSnapshot
    let complete = third._start(_CaptureImage, auto) as _Snapshot
    _FinishSnap(h, complete)?
    h.assert_eq[Bool](auto, driver.idle())
    complete.abort()
    h.assert_true(driver.idle())
