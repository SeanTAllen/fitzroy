use pt = "pony_test"

class \nodoc\ iso _TestCommittedWire is pt.UnitTest
  fun name(): String => "checkpoint/committed/wire"

  fun apply(h: pt.TestHelper) ? =>
    _check(h, 0x0102_0304, 0x1020_3040_5060, 0x0102_0304_0506_0708, 0)?
    let max = U64.max_value()
    _check(h, max, max, max - 1, max / _LedgerRecord.header_size())?

  fun _check(h: pt.TestHelper, cp: U64, pos: U64, epoch: U64, count: U64) ? =>
    let f = _TestCommittedFixture
    let job = f.plain()?
    let b = job.binding(_TestWorkerFixture.id())?
    let prior =
      _LedgerFixture.second(b, epoch - 1, cp - 1, pos - 2 where pos = pos - 1)
    let d = _WorkerDecision.checkpoint(b, epoch, prior)
    let r =
      _LedgerFixture.second(
        b,
        epoch,
        cp,
        pos - 1,
        prior.digest,
        pos,
        count,
        _LedgerFixture.bytes(0x7f))
    let expected = f.image(job, r)?
    let driver: _Driver = job.replay._bind_at(pos)
    driver._seal_restore()
    let token = driver.pause() as _DriverPause
    let out = _CaptureImage
    let work =
      _CommittedImage.snapshot(
        job, d, f.prepared(d, r), driver, token, out) as _Snapshot
    h.assert_eq[USize](1, _FinishSnap(h, work)?)
    h.assert_array_eq[U8](expected, out.data())
    h.assert_true(driver.is_paused(token))
    for n in [epoch; epoch + 1].values() do
      let input = _ReadImage(expected, 1)
      let read =
        _CommittedImage.restore(job, f.saved(n)?, input) as _CommittedRestore
      (let restored, let steps) = f.finish(h, read, r)?
      let active: _Driver = consume restored
      h.assert_eq[USize](1, steps)
      h.assert_true(active.idle())
      let binding = active._checkpoint_binding() as _CheckpointBinding box
      h.assert_true(binding.epoch is None)
      h.assert_eq[String](job.replay.description, binding.description)
      h.assert_eq[String](
        "checkpoint / read / driver sealed",
        active._load_slot(0, "k", []) as String)
      h.assert_eq[USize](expected.size() + 1, input.reads)
      read.abort()
      h.assert_eq[String](
        "checkpoint / read / restore already finished",
        read.step() as String)
      h.assert_eq[USize](expected.size() + 1, input.reads)
    end
    for n in [as U64: 0; epoch - 1; epoch - 1].values() do
      let input = _ReadImage(expected)
      let result = _CommittedImage.restore(job, f.saved(n)?, input)
      f.rejected(
        h,
        result,
        "checkpoint / read / invalid checkpoint image",
        "saved epoch " + n.string())
    end

class \nodoc\ iso _TestCommittedConsistency is pt.UnitTest
  fun name(): String => "checkpoint/committed/consistent"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestCommittedFixture
    let job = f.plain()?
    let b = job.binding(_TestWorkerFixture.id())?
    let r = _LedgerFixture.second(b, 5)
    let good = f.image(job, r)?
    let start = 9 + job.description.size()
    let body = good.trim(0, good.size() - 32)
    // Both epoch values still fit the reservation after the bit flip.
    let offsets: Array[USize] val =
      [ 0; 4; start + 7; start + 15; start + 23; start + 39; start + 47 ]
    for offset in offsets.values() do
      let damaged: _Bytes =
        recover val
          let a: Array[U8] = body.clone()
          a(offset)? = a(offset)? xor 1
          a
        end
      _invalid(h, job, f.checksum(damaged)?, "offset " + offset.string())?
    end
    let too_many = (U64.max_value() / _LedgerRecord.header_size()) + 1
    let l = _LedgerFixture
    let cases_bad =
      [
        l.second(b, 0)
        l.second(b where cp = 0)
        l.second(b where cp = 1, base = 0)
        l.second(b where base = 0)
        l.second(b where pos = 10)
        l.second(b where count = too_many)
        l.second(b, 8)
      ]
    for (i, bad) in cases_bad.pairs() do
      _invalid(h, job, f.image(job, bad)?, "receipt " + i.string())?
    end
    let keyed = _TestWorkerFixture.spec()?
    let keyed_bytes = f.image(keyed, r, l.bytes(0, 16))?
    let wrong_id = _WorkerEpoch(l.bytes(19, 16), 7)?
    _invalid(h, keyed, keyed_bytes, "lineage", wrong_id)?
    _invalid(h, keyed, keyed_bytes, "future epoch", f.saved(4)?)?
    let revision = f.job(_CoordApp.two_keyed(), "r2")?
    let cases_other =
      [
        revision
        _CommittedSpec(keyed.replay, keyed.receiver, "other")?
        _CommittedSpec(keyed.replay, l.bytes(19, 16), keyed.schema)?
      ]
    for (i, other) in cases_other.pairs() do
      let input = _ReadImage(keyed_bytes, 1)
      f.rejected(
        h,
        _CommittedImage.restore(other, f.saved()?, input),
        "checkpoint / read / incompatible checkpoint description",
        "description " + i.string())
      h.assert_true(input.reads <= (9 + keyed.description.size()))
    end

  fun _invalid(
    h: pt.TestHelper,
    job: _CommittedSpec,
    bytes: _Bytes,
    context: String,
    saved: (_WorkerEpoch | None) = None)
    ?
  =>
    let old =
      match saved
      | let e: _WorkerEpoch => e
      else _TestCommittedFixture.saved()?
      end
    let input = _ReadImage(bytes, 1)
    _TestCommittedFixture.rejected(
      h,
      _CommittedImage.restore(job, old, input),
      "checkpoint / read / invalid checkpoint image",
      context)
    h.assert_true(input.reads <= (9 + job.description.size() + 40 + 104))
