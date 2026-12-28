use buffered = "buffered"
use pt = "pony_test"

class \nodoc\ iso _TestCommittedStream is pt.UnitTest
  fun name(): String => "checkpoint/committed/stream"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestCommittedFixture
    let job = _TestWorkerFixture.spec()?
    (_, let p) = f.first(job, 1, 1)?
    let good = f.image(job, p.receipt, _sections(1, 8))?
    let input = _ReadImage(good, 1)
    let read = _CommittedImage.restore(job, f.saved()?, input)
      as _CommittedRestore
    (let driver, _) = f.finish(h, read, p.receipt)?
    let live: _Driver = consume driver
    h.assert_array_eq[String](["a:2=10"], _CollectOutputs(h, live, "a")?)

    let invalid = "checkpoint / read / invalid checkpoint image"
    var i: USize = 0
    while i <= good.size() do
      if i < good.size() then
        _reject(h, job, _ReadImage(good.trim(0, i)), invalid, i)?
      end
      let fault = _ReadImage(good, 1, i)
      _reject(h, job, fault, "checkpoint / read / IO failed", i)?
      h.assert_eq[USize](i + 1, fault.reads)
      i = i + 1
    end
    _reject(h, job, _ReadImage(_Join([good; "x"])), invalid)?
    // Damage the trailer, then the digest inside the receipt.
    let last = 9 + job.description.size() + 143
    for offset in [good.size() - 1; last].values() do
      let bad: _Bytes =
        recover val
          let a: Array[U8] = good.clone()
          a(offset)? = a(offset)? xor 1
          a
        end
      _reject(h, job, _ReadImage(bad), invalid, offset)?
    end
    let malformed = f.image(job, p.receipt, _sections(1, 7))?
    _reject(
      h,
      job,
      _ReadImage(malformed),
      "checkpoint / read / stage 1 / CoordAdd1 / state decode failed")?
    let duplicate = f.image(job, p.receipt, _sections(2, 8))?
    _reject(
      h,
      job,
      _ReadImage(duplicate),
      "checkpoint / read / stage 1 / CoordAdd1 / duplicate key")?

  fun _sections(count: U64, width: USize): _Bytes =>
    let w: buffered.Writer = buffered.Writer
    w.u64_be(count)
    var i: U64 = 0
    while i < count do
      w.u32_be(1)
      w.u32_be(width.u32())
      w.write("a")
      w.write(_LedgerFixture.bytes(0, width - 1))
      w.u8(1)
      i = i + 1
    end
    w.u64_be(1)
    w.u32_be(3)
    w.u32_be(8)
    w.write("a:1")
    w.u64_be(10)
    _Join(w.done())

  fun _reject(
    h: pt.TestHelper,
    job: _CommittedSpec,
    input: _ReadImage,
    reason: String,
    offset: (USize | None) = None,
    loc: SourceLoc = __loc)
    ?
  =>
    let context: String =
      match offset
      | let i: USize => "offset " + i.string()
      else "line " + loc.line().string()
      end
    match \exhaustive\ _CommittedImage.restore(
      job, _TestCommittedFixture.saved()?, input)
    | let err: String => h.assert_eq[String](reason, err, context, loc)
    | let read: _CommittedRestore =>
      _failure(h, read, reason, context)
      let before = input.reads
      read.abort()
      _failure(h, read, reason, context)
      h.assert_eq[USize](before, input.reads)
    end

  fun _failure(
    h: pt.TestHelper,
    read: _CommittedRestore,
    reason: String,
    context: String)
  =>
    match read.step()
    | let err: String => h.assert_eq[String](reason, err, context)
    else h.fail("restore should have failed at " + context)
    end
