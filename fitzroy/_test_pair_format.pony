use buffered = "buffered"
use pt = "pony_test"

primitive \nodoc\ _PairBytes
  fun prefix(
    spec: _CommittedCoordSpec,
    role: U8,
    position: U64 = 1,
    cp: U64 = 1,
    epoch: U64 = 7,
    cluster: _Bytes = _TestWorkerFixture.id())
    : buffered.Writer
  =>
    let w: buffered.Writer = buffered.Writer
    w
      .> write("FZWC\x02")
      .> u32_be(spec.description.size().u32())
      .> write(spec.description)
      .> u64_be(position)
      .> u64_be(cp)
      .> u64_be(epoch)
      .> u8(role)
      .> write(cluster)

  fun listener(
    spec: _CommittedCoordSpec,
    receipt: _LedgerReceipt,
    position: U64 = 1,
    cp: U64 = 1,
    epoch: U64 = 7)
    : _Bytes ?
  =>
    let w = prefix(spec, 2, position, cp, epoch)
    w.u64_be(receipt.epoch)
    w.u64_be(receipt.cp_id)
    w.u64_be(receipt.base)
    w.write(receipt.previous)
    w.u64_be(receipt.position)
    w.u64_be(receipt.count)
    w.write(receipt.digest)
    _finish(w, "other")?

  fun connector(
    spec: _CommittedCoordSpec,
    listener_sum: _Bytes,
    position: U64 = 1,
    cp: U64 = 1,
    epoch: U64 = 7,
    role: U8 = 1,
    cluster: _Bytes = _TestWorkerFixture.id())
    : _Bytes ?
  =>
    let w = prefix(spec, role, position, cp, epoch, cluster)
    w.write(listener_sum)
    _finish(w, "a")?

  fun _finish(w: buffered.Writer, key: String): _Bytes ? =>
    w.u64_be(1)
    w.u32_be(key.size().u32())
    w.u32_be(8)
    w.write(key)
    w.u64_be(1)
    _TestCommittedFixture.checksum(_Join(w.done()))?

  fun digest(image: _Bytes): _Bytes => image.trim(image.size() - 32)

  fun decision(
    sample: _PairSample,
    image: _Bytes,
    epoch: U64 = 8)
    : _PairDecision ?
  =>
    let job =
      _PairImage.restore_connector(
        sample.left, sample.sender, epoch, _ReadImage(image))
        as _PairConnectorRestore
    (_, let d: _PairDecision) = job.step() as (_Driver iso^, _PairDecision)
    d

  fun invalid(): String => "checkpoint / read / invalid checkpoint image"

  fun mismatch(): String => "checkpoint / read / checkpoint metadata mismatch"

class \nodoc\ iso _TestPairFormat is pt.UnitTest
  fun name(): String => "committed/coord/image/format"

  fun apply(h: pt.TestHelper) ? =>
    let sample = _PairFixture.start(_PairCounters(), 3, ["a"])?
    let saved = sample.save(h)?
    let f = _PairBytes
    let listener = f.listener(sample.right, sample.receipt)?
    let digest = f.digest(listener)
    let connector = f.connector(sample.left, digest)?
    h.assert_array_eq[U8](listener, saved.listener)
    h.assert_array_eq[U8](connector, saved.connector)
    _SavedPair(connector, listener, digest).resume(h, sample)?
    let left = sample.left
    let other = _TestWorkerFixture.other()
    let local = _TestWorkerImage()?
    let raw = _CaptureImage
    let meta = _ImageMeta(1, 1, 7, digest)
    let writer =
      _Image.writer_v2(raw, left.description, [], meta, _CoordConnectorRole)
        as _ImageWriter
    writer.finish() as None
    for bad in
      [ f.connector(left, digest where cp = 2)?
        f.connector(left, digest where cp = 0)?
        f.connector(left, digest where epoch = 0)?
        f.connector(left, digest where epoch = 8)?
        f.connector(left, digest where role = 2)?
        f.connector(left, digest where cluster = other)?
        raw.data(); local.current ].values()
    do
      h.assert_eq[String](
        f.invalid(),
        _PairImage.restore_connector(
          left, sample.sender, 8, _ReadImage(bad)) as String)
    end
    for bad in [listener; connector].values() do
      _Image.reader_v2(_ReadImage(bad), left.description, [], left.role)
        as _ImageInvalid
      _CommittedImage.restore(
        local.job, _TestCommittedFixture.saved()?, _ReadImage(bad)) as String
    end
    let decision = f.decision(sample, connector)?
    for bad in [raw.data(); local.current].values() do
      h.assert_eq[String](
        f.invalid(),
        _PairImage.restore_listener(
          sample.right, sample.receiver, 8, decision, _ReadImage(bad))
          as String)
    end
    let changed = _PairContract(_PairCounters(), _CoordConnectorRole, 2)?
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _PairImage.restore_connector(
        changed, _PairFixture.epoch(changed), 8, _ReadImage(connector))
        as String)
