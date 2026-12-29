use buffered = "buffered"
use pt = "pony_test"

class \nodoc\ iso _TestOutputsProgress is pt.UnitTest
  fun name(): String => "outputs/progress"

  fun apply(h: pt.TestHelper) =>
    let group = _SinkProgress(3)
    h.assert_false(group.complete())
    h.assert_false(group.complete())
    h.assert_true(group.complete())
    group.begin(2)
    h.assert_false(group.complete())
    h.assert_true(group.complete())
    group.begin(1)
    h.assert_true(group.complete())
    group.drain()
    h.assert_false(group.complete())
    h.assert_false(group.complete())
    h.assert_true(group.complete())
    h.assert_true(group.stopped())
    h.assert_false(group.stop())
    h.assert_false(group.complete())
    let failed = _SinkProgress(2)
    h.assert_false(failed.complete())
    h.assert_true(failed.stop())
    h.assert_false(failed.complete())
    h.assert_false(failed.stop())
    for draining in [false; true].values() do
      let phase = _SinkProgress(2)
      h.assert_false(phase.complete())
      h.assert_true(phase.complete())
      if draining then phase.drain() else phase.begin(2) end
      h.assert_false(phase.complete())
      h.assert_true(phase.stop())
      h.assert_false(phase.complete())
    end

primitive \nodoc\ _WriteSize
  fun apply(size: USize, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.write(size.string())
    writer.done()

class \nodoc\ iso _TestOutputsBuffers is pt.UnitTest
  fun name(): String => "outputs/buffers"

  fun apply(h: pt.TestHelper) ? =>
    let config = TCPSourceConfig[USize].u32_be(_Size, "::1", 0)
    let src = _Start[USize](config)
    let normal = TCPSinkConfig[USize](_WriteSize, "::1", 1)
    let varied = TCPSinkConfig[USize](_Buffers, "::1", 2)
    let driver =
      _Direct[USize]("test", src, varied, [normal; varied]).bind_plain()
    let batch = driver.start([]) as _Batch
    h.assert_true(driver.blocked())
    h.assert_eq[U64](0, driver.completed())
    h.assert_eq[USize](3, batch.writes)
    h.assert_eq[USize](3, batch.slots.size())
    h.assert_eq[String]("ab", String.from_array(_Join(batch.slots(0)?)))
    h.assert_eq[String]("0", String.from_array(_Join(batch.slots(1)?)))
    h.assert_eq[String]("ab", String.from_array(_Join(batch.slots(2)?)))
    h.assert_true(driver.written())
    h.assert_eq[U64](1, driver.completed())
    let sparse = driver.start([0; 0]) as _Batch
    h.assert_eq[USize](1, sparse.writes)
    h.assert_eq[USize](0, sparse.slots(0)?.size())
    h.assert_eq[String]("2", String.from_array(_Join(sparse.slots(1)?)))
    h.assert_eq[USize](0, sparse.slots(2)?.size())
    h.assert_true(driver.written())
    let empty = _Direct[USize]("test", src, varied, [varied]).bind_plain()
    h.assert_true(empty.start([0; 0]) is None)
    if not h.assert_true(empty.idle()) then return end
    h.assert_eq[U64](1, empty.completed())
    h.assert_eq[USize](2, (empty.start([0]) as _Batch).writes)
    let bad = _Direct[USize]("test", src, normal, [varied])
    h.assert_eq[String](
      "sink 2 / output / too many buffers",
      bad.bind_plain().start([0; 0; 0]) as String)
    h.assert_eq[String](
      "sink 2 / output / record too large",
      bad.bind_plain().start([0; 0; 0; 0]) as String)

class \nodoc\ iso _TestOutputsRoute is pt.UnitTest
  fun name(): String => "outputs/route"

  fun apply(h: pt.TestHelper) ? =>
    let src = Pipeline[String]._from("Input", _Words())
    let first = TCPSinkConfig[String](_Text, "::1", 1)
    let second = TCPSinkConfig[String](_Text, "::1", 2)
    let third = TCPSinkConfig[String](_Text, "127.0.0.1", 2)
    let counts = src.local_key_by(_Word).to[String, _Counter](_Count, 2)
    let path = counts.to[String](_TwiceOnSecond, 2)
    let plain = path.to_sink(first)._job("a", "r") as _Job
    let one = Fitzroy.to_sinks[String](path, first, [])
    h.assert_eq[String](
      plain.description, (one._job("a", "r") as _Job).description)
    let both = Fitzroy.to_sinks[String](path, first, [second; third])
    let job = both._job("a", "r") as _Job
    let swapped = Fitzroy.to_sinks[String](path, first, [third; second])
    h.assert_ne[String](
      job.description, (swapped._job("a", "r") as _Job).description)
    let routes = job.routes
    let cut = routes.preferred()
    h.assert_eq[USize](routes.edges.size() - 1, cut)
    h.assert_true(routes.edges(cut)?.kind isnt _Encoded)
    h.assert_false(routes.one_per_frame(cut))
    let sender = routes.sender(cut)?
    let receiver = _Driver(routes.receiver(cut)?)
    h.assert_eq[USize](0, _CoordApp.drive_transfers(sender, "a")?.size())
    let packets = _CoordApp.drive_transfers(sender, "a")?
    h.assert_eq[USize](2, packets.size())
    for (i, packet) in packets.pairs() do
      let batch = receiver.start(packet) as _Batch
      let expected = if i == 0 then "a" else "b" end
      h.assert_eq[USize](3, batch.writes)
      for slot in batch.slots.values() do
        h.assert_eq[String](expected, String.from_array(_Join(slot)))
      end
      h.assert_true(receiver.written())
    end

class \nodoc\ iso _TestOutputsConfig is pt.UnitTest
  fun name(): String => "outputs/config"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let first = _MergeFixture.sink()
    let bad = TCPSinkConfig[String](_Text, "127.0.0.1", 0)
    let invalid = TCPSinkConfig[String](_Text, "localhost", 2)
    let one = Fitzroy.to_sinks[String](src, bad, [first])
    h.assert_eq[String](
      "sink 1 / sink port must be nonzero", one._job("a", "r") as String)
    let many = Fitzroy.to_sinks[String](src, first, [first; invalid])
    h.assert_eq[String](
      "sink 3 / expected numeric sink IP address",
      many._job("a", "r") as String)
    let branch = src.key_by(_Word)
    let merged = branch.merge[String](branch).to[String, _Counter](_Count, 1)
    let rejected = merged.to_sinks(first, [bad])._binding()
    h.assert_eq[String](
      "sink 2 / sink port must be nonzero", rejected.endpoints() as String)
    let repeated = merged.to_sinks(first, [first])._binding()
    (let left, _) = repeated.endpoints() as _MergedEndpoints
    h.assert_eq[USize](1, left.extra.size())
    h.assert_eq[String](left.destination, left.extra(0)?._1)
    h.assert_eq[U16](left.service, left.extra(0)?._2)
    (let a, let b) = repeated.bind()
    let turns = _MergeTurns(a, b)
    turns.offer(_LeftInput, "a".array())
    turns.offer(_RightInput, "a".array())
    let batch = turns.next() as _Batch
    h.assert_eq[USize](2, batch.writes)
    h.assert_true(turns.next() is _MergeWait)
    h.assert_true(turns.written())
    h.assert_true((turns.next() as _MergeLane).side is _LeftInput)
    let second = turns.next() as _Batch
    h.assert_eq[String]("2", String.from_array(_Join(second.slots(1)?)))

class \nodoc\ iso _TestOutputsWindow is pt.UnitTest
  fun name(): String => "outputs/window"

  fun apply(h: pt.TestHelper) ? =>
    let windows = Fitzroy.count_windows(2).over(_WindowCount)
    let path =
      _WindowPath[String, String, _Counter](_Words(), _Word, windows, 2)
    let sink = _MergeFixture.sink()
    let driver = _Direct[String]("test", path, sink, [sink]).bind_plain()
    h.assert_true(driver.start("a".array()) is None)
    h.assert_true(driver.idle())
    driver.sweep(driver.windows() as _WindowControl, 0, true)
    let batch = driver.resume() as _Batch
    h.assert_eq[USize](2, batch.writes)
    h.assert_true(driver.blocked())
    h.assert_true(driver.pending())
    h.assert_true(driver.resume() is None)
    let value = String.from_array(_Join(batch.slots(0)?))
    h.assert_true(value.at("a/"))
    h.assert_true(value.at("/1", -2))
    h.assert_eq[String](value, String.from_array(_Join(batch.slots(1)?)))
    h.assert_true(driver.written())
    h.assert_true(driver.resume() is None)
    h.assert_true(driver.idle())
