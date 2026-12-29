use pt = "pony_test"
use time = "time"

primitive \nodoc\ _WindowCount is Aggregation[String, String, _Counter]
  fun name(): String => "Count"
  fun initial_accumulator(): _Counter => _Counter

  fun update(input: String, acc: _Counter) =>
    acc.value = acc.value + input.size()

  fun combine(left: _Counter box, right: _Counter box): _Counter =>
    let result = _Counter
    result.value = left.value + right.value
    result

  fun output(key: String, last: U64, acc: _Counter box): (String | None) =>
    if key != "skip" then
      key + "/" + last.string() + "/" + acc.value.string()
    end

primitive \nodoc\ _Stamp
  fun decode(data: _Bytes): String => String.from_array(data)

  fun event_time_ns(input: String): U64 =>
    try input.u64()? else U64.max_value() end

class \nodoc\ iso _TestTumbling is pt.UnitTest
  fun name(): String => "windows/tumbling"

  fun apply(h: pt.TestHelper) ? =>
    let spec = Fitzroy.range_windows(10).over(_WindowCount)
    let drop = spec._policy()
    let pane = _Tumbling[String, String, _Counter]("a", spec, 100, 3)
    h.assert_true(_ordinary(h, pane("one", 100, 100, drop)) is None)
    h.assert_true(_ordinary(h, pane("x", 106, 106, drop)) is None)
    h.assert_true(_ordinary(h, pane("late", 96, 106, drop)) is None)
    h.assert_eq[String](
      "a/106/4", _ordinary(h, pane("ab", 107, 107, drop)) as String)
    h.assert_eq[String](
      "a/116/2", _ordinary(h, pane("z", 150, 150, drop)) as String)
    h.assert_true(_ordinary(h, pane("late", 149, 150, drop)) is None)
    h.assert_eq[String]("a/159/1", pane.flush() as String)
    h.assert_true(pane.flush() is None)
    h.assert_true(_ordinary(h, pane("late", 159, 159, drop)) is None)
    h.assert_true(_ordinary(h, pane("new", 160, 160, drop)) is None)
    h.assert_eq[String]("a/169/3", pane.advance(170) as String)
    h.assert_eq[String]("a/179/0", pane.advance(180) as String)

    let other = _Tumbling[String, String, _Counter]("b", spec, 1, 7)
    h.assert_true(_ordinary(h, other("1", 1, 1, drop)) is None)
    // A different key can advance the watermark past this pane.
    h.assert_eq[String](
      "b/9/3", _ordinary(h, other("22", 8, 20, drop)) as String)
    h.assert_true(other.flush() is None)
    let near = U64.max_value() - 10
    let end_key = _Tumbling[String, String, _Counter]("z", spec, near, 0)
    h.assert_true(_ordinary(h, end_key("x", near, near, drop)) is None)
    h.assert_eq[String](
      "z/18446744073709551614/1", end_key.flush() as String)
    h.assert_true(end_key.flush() is None)

  fun _ordinary(h: pt.TestHelper, outputs: ((String | None), (String | None)))
    : (String | None)
  =>
    h.assert_true(outputs._2 is None)
    outputs._1

class \nodoc\ iso _TestWindowConfig is pt.UnitTest
  fun name(): String => "windows/config"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let source = Fitzroy.source[String]("Input", input)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let keys = source.key_by(_Word)
    let builder = Fitzroy.range_windows(10)
    let spec = builder.aligned().over(_WindowCount)
    h.assert_false(builder.over(_WindowCount)._align())
    h.assert_true(spec._align())
    h.assert_false(builder.aligned().unaligned().over(_WindowCount)._align())
    let prefix = "stage 1 / Count / "
    for width in [as U64: 0; (U64.max_value() / 4) + 1].values() do
      let bad = Fitzroy.range_windows(width).over(_WindowCount)
      h.assert_eq[String](
        prefix + "invalid window range",
        keys.to_window(bad, 1).to_sink(sink)._prepare() as String)
    end
    h.assert_eq[String](
      prefix + "max_keys must be positive",
      keys.to_window(spec, 0).to_sink(sink)._prepare() as String)
    let first = keys.to_window(spec, 1)
    h.assert_eq[String](
      prefix + "windows require one worker",
      first.to_sink(sink)._prepare() as String)
    let second = first.to[String](_Repeat, 2).key_by(_Word).to_window(spec, 1)
    h.assert_eq[String](
      "stage 3 / Count / only one window stage is supported",
      second.to_sink(sink)._prepare() as String)
    let replay = ReplaySourceConfig[String](_Stamp, "::1", 0, "r")
    let job = Fitzroy.replay_source[String]("Input", replay)
      .key_by(_Word).to_window(spec, 1).to_sink(sink)
    h.assert_eq[String](
      prefix + "missing state codec",
      job._checkpoint_spec("A", "1") as String)
    let unaligned = Fitzroy.replay_source[String]("Input", replay)
      .key_by(_Word).to_window(builder.over(_WindowCount), 1, _CounterCodec)
      .to_sink(sink)
    h.assert_eq[String](
      prefix + "replay requires aligned windows",
      unaligned._checkpoint_spec("A", "1") as String)
    let sessions = Fitzroy.ephemeral_windows(10, 5).over(_WindowCount)
    let transient = Fitzroy.replay_source[String]("Input", replay)
      .key_by(_Word).to_window(sessions, 1, _CounterCodec).to_sink(sink)
    h.assert_eq[String](
      prefix + "replay requires count or aligned range windows",
      transient._checkpoint_spec("A", "1") as String)

class \nodoc\ iso _TestWindowTime is pt.UnitTest
  fun name(): String => "windows/idle"

  fun apply(h: pt.TestHelper) ? =>
    let spec = Fitzroy.range_windows(10).aligned().over(_WindowCount)
    let stamp: _FrameTime = _FrameTime
    let step =
      _WindowStep[String, String, _Counter](
        _Word, spec, 2, "window / ", stamp, _Write[String](_Text))
    h.assert_eq[U64](20, step.interval())
    stamp.stamp(1)
    _silent(h, step.accept("a", 1, 100))
    stamp.stamp(12)
    // A filter discards this record. Only the source clock advances.
    step.sweep(139, false)
    _silent(h, step.pull())
    h.assert_true(step.pull() is None)
    step.sweep(140, false)
    _Value(h, step.pull() as _Result, "a/10/1")
    h.assert_true(step.pull() is None)
    step.sweep(180, false)
    h.assert_true(step.pull() is None)
    stamp.stamp(10)
    _silent(h, step.accept("a", 3, 181))
    stamp.stamp(11)
    _silent(h, step.accept("a", 4, 182))
    stamp.stamp(21)
    _Value(h, step.accept("a", 5, 183), "a/20/1")
    step.sweep(184, true)
    _Value(h, step.pull() as _Result, "a/30/1")
    h.assert_true(step.pull() is None)
    _silent(h, step.accept("skip", 6, 184))
    h.assert_eq[String](
      "window / key limit 2", step.accept("b", 7, 185) as String)
    stamp.stamp(U64.max_value())
    h.assert_eq[String](
      "window / timestamp out of range", step.accept("a", 8, 186) as String)

  fun _silent(h: pt.TestHelper, action: (_Result | None)) =>
    try h.assert_eq[USize](0, (action as Array[ByteSeq] val).size())
    else h.fail("expected an empty output")
    end

class \nodoc\ iso _TestWindowDriver is pt.UnitTest
  fun name(): String => "windows/driver"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let src = Fitzroy.source[String]("Input", input)
    let spec = Fitzroy.range_windows(10).aligned().over(_WindowCount)
    let expanded = src.to[String](_Repeat, 2)
    let pipeline = expanded.key_by(_OneGroup).to_window(spec, 1)
      .to[String](_Repeat, 2)
    let driver = _Driver(pipeline._bind(_Write[String](_Text), []))
    let control = driver.windows() as _WindowControl
    _Drain(h, driver, "0", [])?
    _Drain(h, driver, "9", [])?
    _Drain(h, driver, "10", ["group/9/4"; "group/9/4"])?
    driver.sweep(control, 0, true)
    h.assert_true(driver.resume() is None)
    for i in [as USize: 1; 2].values() do
      _Value(h, driver.resume() as _Result, "group/19/4")
      h.assert_true(driver.blocked())
      h.assert_true(driver.resume() is None)
      h.assert_true(driver.written())
    end
    h.assert_true(driver.resume() is None)
    h.assert_true(driver.resume() is None)
    h.assert_true(driver.idle())
    h.assert_eq[U64](3, driver.records())
    h.assert_eq[U64](3, driver.completed())
    h.assert_true(driver.close() is None)

primitive \nodoc\ _ZeroTime
  fun decode(data: _Bytes): String => String.from_array(data)
  fun event_time_ns(input: String): U64 => 0

class \nodoc\ iso _TestWindowSchedule is pt.UnitTest
  fun name(): String => "windows/schedule"

  fun _driver(limit: USize = 2): _Driver =>
    let input = TCPSourceConfig[String].u32_be(_ZeroTime, "::1", 0)
    let src = Fitzroy.source[String]("Input", input)
    let spec = Fitzroy.range_windows(10).aligned().over(_WindowCount)
    let pipeline = src.key_by(_Word).to_window(spec, 3)
      .to[String](_Repeat, limit)
    _Driver(pipeline._bind(_Write[String](_Text), []))

  fun apply(h: pt.TestHelper) ? =>
    for draining in [true; false].values() do
      let driver = _driver()
      let schedule =
        _WindowSchedule(_WatchStub, driver, driver.windows() as _WindowControl)
      let timer = schedule.arm()
      _Drain(h, driver, "a", [])?
      _Drain(h, driver, "b", [])?
      if draining then
        h.assert_true(schedule.finish(true))
        h.assert_true(driver.resume() is None)
        h.assert_true(driver.resume() isnt None)
        h.assert_true(driver.blocked())
      else
        h.assert_true(schedule.take(timer))
      end
      schedule.abort()
      h.assert_false(schedule.take(timer))
      h.assert_false(schedule.poll())
      h.assert_true(driver.stopped())
      h.assert_false(driver.written())
      h.assert_true(driver.resume() is None)
    end

    let all = _driver()
    for key in ["skip"; "a"; "b"].values() do _Drain(h, all, key, [])? end
    all.sweep(all.windows() as _WindowControl, 0, true)
    var count: USize = 0
    var turns: USize = 0
    while all.pending() and (turns < 20) do
      turns = turns + 1
      match all.resume()
      | let output: Array[ByteSeq] val =>
        count = count + 1
        h.assert_true(all.written())
      | let reason: String => h.fail(reason)
      end
    end
    h.assert_eq[USize](4, count)
    h.assert_true(all.idle())
    h.assert_eq[U64](3, all.records())

    let limited = _driver(1)
    _Drain(h, limited, "a", [])?
    limited.sweep(limited.windows() as _WindowControl, 0, true)
    h.assert_true(limited.resume() is None)
    _Value(h, limited.resume() as _Result, "a/9/1")
    h.assert_true(limited.written())
    let failure = limited.resume() as String
    h.assert_eq[String]("stage 2 / Twice / output limit 1", failure)
    h.assert_eq[String](
      failure, _InputEnd(true, limited, _Frames(128), failure) as String)

class \nodoc\ iso _TestWindowProgress is pt.UnitTest
  fun name(): String => "windows/progress"

  fun apply(h: pt.TestHelper) ? =>
    let stamp: _FrameTime = _FrameTime
    let read = _TimedRead[String](_Word, _Write[String](_Text), stamp)
    let before = time.Time.now()._1.u64()
    _Value(h, read("x".array(), 1), "x")
    let seconds = stamp.event / 1_000_000_000
    h.assert_true((before <= seconds) and (seconds <= time.Time.now()._1.u64()))

    let spec = Fitzroy.range_windows(10).aligned().over(_WindowCount)
    let clock: _FrameTime = _FrameTime
    let step =
      _WindowStep[String, String, _Counter](
        _Word, spec, 2, "", clock, _Write[String](_Text))
    clock.stamp(0)
    step.accept("a", 1, 100)
    clock.stamp(10)
    step.accept("b", 2, 101)
    step.sweep(102, false)
    var emitted: USize = 0
    for i in [as USize: 1; 2].values() do
      let buffers = step.pull() as Array[ByteSeq] val
      if buffers.size() > 0 then
        _Value(h, buffers, "a/9/1")
        emitted = emitted + 1
      end
    end
    h.assert_eq[USize](1, emitted)
    h.assert_true(step.pull() is None)

    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let src = Fitzroy.source[String]("Input", input)
    let other =
      _WindowStep[String, String, _Counter](
        _Word, spec, 2, "", clock, _Write[String](_Text))
    clock.stamp(20)
    other.accept("a", 1, 100)
    clock.stamp(30)
    other.accept("b", 2, 101)
    clock.stamp(28)
    _Value(h, other.accept("a", 3, 102), "a/29/2")

    let windows = Fitzroy.range_windows(9).aligned().over(_WindowCount)
    let pipeline = src.to[String](_Letters, 2).key_by(_Word)
      .to_window(windows, 2).to[String](_Parts, 1)
    let driver = _Driver(pipeline._bind(_Write[String](_Text), []))
    // Timestamps 12 and 21 each expand into the same two keys.
    _Drain(h, driver, "12", [])?
    _Drain(h, driver, "21", ["2/20/1"], "stage 3 / Parts / output limit 1")?

class \nodoc\ iso _TestWindowReadBudget is pt.UnitTest
  fun name(): String => "windows/read-budget"

  fun apply(h: pt.TestHelper) =>
    let budget = _ReadBudget
    h.assert_eq[U64](30_000, budget.resume(0))
    h.assert_true(budget.pause(29_000_500_000))
    h.assert_eq[U64](1_000, budget.resume(50_000_000_000))
    h.assert_true(budget.pause(50_000_500_000))
    h.assert_eq[U64](999, budget.resume(60_000_000_000))
    h.assert_false(budget.pause(60_999_000_000))
    budget.reset()
    h.assert_eq[U64](30_000, budget.resume(70_000_000_000))
    h.assert_false(budget.pause(100_000_000_001))
