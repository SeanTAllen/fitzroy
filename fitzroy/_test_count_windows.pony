use pt = "pony_test"

primitive \nodoc\ _CountSum is Aggregation[USize, String, _Counter]
  fun name(): String => "Sum"
  fun initial_accumulator(): _Counter => _Counter

  fun update(input: USize, acc: _Counter) =>
    acc.value = acc.value + input

  fun combine(left: _Counter box, right: _Counter box): _Counter =>
    // Count windows never combine panes.
    _Unreachable()
    _Counter

  fun output(key: String, last: U64, acc: _Counter box): (String | None) =>
    if acc.value != 7 then last.string() + "/" + acc.value.string() end

class \nodoc\ iso _TestCountWindows is pt.UnitTest
  fun name(): String => "windows/count"

  fun apply(h: pt.TestHelper) ? =>
    let group = _Counting[USize, String, _Counter]("a", _CountSum)
    h.assert_true(group.flush(0) is None)
    for n in [as USize: 2; 3; 4].values() do
      h.assert_true(group(n, 4, 100) is None)
    end
    h.assert_eq[String]("99/14", group(5, 4, 99) as String)
    for n in [as USize: 1; 2; 3].values() do
      h.assert_true(group(n, 4, 100) is None)
    end
    h.assert_eq[String]("108/10", group(4, 4, 108) as String)
    for n in [as USize: 10; 20; 30].values() do
      h.assert_true(group(n, 4, 110) is None)
    end
    h.assert_eq[String]("113/100", group(40, 4, 113) as String)
    h.assert_true(group(7, 1, 114) is None)
    h.assert_eq[String]("115/1", group(1, 1, 115) as String)
    h.assert_true(group(7, 2, 116) is None)
    h.assert_true(group.flush(117) is None)
    h.assert_true(group(2, 2, 118) is None)
    h.assert_eq[String]("119/2", group.flush(119) as String)
    h.assert_true(group.flush(120) is None)

class \nodoc\ iso _TestCountWatermark is pt.UnitTest
  fun name(): String => "windows/count-watermark"

  fun apply(h: pt.TestHelper) ? =>
    let clock: _FrameTime = _FrameTime
    let step =
      _CountStep[String, String, _Counter](
        _Word, _WindowCount, 2, 2, "count / ", clock, _Write[String](_Text))
    h.assert_eq[U64](5_000_000_000, step.interval())
    clock.stamp(10)
    _skip(h, step("a", 1))?
    clock.stamp(50)
    _skip(h, step("b", 2))?
    clock.stamp(20)
    _Value(h, step("b", 3), "b/20/2")
    // The source stamps this frame before a filter discards it.
    clock.stamp(90)
    step.sweep(1, false)
    let one = step.pull() as Array[ByteSeq] val
    let two = step.pull() as Array[ByteSeq] val
    if one.size() == 0 then
      _Value(h, two, "a/50/1")
    else
      _Value(h, one, "a/50/1")
      _skip(h, two)?
    end
    h.assert_true(step.pull() is None)
    step.sweep(2, true)
    h.assert_true(step.pull() is None)

    clock.stamp(5)
    _skip(h, step("b", 5))?
    step.sweep(3, false)
    _Value(h, step.pull() as _Result, "b/90/1")
    h.assert_true(step.pull() is None)
    h.assert_eq[String]("count / key limit 2", step("c", 6) as String)

    clock.stamp(U64.max_value())
    for i in [as U64: 7; 9].values() do
      _skip(h, step("a", i))?
      _Value(h, step("a", i + 1), "a/18446744073709551615/2")
    end
    _skip(h, step("a", 11))?
    step.sweep(4, true)
    _Value(h, step.pull() as _Result, "a/18446744073709551615/1")
    h.assert_true(step.pull() is None)

    let single =
      _CountStep[String, String, _Counter](
        _Word, _WindowCount, 1, 1, "", clock, _Write[String](_Text))
    clock.stamp(3)
    _Value(h, single("a", 1), "a/3/1")
    single.sweep(0, true)
    h.assert_true(single.pull() is None)

  fun _skip(h: pt.TestHelper, result: _Result) ? =>
    h.assert_eq[USize](0, (result as Array[ByteSeq] val).size())

class \nodoc\ iso _TestCountPath is pt.UnitTest
  fun name(): String => "windows/count-path"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let src = Fitzroy.source[String]("Input", input)
    let keys = src.key_by(_Word)
    let bad = Fitzroy.count_windows(0).over(_WindowCount)
    h.assert_eq[String](
      "stage 1 / Count / window count must be positive",
      keys.to_window(bad, 1).to_sink(sink)._prepare() as String)
    let counts = Fitzroy.count_windows(2).over(_WindowCount)
    let windows: Windows[String, String, _Counter] = counts
    let first = keys.to_window(windows, 2)
    h.assert_eq[String](
      "stage 1 / Count / windows require one worker",
      first.to_sink(sink)._prepare() as String)
    let ranges = Fitzroy.range_windows(10).over(_WindowCount)
    let both = first.key_by(_Word).to_window(ranges, 1)
    h.assert_eq[String](
      "stage 2 / Count / only one window stage is supported",
      both.to_sink(sink)._prepare() as String)
    let replay = ReplaySourceConfig[String](_Stamp, "::1", 0, "r")
    let job = Fitzroy.replay_source[String]("Input", replay)
      .key_by(_Word).to_window(counts, 1).to_sink(sink)
    h.assert_eq[String](
      "stage 1 / Count / replay requires overlapping range windows",
      job._checkpoint_spec("A", "1") as String)

    let four = keys.to_window(Fitzroy.count_windows(4).over(_WindowCount), 1)
    let groups = _Driver(four._bind(_Write[String](_Text), []))
    for i in [as USize: 1; 2; 3].values() do _Drain(h, groups, "5", [])? end
    _Drain(h, groups, "5", ["5/5/4"])?
    _Drain(h, groups, "5", [])?
    groups.sweep(groups.windows() as _WindowControl, 0, true)
    _Value(h, groups.resume() as _Result, "5/5/1")
    h.assert_true(groups.written())
    h.assert_true(groups.resume() is None)
    h.assert_true(groups.idle())

    let expanded = src.to[String](_Repeat, 2).to[String](_Repeat, 4)
    let limited = expanded.key_by(_Word).to_window(counts, 1)
      .to[String](_Parts, 1)
    let driver = _Driver(limited._bind(_Write[String](_Text), []))
    _Drain(h, driver, "5", ["5/5/2"], "stage 4 / Parts / output limit 1")?

    let pipe = first.to[String](_Repeat, 2)
    let a = _Driver(pipe._bind(_Write[String](_Text), []))
    let b = _Driver(pipe._bind(_Write[String](_Text), []))
    _Drain(h, a, "5", [])?
    _Drain(h, b, "5", [])?
    _Drain(h, b, "5", ["5/5/2"; "5/5/2"])?
    _Drain(h, a, "6", [])?
    a.sweep(a.windows() as _WindowControl, 0, true)
    var saw_five = false
    var saw_six = false
    for group in [as USize: 1; 2].values() do
      h.assert_true(a.resume() is None)
      var first_output: String = ""
      for i in [as USize: 1; 2].values() do
        let output = a.resume() as Array[ByteSeq] val
        if i == 1 then
          first_output = output(0)? as String
          if first_output == "5/6/1" then saw_five = true end
          if first_output == "6/6/1" then saw_six = true end
        end
        _Value(h, output, first_output)
        h.assert_true(a.blocked())
        h.assert_true(a.resume() is None)
        h.assert_true(a.written())
      end
      h.assert_true(a.resume() is None)
    end
    h.assert_true(a.resume() is None)
    h.assert_true(saw_five and saw_six)
    h.assert_true(a.idle())
    h.assert_eq[U64](2, a.completed())

    let tiny = first.to[String](_Repeat, 1)
    let failed = _Driver(tiny._bind(_Write[String](_Text), []))
    _Drain(h, failed, "7", [])?
    failed.sweep(failed.windows() as _WindowControl, 0, false)
    h.assert_true(failed.resume() is None)
    _Value(h, failed.resume() as _Result, "7/7/1")
    h.assert_true(failed.written())
    h.assert_eq[String](
      "stage 2 / Twice / output limit 1", failed.resume() as String)
    h.assert_true(failed.stopped())
