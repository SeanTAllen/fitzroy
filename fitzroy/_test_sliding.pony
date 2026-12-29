use pt = "pony_test"

class \nodoc\ iso _TestSlideConfig is pt.UnitTest
  fun name(): String => "windows/sliding/config"

  fun apply(h: pt.TestHelper) ? =>
    let base = Fitzroy.range_windows(10)
    let policy = LateDataPolicy.fire_per_message()
    let delayed = base.with_delay(10)
    let chosen = delayed.with_slide(3).aligned().with_late_data_policy(policy)
    let swapped = base.with_late_data_policy(policy).with_slide(3)
      .with_delay(10).unaligned().aligned()
    let clock: _FrameTime = _FrameTime
    for builder in [chosen; swapped].values() do
      let spec = builder.over(_WindowCount)
      h.assert_true(spec._align())
      h.assert_true(spec._policy() is policy)
      let step = spec._step(_Word, 1, "", clock, _Write[String](_Text))
      let sliding = step as _SlidingStep[String, String, _Counter]
      h.assert_eq[U64](40, sliding.interval())
    end
    for simple in [base; chosen.with_slide(10).with_delay(0)].values() do
      let step = simple.over(_WindowCount)
        ._step(_Word, 1, "", clock, _Write[String](_Text))
      let tumbling = step as _WindowStep[String, String, _Counter]
      h.assert_eq[U64](20, tumbling.interval())
    end
    for slide in [as U64: 0; 11; U64.max_value()].values() do
      h.assert_eq[String](
        "invalid window slide",
        base.with_slide(slide).over(_WindowCount)._issue() as String)
    end
    let limit = (U64.max_value() / 4) - 10
    h.assert_true(base.with_delay(limit).over(_WindowCount)._issue() is None)
    h.assert_eq[String](
      "invalid window delay",
      base.with_delay(limit + 1).over(_WindowCount)._issue() as String)
    let delayed_spec = base.with_delay(1).aligned().over(_WindowCount)
    let timed = delayed_spec._step(_Word, 1, "", clock, _Write[String](_Text))
      as _SlidingStep[String, String, _Counter]
    h.assert_eq[U64](22, timed.interval())
    clock.stamp(10)
    _SlideResults(h, timed.accept("a", 1, 1), [])?
    clock.stamp(19)
    _SlideResults(h, timed.accept("a", 2, 2), [])?
    clock.stamp(20)
    _SlideResults(h, timed.accept("a", 3, 3), ["a/9/0"])?
    clock.stamp(30)
    _SlideResults(h, timed.accept("a", 4, 4), ["a/19/2"])?

primitive \nodoc\ _SlideKey
  fun apply(input: String): String =>
    if input == "100" then "b" else "a" end

class \nodoc\ iso _TestSlideDriver is pt.UnitTest
  fun name(): String => "windows/sliding/driver"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let src = Fitzroy.source[String]("Input", input)
    let builder = Fitzroy.range_windows(10).aligned()
      .with_late_data_policy(LateDataPolicy.fire_per_message())
    let spec = builder.with_slide(5).over(_WindowCount)
    let keys = src.key_by(_SlideKey).to_window(spec, 2)
    let arriving = _Driver(keys._bind(_Write[String](_Text), []))
    _Drain(h, arriving, "10", [])?
    _Drain(h, arriving, "100", [])?
    _Drain(h, arriving, "18", ["a/19/4"; "a/24/2"])?
    for limit in [as USize: 2; 3].values() do
      let parts = keys.to[String](_Parts, limit)
      let driver = _Driver(parts._bind(_Write[String](_Text), []))
      _Drain(h, driver, "10", [])?
      _Drain(h, driver, "100", [])?
      if limit == 2 then
        let reason = "stage 2 / Parts / output limit 2"
        _Drain(h, driver, "9", ["a/19/2"; "a/24/0"], reason)?
      else
        _Drain(h, driver, "9", ["a/19/2"; "a/24/0"; "a/9/1"])?
      end
    end
    let driver = _Driver(keys._bind(_Write[String](_Text), []))
    _Drain(h, driver, "10", [])?
    _Drain(h, driver, "100", [])?
    h.assert_true(driver.start("9".array()) is None)
    for expected in ["a/19/2"; "a/24/0"; "a/9/1"].values() do
      _Value(h, driver.resume() as _Result, expected)
      h.assert_true(driver.blocked())
      h.assert_true(driver.resume() is None)
      h.assert_eq[U64](2, driver.completed())
      h.assert_true(driver.written())
    end
    h.assert_true(driver.resume() is None)
    h.assert_eq[U64](3, driver.completed())

class \nodoc\ _SlideCheck
  let _h: pt.TestHelper
  let _policy: LateDataPolicyValue
  let _state: _Sliding[String, String, _Counter]
  embed _output: _WindowOutput[String] =
    _WindowOutput[String](_Write[String](_Text))
  var _watermark: U64

  new create(
    h: pt.TestHelper,
    width: U64,
    slide: U64,
    delay: U64,
    first: U64,
    policy: LateDataPolicyValue = _DropLate)
  =>
    _h = h
    _policy = policy
    _watermark = first
    let timing = _WindowTiming(width, slide, delay)
    let spec = Fitzroy.range_windows(width).with_slide(slide)
      .with_delay(delay).with_late_data_policy(policy).over(_WindowCount)
    _state = _Sliding[String, String, _Counter]("a", spec, timing, first, 0)

  fun ref send(event: U64, expected: Array[String] val, input: String = "x") ?
  =>
    _watermark = _watermark.max(event)
    let result = _state.receive(input, event, _watermark, _policy, _output, 1)
    _SlideResults(_h, result, expected)?

  fun ref flush(expected: Array[String] box) ? =>
    _SlideResults(_h, _state.swept(_watermark, true, _output), expected)?

primitive \nodoc\ _SlideResults
  fun apply(h: pt.TestHelper, initial: _Result, expected: Array[String] box) ?
  =>
    var index: USize = 0
    var result: (_Result | None) = initial
    let pending =
      match initial
      | let p: _Pending => p
      end
    var turns: USize = 0
    while result isnt None do
      match result
      | let buffers: Array[ByteSeq] val if buffers.size() > 0 =>
        _Value(h, buffers, expected(index)?)
        index = index + 1
      | let reason: String => h.fail(reason)
      end
      turns = turns + 1
      // Allow 33 turns for a window with 2,049 panes. A turn visits
      // up to 64. Allow for the initial result and one deferred event.
      if turns > ((expected.size() * 33) + 2) then error end
      result =
        match pending
        | let p: _Pending => p.pull()
        end
    end
    h.assert_eq[USize](expected.size(), index)

class \nodoc\ iso _TestSlideFlush is pt.UnitTest
  fun name(): String => "windows/sliding/flush"

  fun apply(h: pt.TestHelper) ? =>
    _SlideCheck(h, 10, 4, 0, 0)
      .> send(0, [])?
      .> send(101, ["a/9/1"; "a/13/0"; "a/17/0"])?
      .> send(103, [])?
      .> flush(["a/104/2"; "a/108/2"; "a/112/1"])?

    let place = LateDataPolicy.place_in_oldest_window()
    let fire = LateDataPolicy.fire_per_message()
    for policy in [as LateDataPolicyValue: _DropLate; fire; place].values() do
      let s = _SlideCheck(h, 10, 3, 10, 100, policy)
      s.send(100, [])?
      s.flush(["a/97/0"; "a/100/1"; "a/103/1"; "a/106/1"; "a/109/1"])?
      if policy is fire then s.send(101, ["a/101/1"])?
      else s.send(101, [])?
      end
      if policy is place then s.flush(["a/112/1"])?
      else s.flush([])?
      end
      s.flush([])?
    end

    let near = U64.max_value() - 10
    let end_key = _SlideCheck(h, 10, 5, 0, near, place)
    end_key.send(near, [])?
    end_key.flush(["a/18446744073709551614/1"])?
    var i: USize = 0
    while i < 4 do
      end_key.send(near, [])?
      end_key.flush(["a/18446744073709551615/1"])?
      i = i + 1
    end
    end_key.flush([])?

    let many = _SlideCheck(h, 10, 2, 1_000, 10_000)
    many.send(10_000, [])?
    many.send(10_001, [], "xxx")?
    many.send(10_002, [], "xxxxx")?
    let expected = Array[String]
    var j: U64 = 0
    while j < 502 do
      let total =
        if j < 496 then "0"
        elseif j == 496 then "4"
        elseif j < 501 then "9"
        else "5"
        end
      expected.push("a/" + (9_009 + (j * 2)).string() + "/" + total)
      j = j + 1
    end
    many.flush(expected)?

class \nodoc\ iso _TestSlideProgress is pt.UnitTest
  fun name(): String => "windows/sliding/progress"

  fun apply(h: pt.TestHelper) ? =>
    let wide = Fitzroy.range_windows(130).with_slide(1).over(_WindowCount)
    let out = _WindowOutput[String](_Write[String](_Text))
    let dense =
      _Sliding[String, String, _Counter]("a", wide, wide._timing(), 0, 0)
    var i: U64 = 0
    while i < 130 do
      let result = dense.receive("x", i, i, _DropLate, out, 1)
      h.assert_eq[USize](0, (result as Array[ByteSeq] val).size())
      i = i + 1
    end
    let pending = dense.receive("x", 130, 130, _DropLate, out, 1) as _Pending
    h.assert_eq[USize](0, (pending.pull() as Array[ByteSeq] val).size())
    h.assert_eq[USize](0, (pending.pull() as Array[ByteSeq] val).size())
    _Value(h, pending.pull() as _Result, "a/129/130")
    h.assert_eq[USize](0, (pending.pull() as Array[ByteSeq] val).size())
    h.assert_true(pending.pull() is None)

    let width = U64.max_value() / 4
    let spec = Fitzroy.range_windows(width).with_slide(1).over(_WindowCount)
    let sparse =
      _Sliding[String, String, _Counter]("skip", spec, spec._timing(), 0, 0)
    sparse.receive("x", 0, 0, _DropLate, out, 1)
    let far = width * 2
    let many = sparse.receive("x", far, far, _DropLate, out, 1) as _Pending
    h.assert_eq[USize](0, (many.pull() as Array[ByteSeq] val).size())
    h.assert_eq[U64](1, sparse.start)
    h.assert_eq[USize](0, (many.pull() as Array[ByteSeq] val).size())
    h.assert_eq[U64](2, sparse.start)

class \nodoc\ iso _TestSlideSweep is pt.UnitTest
  fun name(): String => "windows/sliding/sweep"

  fun apply(h: pt.TestHelper) ? =>
    let clock: _FrameTime = _FrameTime
    let spec = Fitzroy.range_windows(10).with_slide(3).with_delay(10)
      .aligned().over(_WindowCount)
    let step = spec._step(_Word, 2, "slide / ", clock, _Write[String](_Text))
      as _SlidingStep[String, String, _Counter]
    clock.stamp(100)
    step.accept("a", 1, 10)
    clock.stamp(120)
    step.sweep(89, false)
    h.assert_eq[USize](0, (step.pull() as Array[ByteSeq] val).size())
    h.assert_true(step.pull() is None)
    step.sweep(90, false)
    _SlideResults(
      h,
      step.pull() as _Result,
      ["a/97/0"; "a/100/1"; "a/103/1"; "a/106/1"; "a/109/1"])?
    h.assert_true(step.pull() is None)
    h.assert_eq[U64](120, clock.watermark)
    step.sweep(190, false)
    h.assert_true(step.pull() is None)
    step.accept("b", 3, 200)
    h.assert_eq[String](
      "slide / key limit 2", step.accept("c", 4, 201) as String)
    clock.stamp(U64.max_value() - 21)
    h.assert_eq[String](
      "slide / timestamp out of range", step.accept("b", 5, 202) as String)
    let source: _FrameTime = _FrameTime
    let active = spec._step(_Word, 2, "", source, _Write[String](_Text))
      as _SlidingStep[String, String, _Counter]
    source.stamp(100)
    active.accept("a", 1, 10)
    source.stamp(110)
    active.accept("b", 2, 20)
    active.sweep(40, false)
    var closed: USize = 0
    var keys: USize = 2
    while keys > 0 do
      keys = keys - 1
      match active.pull() as _Result
      | let pending: _Pending =>
        closed = closed + 1
        _SlideResults(h, pending, ["a/97/0"])?
      | let buffers: Array[ByteSeq] val => h.assert_eq[USize](0, buffers.size())
      else error
      end
    end
    h.assert_eq[USize](1, closed)
    h.assert_true(active.pull() is None)
    active.sweep(80, false)
    _SlideResults(h, active.pull() as _Result, [])?
    _SlideResults(h, active.pull() as _Result, [])?
    h.assert_true(active.pull() is None)

class \nodoc\ iso _TestSlideGroups is pt.UnitTest
  fun name(): String => "windows/sliding/groups"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let src = Fitzroy.source[String]("Input", input)
    let spec = Fitzroy.range_windows(10).with_slide(5).with_delay(5)
      .aligned().over(_WindowCount)
    let keys = src.key_by(_SlideKey).to_window(spec, 2)
    for limit in [as USize: 1; 2].values() do
      let parts = keys.to[String](_Parts, limit)
      let driver = _Driver(parts._bind(_Write[String](_Text), []))
      _Drain(h, driver, "99", [])?
      _Drain(h, driver, "100", [])?
      driver.sweep(driver.windows() as _WindowControl, 0, true)
      let expected: Array[String] =
        ["a/103/2"; "a/108/2"; "b/104/3"; "b/109/3"]
      var turns: USize = 0
      while driver.pending() and not driver.stopped() do
        turns = turns + 1
        if turns > 30 then error end
        match driver.resume()
        | let output: Array[ByteSeq] val =>
          let value = output(0)? as String
          let i = expected.find(value where predicate = {(a, b) => a == b })?
          expected.delete(i)?
          h.assert_true(driver.written())
        | let reason: String =>
          h.assert_eq[String]("stage 2 / Parts / output limit 1", reason)
        end
      end
      if limit == 1 then
        h.assert_true(driver.stopped())
        h.assert_eq[USize](3, expected.size())
      else
        h.assert_true(driver.idle())
        h.assert_eq[USize](0, expected.size())
      end
    end
