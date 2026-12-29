use pt = "pony_test"

class \nodoc\ _Sessions
  let _h: pt.TestHelper
  embed _clock: _FrameTime = _FrameTime
  let _step: _EphemeralStep[String, String, _Counter]
  var _frame: U64 = 0

  new create(h: pt.TestHelper, spec: EphemeralWindowsBuilder, limit: USize) =>
    _h = h
    _step = spec.over(_WindowCount)
      ._step(_Word, limit, "session / ", _clock, _Write[String](_Text))

  fun interval(): U64 => _step.interval()

  fun ref filtered(stamp: U64) => _clock.stamp(stamp)

  fun ref send(key: String, stamp: U64, expected: String = "") ? =>
    _frame = _frame + 1
    _clock.stamp(stamp)
    let result = _step.accept(key, _frame, 100)
    if expected.size() > 0 then
      _Value(_h, result, expected)
    else
      _h.assert_eq[USize](0, (result as Array[ByteSeq] val).size())
    end

  fun ref full(key: String, stamp: U64, limit: USize) ? =>
    _frame = _frame + 1
    _clock.stamp(stamp)
    _h.assert_eq[String](
      "session / key limit " + limit.string(),
      _step.accept(key, _frame, 100) as String)

  fun ref sweep(
    expected: Array[String] val,
    now: U64 = 101,
    ending: Bool = false,
    visits: (USize | None) = None)
    ?
  =>
    _step.sweep(now, ending)
    let remaining: Array[String] = expected.clone()
    var pulls: USize = 0
    while true do
      match \exhaustive\ _step.pull()
      | None => break
      | let buffers: Array[ByteSeq] val =>
        if buffers.size() > 0 then
          _h.assert_eq[USize](1, buffers.size())
          let value = buffers(0)? as String
          let i = remaining.find(value where predicate = {(a, b) => a == b })?
          remaining.delete(i)?
        end
      else error
      end
      pulls = pulls + 1
      if pulls > 10 then error end
    end
    _h.assert_eq[USize](0, remaining.size())
    match visits
    | let n: USize => _h.assert_eq[USize](n, pulls)
    end

class \nodoc\ iso _TestEphemeral is pt.UnitTest
  fun name(): String => "windows/ephemeral/boundaries"

  fun apply(h: pt.TestHelper) ? =>
    let base = Fitzroy.ephemeral_windows(10, 5)
    let fire = base.with_late_data_policy(LateDataPolicy.fire_per_message())
      .with_delay(3)
    let s = _Sessions(h, fire, 1)
    h.assert_eq[U64](13, s.interval())
    s.send("a", 5)?
    s.send("a", 14)?
    s.send("a", 15)?
    s.send("a", 16, "a/16/4")?
    s.send("a", 0, "a/0/1")?
    s.send("a", 19, "a/19/1")?
    s.send("a", 20, "a/20/1")?
    s.send("b", 20)?
    s.send("b", 40, "b/40/2")?
    s.send("a", 40)?
    s.sweep(["a/18446744073709551615/1"] where ending = true)?

    let reversed = base.with_delay(3)
      .with_late_data_policy(LateDataPolicy.fire_per_message())
    let late = _Sessions(h, reversed, 1)
    h.assert_eq[U64](13, late.interval())
    late.send("a", 0)?
    late.send("a", 11, "a/11/2")?
    late.send("a", 1, "a/1/1")?

    let drop = _Sessions(h, base, 1)
    h.assert_eq[U64](10, drop.interval())
    drop.send("a", 0)?
    drop.send("a", 11, "a/11/2")?
    drop.send("a", 12)?
    drop.full("b", 14, 1)?

    _Sessions(h, Fitzroy.ephemeral_windows(1, U64.max_value()), 1)
      .> send("a", 0)?
      .> send("a", 2, "a/2/2")?
      .> full("b", 3, 1)?

    _Sessions(h, Fitzroy.ephemeral_windows(10, 0), 1)
      .> send("a", 0)?
      .> send("a", 10)?
      .> sweep([])?
      .> send("a", 11, "a/11/3")?
      .> send("b", 20)?
      .> full("c", 31, 1)?

class \nodoc\ iso _TestEphemeralSweep is pt.UnitTest
  fun name(): String => "windows/ephemeral/sweep"

  fun apply(h: pt.TestHelper) ? =>
    let base = Fitzroy.ephemeral_windows(10, 5)
    for early in [true; false].values() do
      let s = _Sessions(h, base, 2)
      s.send("a", 0)?
      s.send("b", 20)?
      if early then
        s.sweep(["a/20/1"])?
        s.send("a", 21)?
      else
        s.send("a", 21, "a/21/2")?
      end
      s.sweep([])?
    end

    let mixed = _Sessions(h, base, 4)
    mixed.send("a", 0)?
    mixed.send("b", 1)?
    mixed.send("c", 5)?
    mixed.send("d", 15)?
    mixed.sweep(["a/15/1"; "b/15/1"])?
    mixed.send("e", 16)?
    mixed.send("b", 16)?
    mixed.send("f", 21)?
    mixed.sweep(["c/21/1"])?
    mixed.send("g", 31)?
    mixed.sweep(["d/31/1"; "e/31/1"])?
    mixed.sweep(
      ["f/18446744073709551615/1"; "g/18446744073709551615/1"]
      where ending = true)?
    mixed.sweep([] where ending = true)?

    _Sessions(h, base.with_delay(2), 2)
      .> send("a", 1)?
      .> filtered(13)
      .> sweep([])?
      .> send("a", 2, "a/13/2")?
      .> send("b", U64.max_value())?
      .> sweep([] where now = 123)?
      .> send("b", 1)?
      .> sweep(["b/18446744073709551615/2"] where now = 124)?
      .> send("b", 2)?
      .> sweep(["b/18446744073709551615/1"] where ending = true)?

class \nodoc\ iso _TestEphemeralDriver is pt.UnitTest
  fun name(): String => "windows/ephemeral/driver"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let source = Fitzroy.source[String]("Input", input)
    let expanded = source.to[String](_DoubleLate, 2).key_by(_OneGroup)
    let fire = LateDataPolicy.fire_per_message()
    for post in [as U64: 0; 20].values() do
      let spec = Fitzroy.ephemeral_windows(10, post)
        .with_late_data_policy(fire).over(_WindowCount)
      let pipeline = expanded.to_window(spec, 1)
      let parts = pipeline.to[String](_Parts, 1)
      let driver = _Driver(parts._bind(_Write[String](_Text), []))
      _Drain(h, driver, "0", [])?
      if post == 0 then
        _Drain(h, driver, "15", ["group/15/3"])?
        driver.sweep(driver.windows() as _WindowControl, 0, true)
        h.assert_true(driver.resume() is None)
        _Value(h, driver.resume() as _Result, "group/18446744073709551615/2")
        h.assert_true(driver.blocked())
        h.assert_true(driver.resume() is None)
        h.assert_true(driver.written())
        h.assert_true(driver.resume() is None)
        h.assert_true(driver.resume() is None)
        h.assert_true(driver.idle())
      else
        let msg = "stage 3 / Parts / output limit 1"
        _Drain(h, driver, "15", ["group/15/3"], msg)?
      end
    end

    let filter = Fitzroy.ephemeral_windows(10, 20)
      .with_late_data_policy(fire)
      .over[String, _LateResult, _LateAcc](_LateFilter)
    let clock: _FrameTime = _FrameTime
    let sink: _LateSink = _LateSink
    let step = filter._step(_OneGroup, 1, "", clock, sink)
    clock.stamp(0)
    step.accept("x", 1, 0)
    clock.stamp(11)
    step.accept("xx", 2, 0)
    h.assert_eq[USize](0, sink.seen.size())
    step.accept("xx", 2, 0)
    h.assert_array_eq[String](["11/2/false"], sink.seen)

    let other = filter._step(_OneGroup, 1, "", clock, sink)
    other.accept("x", 3, 0)
    clock.stamp(25)
    other.accept("x", 4, 0)
    h.assert_array_eq[String](["11/2/false"; "25/2/false"], sink.seen)

class \nodoc\ iso _TestEphemeralConfig is pt.UnitTest
  fun name(): String => "windows/ephemeral/config"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let keys = Fitzroy.source[String]("Input", input).key_by(_Word)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let limit = U64.max_value() / 2
    for width in [as U64: 0; limit + 1].values() do
      let spec = Fitzroy.ephemeral_windows(width, 0).over(_WindowCount)
      h.assert_eq[String](
        "stage 1 / Count / invalid trigger range",
        keys.to_window(spec, 1).to_sink(sink)._prepare() as String)
    end
    let base = Fitzroy.ephemeral_windows(1, U64.max_value())
    let good = base.with_delay(limit - 1).over(_WindowCount)
    h.assert_true(good._issue() is None)
    for delay in [limit; U64.max_value()].values() do
      let spec = base.with_delay(delay).over(_WindowCount)
      h.assert_eq[String](
        "stage 1 / Count / invalid window delay",
        keys.to_window(spec, 1).to_sink(sink)._prepare() as String)
    end

class \nodoc\ iso _TestEphemeralRemoval is pt.UnitTest
  fun name(): String => "windows/ephemeral/removal"

  fun apply(h: pt.TestHelper) ? =>
    let base = Fitzroy.ephemeral_windows(10, 0)
    _Sessions(h, base, 2)
      .> send("a", 0)?
      .> send("b", 0)?
      .> send("b", 11, "b/11/2")?
      .> send("c", 11)?
      .> sweep(["a/11/1"])?
      .> sweep(["c/18446744073709551615/1"] where ending = true)?

    let s = _Sessions(h, base, 3)
    var stamp: U64 = 0
    for i in [as U64: 11; 22; 33; 44].values() do
      s.send("a", stamp)?
      s.send("b", stamp)?
      s.send("c", stamp)?
      s.send("b", i, "b/" + i.string() + "/2")?
      s.send("d", i)?
      s.sweep(["a/" + i.string() + "/1"; "c/" + i.string() + "/1"])?
      s.sweep(["d/18446744073709551615/1"] where ending = true)?
      stamp = i
    end

    _Sessions(h, Fitzroy.ephemeral_windows(10, 100), 3)
      .> send("a", 0)?
      .> send("b", 1)?
      .> send("a", 11, "a/11/2")?
      .> send("c", 12)?
      .> sweep(["b/12/1"])?
      .> sweep([])?
      .> full("d", 13, 3)?

class \nodoc\ iso _TestEphemeralRetention is pt.UnitTest
  fun name(): String => "windows/ephemeral/retention"

  fun apply(h: pt.TestHelper) ? =>
    _Sessions(h, Fitzroy.ephemeral_windows(10, 20), 4)
      .> send("a", 0)?
      .> send("b", 1)?
      .> send("c", 11)?
      .> sweep(["a/11/1"] where visits = 1)?
      .> send("d", 12)?
      .> sweep(["b/12/1"] where visits = 1)?
      .> send("d", 13)?
      .> sweep([] where visits = 0)?
      .> send("c", 41, "c/41/2")?
      .> send("e", 41)?
      .> sweep(["d/41/2"] where visits = 3)?
      .> send("f", 52)?
      .> sweep(["e/52/1"] where visits = 2)?
      .> sweep(["f/18446744073709551615/1"] where now = 120, visits = 2)?
      .> send("g", 53)?
      .> send("h", 64)?
      .> sweep(["g/64/1"] where visits = 1)?

    _Sessions(h, Fitzroy.ephemeral_windows(10, 5), 2)
      .> send("a", 0)?
      .> send("b", 11)?
      .> sweep(["a/11/1"] where visits = 1)?
      .> send("b", 15)?
      .> sweep([] where visits = 1)?
      .> send("c", 15)?
