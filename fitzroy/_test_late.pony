use pt = "pony_test"

class \nodoc\ iso _TestLatePolicy is pt.UnitTest
  fun name(): String => "windows/late/policy"

  fun apply(h: pt.TestHelper) ? =>
    let base = Fitzroy.range_windows(10)
    let fire = LateDataPolicy.fire_per_message()
    let place = LateDataPolicy.place_in_oldest_window()
    let chosen = base.with_late_data_policy(fire).aligned()
    let spec = chosen.over(_WindowCount)
    let changed = chosen.with_late_data_policy(place)
    h.assert_true(changed.over(_WindowCount)._align())
    h.assert_true(changed.unaligned().over(_WindowCount)._policy() is place)
    h.assert_true(spec._policy() is fire)
    let drop = base.over(_WindowCount)._policy()
    h.assert_true(drop is LateDataPolicy.drop())
    h.assert_true(chosen.with_late_data_policy(drop)
      .over(_WindowCount)._policy() is drop)

    let ignore = _Tumbling[String, String, _Counter]("a", spec, 100, 0)
    (let empty, let skipped) = ignore("x", 5, 100, drop)
    h.assert_true((empty is None) and (skipped is None))
    h.assert_eq[String]("a/109/0", ignore.flush() as String)

    let first = _Tumbling[String, String, _Counter]("a", spec, 100, 0)
    (let open, let single) = first("xx", 5, 100, fire)
    h.assert_true(open is None)
    h.assert_eq[String]("a/5/2", single as String)
    h.assert_eq[String]("a/109/0", first.flush() as String)

    let gap = _Tumbling[String, String, _Counter]("a", spec, 0, 0)
    gap("x", 0, 0, fire)
    (let closed, let late) = gap("xx", 15, 30, fire)
    h.assert_eq[String]("a/9/1", closed as String)
    h.assert_eq[String]("a/15/2", late as String)
    h.assert_true(gap.flush() is None)
    (let last, let extra) = gap("xxx", 39, 50, fire)
    h.assert_eq[String]("a/39/3", last as String)
    h.assert_true(extra is None)

class \nodoc\ iso _TestLatePlacement is pt.UnitTest
  fun name(): String => "windows/late/placement"

  fun apply(h: pt.TestHelper) ? =>
    let place = LateDataPolicy.place_in_oldest_window()
    let spec = Fitzroy.range_windows(10).with_late_data_policy(place)
      .over(_WindowCount)
    let gap = _Tumbling[String, String, _Counter]("a", spec, 0, 0)
    gap("x", 0, 0, place)
    (let closed, let extra) = gap("xx", 15, 30, place)
    h.assert_eq[String]("a/9/1", closed as String)
    h.assert_true(extra is None)
    h.assert_eq[String]("a/39/2", gap.flush() as String)
    h.assert_true(gap.flush() is None)

    let idle = _Tumbling[String, String, _Counter]("a", spec, 0, 0)
    idle("x", 0, 0, place)
    idle("x", 9, 9, place)
    h.assert_eq[String]("a/9/2", idle.flush() as String)
    idle("x", 10, 10, place)
    h.assert_eq[String]("a/28/1", idle.flush() as String)
    idle("x", 20, 20, place)
    h.assert_eq[String]("a/38/1", idle.flush() as String)
    h.assert_true(idle.flush() is None)

    let near = U64.max_value() - 10
    let end_key = _Tumbling[String, String, _Counter]("z", spec, near, 0)
    end_key("x", near, near, place)
    h.assert_eq[String]("z/18446744073709551614/1", end_key.flush() as String)
    for i in [as USize: 1; 2].values() do
      end_key("xx", near, near, place)
      h.assert_eq[String]("z/18446744073709551615/2", end_key.flush() as String)
      h.assert_true(end_key.flush() is None)
    end

primitive \nodoc\ _LateKey
  fun apply(input: String): String =>
    if input == "30" then "b" else "a" end

primitive \nodoc\ _DoubleLate
  fun name(): String => "DoubleLate"

  fun apply(input: String): Iterator[String] =>
    if input == "15" then _Repeat(input) else _Parts(input) end

class \nodoc\ iso _TestLateDriver is pt.UnitTest
  fun name(): String => "windows/late/driver"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Stamp, "::1", 0)
    let src = Fitzroy.source[String]("Input", input)
    let spec = Fitzroy.range_windows(10).aligned()
      .with_late_data_policy(LateDataPolicy.fire_per_message())
      .over(_WindowCount)
    let pipeline = src.to[String](_DoubleLate, 2).key_by(_LateKey)
      .to_window(spec, 2)
    for limit in [as USize: 2; 3].values() do
      let parts = pipeline.to[String](_Parts, limit)
      let driver = _Driver(parts._bind(_Write[String](_Text), []))
      _Drain(h, driver, "0", [])?
      _Drain(h, driver, "30", [])?
      if limit == 2 then
        let reason = "stage 3 / Parts / output limit 2"
        _Drain(h, driver, "15", ["a/9/1"; "a/15/2"], reason)?
      else
        _Drain(h, driver, "15", ["a/9/1"; "a/15/2"; "a/15/2"])?
        h.assert_eq[U64](3, driver.completed())
      end
    end

    let keys = src.key_by(_LateKey).to_window(spec, 2)
    for abort in [true; false].values() do
      let driver = _Driver(keys._bind(_Write[String](_Text), []))
      _Drain(h, driver, "0", [])?
      _Drain(h, driver, "30", [])?
      h.assert_true(driver.start("15".array()) is None)
      _Value(h, driver.resume() as _Result, "a/9/1")
      h.assert_true(driver.blocked())
      h.assert_true(driver.resume() is None)
      h.assert_eq[U64](2, driver.completed())
      if abort then
        h.assert_eq[String](
          "output / incomplete write", driver.close() as String)
        h.assert_false(driver.written())
        h.assert_true(driver.resume() is None)
      else
        h.assert_true(driver.written())
        _Value(h, driver.resume() as _Result, "a/15/2")
        h.assert_true(driver.written())
        h.assert_true(driver.resume() is None)
        h.assert_true(driver.idle())
        h.assert_eq[U64](3, driver.completed())
      end
    end

class \nodoc\ _LateAcc
  var value: USize = 0
  var combined: Bool = false

type _LateResult is ((U64, USize, Bool) | None)

primitive \nodoc\ _LateFilter is Aggregation[String, _LateResult, _LateAcc]
  fun name(): String => "LateFilter"
  fun initial_accumulator(): _LateAcc => _LateAcc

  fun update(input: String, acc: _LateAcc) =>
    acc.value = acc.value + input.size()

  fun combine(left: _LateAcc box, right: _LateAcc box): _LateAcc =>
    let result = _LateAcc
    result.combined = true
    result.value = left.value + right.value
    result

  fun output(key: String, last: U64, acc: _LateAcc box): _LateResult =>
    if (acc.value % 2) == 0 then (last, acc.value, acc.combined) end

class \nodoc\ _LateSink is _Step[_LateResult]
  embed seen: Array[String] = Array[String]

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(input: _LateResult, frame: U64): _Result =>
    match input
    | (let ts: U64, let size: USize, let combined: Bool) =>
      seen.push(ts.string() + "/" + size.string() + "/" + combined.string())
    else seen.push("unexpected None")
    end
    recover val Array[ByteSeq] end

class \nodoc\ iso _TestLateSuppression is pt.UnitTest
  fun name(): String => "windows/late/suppression"

  fun apply(h: pt.TestHelper) =>
    let spec = Fitzroy.range_windows(10).aligned()
      .with_late_data_policy(LateDataPolicy.fire_per_message())
      .over[String, _LateResult, _LateAcc](_LateFilter)
    for first in ["x"; "xx"].values() do
      for second in ["x"; "xx"].values() do
        let dest: _LateSink = _LateSink
        let clock: _FrameTime = _FrameTime
        let step =
          _WindowStep[String, _LateResult, _LateAcc](
            _OneGroup, spec, 1, "", clock, dest)
        clock.stamp(0)
        step.accept(first, 1, 1)
        clock.stamp(30)
        clock.stamp(15)
        let action = step.accept(second, 3, 3)
        match action
        | let pair: _Pending =>
          h.assert_eq[USize](0, dest.seen.size())
          h.assert_true(pair.pull() isnt None)
          h.assert_eq[USize](1, dest.seen.size())
          h.assert_true(pair.pull() isnt None)
          h.assert_true(pair.pull() is None)
        | let reason: String => h.fail(reason)
        end
        let expected = Array[String]
        if first == "xx" then expected.push("9/2/true") end
        if second == "xx" then expected.push("15/2/false") end
        h.assert_array_eq[String](expected, dest.seen)
      end
    end
