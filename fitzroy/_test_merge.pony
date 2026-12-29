use pt = "pony_test"

primitive \nodoc\ _FixedSymbol
  fun apply(input: String): String => "a"

primitive \nodoc\ _MergeFixture
  fun source(): Pipeline[String] =>
    let input = TCPSourceConfig[String].u32_be(_Word, "127.0.0.1", 0)
    Fitzroy.source[String]("Input", input)

  fun sink(): TCPSinkConfig[String] =>
    TCPSinkConfig[String](_Text, "127.0.0.1", 9000)

  fun apply(limit: USize = 1): _MergedLaunch =>
    let src = source()
    let left = src.key_by(_Word)
    let right = src.local_key_by(_FixedSymbol)
    left.merge[String](right).to[String, _Counter](_Count, limit)
      .to_sink(sink())._binding()

class \nodoc\ iso _TestMergeKeys is pt.UnitTest
  fun name(): String => "merge/keys"

  fun apply(h: pt.TestHelper) ? =>
    let launch = _MergeFixture()
    (let a, let b) = launch.bind()
    _Value(h, a("a".array(), 1), "1")
    _Value(h, b("b".array(), 2), "2")
    _Value(h, a("a".array(), 3), "3")
    h.assert_eq[String](
      "shared / stage 1 / Count / key limit 1", a("b".array(), 4) as String)
    (let fresh, let other) = launch.bind()
    _Value(h, other("b".array(), 1), "1")
    _Value(h, fresh("a".array(), 2), "2")
    let huge = recover val Array[U8].init('x', _Limits.bytes() + 1) end
    h.assert_eq[String](
      "shared / stage 1 / Count / key too large", fresh(huge, 3) as String)

class \nodoc\ iso _TestMergeTurns is pt.UnitTest
  fun name(): String => "merge/turns"

  fun apply(h: pt.TestHelper) ? =>
    (let a, let b) = _MergeFixture(3).bind()
    let turns = _MergeTurns(a, b)
    h.assert_true(turns.next() is _MergeWait)
    turns.offer(_LeftInput, "a".array())
    turns.offer(_RightInput, "b".array())
    _Value(h, turns.next() as _Result, "1")
    h.assert_true(turns.next() is _MergeWait)
    h.assert_true(turns.written())
    h.assert_true((turns.next() as _MergeLane).side is _LeftInput)
    turns.offer(_LeftInput, "b".array())
    _Value(h, turns.next() as _Result, "2")
    h.assert_true(turns.written())
    h.assert_true((turns.next() as _MergeLane).side is _RightInput)
    turns.finish(_RightInput)
    _Value(h, turns.next() as _Result, "1")
    turns.finish(_LeftInput)
    h.assert_true(turns.next() is _MergeWait)
    h.assert_true(turns.written())
    h.assert_true((turns.next() as _MergeLane).side is _LeftInput)
    h.assert_true(turns.next() is _MergeDrain)
    h.assert_true(turns.next() is _MergeWait)
    h.assert_eq[U64](3, turns.records())
    let full = _MergeTurns(a, b, U64.max_value())
    full.offer(_RightInput, "a".array())
    h.assert_eq[String](
      "right / input / record count overflow", full.next() as String)

class \nodoc\ iso _TestMergeBudget is pt.UnitTest
  fun name(): String => "merge/budget"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let left = src.to[String](_Parts, 3).key_by(_Word)
    let right = src.key_by(_Word)
    let launch = left.merge[String](right).to[String, _Counter](_Count, 1)
      .to[String](_Parts, 1).to_sink(_MergeFixture.sink())._binding()
    (let a, let b) = launch.bind()
    let turns = _MergeTurns(a, b)
    turns.offer(_RightInput, "a".array())
    h.assert_true(turns.next() is None)
    _Value(h, turns.next() as _Result, "1")
    turns.offer(_LeftInput, "a,a".array())
    h.assert_true(turns.next() is _MergeWait)
    h.assert_true(turns.written())
    h.assert_true((turns.next() as _MergeLane).side is _RightInput)
    h.assert_true(turns.next() is None)
    h.assert_true(turns.next() is None)
    _Value(h, turns.next() as _Result, "2")
    h.assert_true(turns.written())
    h.assert_true(turns.next() is None)
    h.assert_true(turns.next() is None)
    h.assert_eq[String](
      "left / shared / stage 2 / Parts / output limit 1",
      turns.next() as String)
    h.assert_eq[U64](2, turns.records())

class \nodoc\ iso _TestMergeGate is pt.UnitTest
  fun name(): String => "merge/startup"

  fun apply(h: pt.TestHelper) =>
    let early = _MergeGate
    h.assert_false(early.can_bind(0, 6000))
    h.assert_true(early.can_bind(6000, 0))
    h.assert_true(early.can_bind(0, 0))
    early.bound(_LeftInput)
    h.assert_true(early.can_bind(0, 6000))
    early.started()
    h.assert_false(early.ready())
    early.bound(_RightInput)
    h.assert_true(early.ready())
    let late = _MergeGate
    late.bound(_RightInput)
    h.assert_true(late.can_bind(0, 6000))
    late.bound(_LeftInput)
    h.assert_false(late.ready())
    late.started()
    h.assert_true(late.ready())

class \nodoc\ iso _TestMergeConfig is pt.UnitTest
  fun name(): String => "merge/config"

  fun apply(h: pt.TestHelper) ? =>
    h.assert_eq[String](
      "shared / stage 1 / Count / max_keys must be positive",
      _MergeFixture(0).endpoints() as String)
    let src = _MergeFixture.source()
    let left = src.key_by(_Word)
    let sink = _MergeFixture.sink()
    let merged = left.merge[String](left).to[String, _Counter](_Count, 1)
    let bad = merged.to[String](_Parts, 0).to_sink(sink)
    h.assert_eq[String](
      "shared / stage 2 / Parts / max_outputs must be positive",
      bad._binding().endpoints() as String)
    let fixed = TCPSourceConfig[String].u32_be(_Word, "127.0.0.1", 6000)
    let same = Fitzroy.source[String]("Same", fixed).key_by(_Word)
    let duplicate = same.merge[String](same).to[String, _Counter](_Count, 1)
    h.assert_eq[String](
      "merge requires distinct source endpoints",
      duplicate.to_sink(sink)._binding().endpoints() as String)
    let windows = Fitzroy.range_windows(10).over(_WindowCount)
    let right = left.to_window(windows, 1).key_by(_Word)
    let app = left.merge[String](right).to[String, _Counter](_Count, 1)
      .to_sink(sink)
    h.assert_eq[String](
      "right / merge does not support windows",
      app._binding().endpoints() as String)
    let bad_left = src.to[String](_Parts, 0).key_by(_Word)
    let bad_app = bad_left.merge[String](left).to[String, _Counter](_Count, 1)
      .to_sink(sink)
    h.assert_eq[String](
      "left / stage 1 / Parts / max_outputs must be positive",
      bad_app._binding().endpoints() as String)
    let bad_sink = TCPSinkConfig[String](_Text, "127.0.0.1", 0)
    h.assert_eq[String](
      "sink port must be nonzero",
      merged.to_sink(bad_sink)._binding().endpoints() as String)

primitive \nodoc\ _LargeMergeKey
  fun apply(input: String): String =>
    let size = if input == "a" then _Limits.bytes() else _Limits.bytes() + 1 end
    String.from_array(recover val Array[U8].init('x', size) end)

class \nodoc\ iso _TestMergePrefix is pt.UnitTest
  fun name(): String => "merge/prefix"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let prefix = src.key_by(_LargeMergeKey).to[String, _Counter](_Count, 1)
    let branch = prefix.key_by(_Word)
    let merged = branch.merge[String](branch).to[String, _Counter](_Count, 1)
    (let a, let b) = merged.to_sink(_MergeFixture.sink())._binding().bind()
    _Value(h, a("a".array(), 1), "1")
    _Value(h, b("a".array(), 2), "2")
    h.assert_eq[String](
      "stage 1 / Count / key too large", a("b".array(), 3) as String)
    h.assert_eq[String](
      "shared / stage 1 / Count / key limit 1", b("a".array(), 4) as String)
    let table =
      _KeyTable[String, String, _Counter](_Count, 1, _Write[String](_Text))
    let original = "a long string".trim(0, 1)
    _Value(h, table.selected("a", original, 1), "1")
    let stored = table.states.keys().next()?
    h.assert_eq[String](original, stored)
    h.assert_true(original isnt stored)
