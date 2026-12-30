use buffered = "buffered"
use c = "collections"
use pt = "pony_test"
use random = "random"

class \nodoc\ iso _TestTopologies is pt.UnitTest
  let _seeded: Bool

  new iso create(seeded: Bool = false) => _seeded = seeded

  fun name(): String =>
    if _seeded then "topology/seeded" else "topology/every-edge" end

  fun apply(h: pt.TestHelper) ? =>
    if _seeded then
      _longer(h)?
      return
    end
    let sample = _TopologyModel("dlg")
    h.assert_array_eq[USize]([2; 3], sample.keyed)
    h.assert_array_eq[USize]([1], sample.plain)
    h.assert_array_eq[USize]([0; 0], sample.keys()?)
    h.assert_eq[String]("a0xl1g1;a0yl1g2;", sample.frame("a0")?)
    h.assert_array_eq[USize]([2; 1], sample.keys()?)
    h.assert_eq[String]("b0xl2g1;b0yl2g2;", sample.frame("b0")?)
    h.assert_array_eq[USize]([2; 2], sample.keys()?)
    let shapes = c.Set[String]
    _visit(h, "", shapes)?
    h.assert_eq[USize](399, shapes.size())

  fun _longer(h: pt.TestHelper) ? =>
    let seed =
      try Main.make().test_seed(h.env.vars)?
      else
        h.fail("FITZROY_TEST_SEED must be a decimal U64 without leading zeros")
        return
      end
    h.log("FITZROY_TEST_SEED=" + seed.string())
    _check(h, "dddmmmmm")?
    let sample = _LongShapes(42)?
    h.assert_array_eq[String](sample, _LongShapes(42)?)
    h.assert_ne[String](
      "|".join(sample.values()), "|".join(_LongShapes(0)?.values()))
    let shapes = _LongShapes(seed)?
    h.assert_eq[USize](32, shapes.size())
    let families = c.Set[String]
    for shape in shapes.values() do
      h.assert_true((shape.size() >= 4) and (shape.size() <= 8), shape)
      h.assert_true(shape.count("d") <= 3, shape)
      for prefix in ["ddd"; "df"; "lC"; "gg"].values() do
        if shape.at(prefix) then families.set(prefix) end
      end
      try _check(h, shape)?
      else
        h.fail("cannot check " + shape)
        error
      end
    end
    h.assert_eq[USize](4, families.size())

  fun _visit(h: pt.TestHelper, prefix: String, seen: c.Set[String]) ? =>
    for letter in "mfdglCL".values() do
      let shape: String val = prefix + String.from_array([letter])
      seen.set(shape)
      try _check(h, shape)?
      else
        h.fail("cannot check " + shape)
        error
      end
      if shape.size() < 3 then _visit(h, shape, seen)? end
    end

  fun _check(h: pt.TestHelper, shape: String) ? =>
    let inputs: Array[String] val =
      ["a0"; "a1"; "-0"; "b0"; "a0"; "a0"; "c2"; "a3"; "z9"]
    let model = _TopologyModel(shape)
    let expected = Array[String]
    let snapshots = Array[Array[USize] val]
    snapshots.push(model.keys()?)
    for input in inputs.values() do
      expected.push(model.frame(input)?)
      snapshots.push(model.keys()?)
    end

    let pipe = _pipeline(shape)?
    let out = TCPSinkConfig[String](_TopologyText, "::1", 1)
    let plan = pipe.to_sink(out)._prepare() as _Routes
    h.assert_eq[USize](model.counts.size(), plan.edges.size(), shape)
    h.assert_eq[USize](model.preferred, plan.preferred(), shape)
    let direct = _Driver(pipe._bind(_Write[String](_TopologyText), []))
    let local = _Partitions.local(pipe.collect()._prefix())
    h.assert_false(local.connector, shape)
    h.assert_array_eq[USize](model.keyed, local.state, shape)
    h.assert_array_eq[USize](model.plain, local.stateless, shape)
    _run(h, shape + " direct", inputs, expected, snapshots, direct)?
    for i in plan.edges.keys() do
      let context: String val = shape + " edge " + i.string()
      try
        let before = plan.sender(i)?
        let after = _Driver(plan.receiver(i)?)
        (let keyed, let plain) = model.stages(i)?
        let source = _Partitions.pair(plan.edges, true, i)
        let sink = _Partitions.pair(plan.edges, false, i)
        h.assert_true(source.connector, context)
        h.assert_false(sink.connector, context)
        h.assert_array_eq[USize](
          model.keyed.slice(0, keyed), source.state, context)
        h.assert_array_eq[USize](
          model.plain.slice(0, plain), source.stateless, context)
        h.assert_array_eq[USize](model.keyed.slice(keyed), sink.state, context)
        h.assert_array_eq[USize](
          model.plain.slice(plain), sink.stateless, context)
        _run(h, context, inputs, expected, snapshots, before, after, keyed)?
        h.assert_eq[U64](model.counts(i)?, after.records(), context)
        h.assert_eq[U64](model.counts(i)?, after.completed(), context)
        h.assert_true(after.idle(), context)
      else
        h.fail("cannot run " + context)
        error
      end
    end

  fun _run(
    h: pt.TestHelper,
    context: String,
    inputs: Array[String] val,
    expected: Array[String] box,
    snapshots: Array[Array[USize] val] box,
    before: _Driver,
    after: (_Driver | None) = None,
    keyed: USize = 0)
    ?
  =>
    // One start plus up to eight values and eight exhausted iterators
    // per stage. Three doubles followed by five maps take 102 turns.
    let limit: USize = if _seeded then 129 else 100 end
    _keys(h, context, snapshots(0)?, before, after, keyed)
    for (i, input) in inputs.pairs() do
      let at: String val = context + " input " + i.string()
      try
        let result = _RunFrame(before, input.array(), after, limit)?
        h.assert_eq[String](expected(i)?, result, at)
        _keys(h, at, snapshots(i + 1)?, before, after, keyed)
        h.assert_true(before.idle(), at)
        h.assert_eq[U64](i.u64() + 1, before.completed(), at)
      else
        h.fail("cannot process " + at)
        error
      end
    end

  fun _keys(
    h: pt.TestHelper,
    context: String,
    expected: Array[USize] val,
    before: _Driver,
    after: (_Driver | None),
    keyed: USize)
  =>
    match after
    | let sink: _Driver =>
      h.assert_array_eq[USize](
        expected.slice(0, keyed), before.key_counts(), context)
      h.assert_array_eq[USize](
        expected.slice(keyed), sink.key_counts(), context)
    else
      h.assert_array_eq[USize](expected, before.key_counts(), context)
    end

  fun _pipeline(shape: String): Pipeline[String] ? =>
    var pipe = _MergeFixture.source()
    for letter in shape.values() do
      pipe =
        match letter
        | 'm' | 'f' | 'd' => pipe.to[String](_TopologyMap(letter), 8)
        else
          let keyed =
            match letter
            | 'g' => pipe.key_by(_FirstByte)
            | 'l' => pipe.local_key_by(_LastByte)
            | 'C' => pipe.collect()
            | 'L' => pipe.local_collect()
            else error
            end
          keyed.to[String, _Counter](_TopologyCount(letter), 256)
        end
    end
    pipe

// Each prefix forces one interaction. Vary the available operations
// for the rest of the chain without exceeding eight values per frame.
primitive \nodoc\ _LongShapes
  fun apply(seed: U64): Array[String] val ? =>
    let rng = random.Rand.from_u64(seed)
    let shapes = recover iso Array[String](32) end
    for prefix in ["ddd"; "df"; "lC"; "gg"].values() do
      var i: USize = 0
      while i < 8 do
        let size = 4 + (i % 5)
        let choices = Array[U8]
        for op in "mfglCL".values() do
          if rng.int(2) == 1 then choices.push(op) end
        end
        // Keep the double last so we can exclude it after three uses.
        let singles = choices.size()
        if rng.int(2) == 1 then choices.push('d') end
        let shape = prefix.clone()
        var doubles = prefix.count("d")
        while shape.size() < size do
          let n = if doubles == 3 then singles else choices.size() end
          let op: U8 = if n == 0 then 'm' else choices(rng.int[USize](n))? end
          if op == 'd' then doubles = doubles + 1 end
          shape.push(op)
        end
        shapes.push(consume shape)
        i = i + 1
      end
    end
    consume shapes

primitive \nodoc\ _FirstByte
  fun apply(input: String): String => input.substring(0, 1)

primitive \nodoc\ _LastByte
  fun apply(input: String): String => input.substring(-1)

primitive \nodoc\ _TopologyText
  fun apply(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [input; ";"]

class \nodoc\ val _TopologyMap
  let _kind: U8

  new val create(kind: U8) => _kind = kind

  fun name(): String => String.from_array([_kind])

  fun apply(input: String): Iterator[String] =>
    let out = Array[String]
    match _kind
    | 'm' => out.push(input + "m")
    | 'f' =>
      if (not input.at("-")) and (not input.at("x", -1)) then
        out.push(input + "f")
      end
    | 'd' =>
      out.push(input + "x")
      out.push(input + "y")
    end
    out.values()

class \nodoc\ val _TopologyCount
  let _tag: String

  new val create(kind: U8) => _tag = String.from_array([kind])

  fun name(): String => _tag
  fun initial_state(): _Counter => _Counter

  fun apply(input: String, state: _Counter): String =>
    input + _tag + _Count(input, state)

// Materialize each stage before computing the next. The driver under
// test instead pulls one output through all stages before the next.
class \nodoc\ _TopologyModel
  let _shape: String
  embed _tables: Array[Array[USize]] = Array[Array[USize]]
  let counts: Array[U64] = [0; 0]
  let keyed: Array[USize] = Array[USize]
  let plain: Array[USize] = Array[USize]
  // Source and decode precede the first computation. A cut on a key
  // selection leaves its computation on the receiving worker.
  let stages: Array[(USize, USize)] = [(0, 0); (0, 0)]
  var preferred: USize = 1

  new create(shape: String) =>
    _shape = shape
    var local = false
    var global = false
    for (i, op) in shape.array().pairs() do
      _tables.push(Array[USize].init(0, 256))
      match op
      | 'l' | 'L' =>
        local = true
        _edge()
        keyed.push(i + 1)
      | 'g' | 'C' =>
        if not global then
          if local or (i == 0) then preferred = counts.size() end
          global = true
        end
        _edge()
        keyed.push(i + 1)
      else
        plain.push(i + 1)
      end
      _edge()
    end
    if local and (not global) then preferred = counts.size() end
    _edge()

  fun ref _edge() =>
    counts.push(0)
    stages.push((keyed.size(), plain.size()))

  fun keys(): Array[USize] val ? =>
    let snapshot = recover trn Array[USize] end
    for position in keyed.values() do
      var n: USize = 0
      for count in _tables(position - 1)?.values() do
        if count != 0 then n = n + 1 end
      end
      snapshot.push(n)
    end
    consume snapshot

  fun ref frame(input: String): String ? =>
    var values: Array[String] = [input]
    counts(0)? = counts(0)? + 1
    counts(1)? = counts(1)? + 1
    var edge: USize = 2
    for (i, op) in _shape.array().pairs() do
      let next = Array[String]
      let table = _tables(i)?
      if (op == 'g') or (op == 'l') or (op == 'C') or (op == 'L') then
        counts(edge)? = counts(edge)? + values.size().u64()
        edge = edge + 1
      end
      for value in values.values() do
        let last = value(value.size() - 1)?
        match op
        | 'm' => next.push(value + "m")
        | 'f' =>
          if (value(0)? != '-') and (last != 'x') then
            next.push(value + "f")
          end
        | 'd' =>
          next.push(value + "x")
          next.push(value + "y")
        else
          let key: USize =
            match op
            | 'g' => value(0)?.usize()
            | 'l' => last.usize()
            | 'C' | 'L' => 0
            else error
            end
          table(key)? = table(key)? + 1
          let symbol: String val = _shape.substring(i.isize(), (i + 1).isize())
          next.push(value + symbol + table(key)?.string())
        end
      end
      values = next
      counts(edge)? = counts(edge)? + values.size().u64()
      edge = edge + 1
    end
    counts(edge)? = counts(edge)? + values.size().u64()
    let result = recover trn String end
    for value in values.values() do
      result.append(value)
      result.push(0x3b)
    end
    consume result
