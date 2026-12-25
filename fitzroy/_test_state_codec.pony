use buffered = "buffered"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestStateSlot is pt.UnitTest
  fun name(): String => "state-codec/slot-roundtrip"

  fun apply(h: pt.TestHelper) ? =>
    let empty_slots = Array[_StateSlot]
    let no_keys = _Split[String, String](_Words(), _PassWord, 2)
    no_keys.bind(_Write[String](_Text) where slots = empty_slots)
    h.assert_eq[USize](0, empty_slots.size())

    let input = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let pub_with =
      Fitzroy.source[String]("Input", input)
        .key_by(_Word)
        .to(_FirstTag where max_keys = 4, state_codec = _CounterCodec)
    let pub_slots = Array[_StateSlot]
    let pub_head = pub_with._bind(_Write[String](_Text), pub_slots)
    h.assert_eq[USize](1, pub_slots.size())
    h.assert_eq[String]("counter/1", pub_slots(0)?.schema() as String)
    h.assert_true(pub_slots(0)?.load("seed", _CounterBytes(3)) is None)
    _Value(h, pub_head("seed".array(), 1), "1:seed=4")
    let pub_saved = _CaptureSlot(h, pub_slots(0)?)?
    h.assert_eq[USize](1, pub_saved.size())
    h.assert_eq[String]("seed", pub_saved(0)?._1)
    h.assert_array_eq[U8](_CounterBytes(4), pub_saved(0)?._2)

    let pub_without =
      Fitzroy.source[String]("Input", input)
        .key_by(_Word)
        .to(_FirstTag where max_keys = 4)
    let none_slots = Array[_StateSlot]
    pub_without._bind(_Write[String](_Text), none_slots)
    h.assert_eq[USize](1, none_slots.size())
    h.assert_true(none_slots(0)?.schema() is _SlotMissingCodec)
    h.assert_true(none_slots(0)?.entries() is _SlotMissingCodec)

    let first =
      _Via[String, String, _Counter](
        _Words(), _Word, _FirstTag, 5, _CounterCodec)
    let middle = _Split[String, String](first, _PassWord, 2)
    let third =
      _Via[String, String, _Counter](
        middle, _BucketKey, _SecondTag, 4, _SecondCodec)
    let slots = Array[_StateSlot]
    let driver = _Driver(third.bind(_Write[String](_Text) where slots = slots))
    h.assert_eq[USize](2, slots.size())
    h.assert_eq[USize](1, slots(0)?.position())
    h.assert_eq[String]("First", slots(0)?.name())
    h.assert_eq[USize](5, slots(0)?.limit())
    h.assert_eq[String]("counter/1", slots(0)?.schema() as String)
    h.assert_eq[USize](3, slots(1)?.position())
    h.assert_eq[String]("Second", slots(1)?.name())
    h.assert_eq[USize](4, slots(1)?.limit())
    h.assert_eq[String]("counter/2", slots(1)?.schema() as String)

    let backing: String val = "prefix-alpha-suffix"
    let slice: String val = backing.trim(7, 12)
    _Drain(h, driver, slice, ["2:1:alpha=1=1"])?
    _Drain(h, driver, slice, ["2:1:alpha=2=1"])?
    _Drain(h, driver, "beta", ["2:1:beta=1=2"])?

    let saved0 = _CaptureSlot(h, slots(0)?)?
    let saved1 = _CaptureSlot(h, slots(1)?)?
    h.assert_eq[USize](2, saved0.size())
    h.assert_eq[USize](2, saved1.size())

    let compact_slots = Array[_StateSlot]
    let compact_stage =
      _Via[String, String, _Counter](
        _Words(), _FixedKey(slice), _Count, 2, _CounterCodec)
    let compact =
      compact_stage.bind(_Write[String](_Text) where slots = compact_slots)
    _Value(h, compact("x".array(), 1), "1")
    let compact_it = compact_slots(0)?.entries() as _SlotEntries
    (let stored_key, _, let compact_status) = compact_it.next()
    h.assert_true(compact_status is None)
    h.assert_eq[String]("alpha", stored_key)
    h.assert_false(stored_key is slice)

    let restored_slots = Array[_StateSlot]
    let restored =
      _Driver(third.bind(_Write[String](_Text) where slots = restored_slots))
    h.assert_eq[USize](2, restored_slots.size())
    for (k, v) in saved0.values() do
      h.assert_true(restored_slots(0)?.load(k, v) is None)
    end
    for (k, v) in saved1.values() do
      h.assert_true(restored_slots(1)?.load(k, v) is None)
    end

    let loaded_key: String val = "gamma"
    let zero_slot = Array[_StateSlot]
    _Via[String, String, _Counter](_Words(), _Word, _Count, 2, _CounterCodec)
      .bind(_Write[String](_Text) where slots = zero_slot)
    h.assert_true(zero_slot(0)?.load(loaded_key, _CounterBytes(7)) is None)
    let zero_it = zero_slot(0)?.entries() as _SlotEntries
    (let got_key, let got_chunks, let zero_status) = zero_it.next()
    h.assert_true(zero_status is None)
    h.assert_true(got_key is loaded_key)
    h.assert_array_eq[U8](_CounterBytes(7), _Join(got_chunks))

    _Drain(h, driver, "alpha", ["2:1:alpha=3=1"])?
    _Drain(h, driver, "beta", ["2:1:beta=2=2"])?
    _Drain(h, driver, "gamma", ["2:1:gamma=1=3"])?
    _Drain(h, restored, "alpha", ["2:1:alpha=3=1"])?
    _Drain(h, restored, "beta", ["2:1:beta=2=2"])?
    _Drain(h, restored, "gamma", ["2:1:gamma=1=3"])?

    let empty_stage =
      _Via[String, String, _Counter](_Words(), _Word, _Count, 2, _EmptyCodec)
    let eslots = Array[_StateSlot]
    let ebound = empty_stage.bind(_Write[String](_Text) where slots = eslots)
    _Value(h, ebound("k".array(), 1), "1")
    let eit = eslots(0)?.entries() as _SlotEntries
    (let ek, let ev, let est1) = eit.next()
    h.assert_true(est1 is None)
    h.assert_eq[String]("k", ek)
    h.assert_eq[USize](0, ev.size())
    (_, _, let est2) = eit.next()
    h.assert_true(est2 is _SlotEnd)
    (_, _, let est3) = eit.next()
    h.assert_true(est3 is _SlotEnd)
    let rslots = Array[_StateSlot]
    let rbound = empty_stage.bind(_Write[String](_Text) where slots = rslots)
    h.assert_true(rslots(0)?.load("k", []) is None)
    h.assert_eq[USize](1, rslots(0)?.size())
    _Value(h, rbound("k".array(), 1), "6")

    h.for_all[U64](recover pt.Generators.u64() end)(
      {(bits, check) ? =>
        let keys: Array[String] val = [""; "a"; "A"; "a\x00b"]
        let path =
          _Via[String, String, _Counter](
            _Words(), _Word, _Count, 4, _CounterCodec)
        let src_slots = Array[_StateSlot]
        let orig = path.bind(_Write[String](_Text) where slots = src_slots)
        var stream = bits
        var i: USize = 0
        while i < 16 do
          let k = keys((stream and 3).usize())?
          orig(k.array(), (i + 1).u64()) as Array[ByteSeq] val
          stream = stream >> 2
          i = i + 1
        end
        let entries = _CaptureSlot(check, src_slots(0)?)?
        let dst_slots = Array[_StateSlot]
        let copy = path.bind(_Write[String](_Text) where slots = dst_slots)
        for (k, v) in entries.values() do
          check.assert_true(dst_slots(0)?.load(k, v) is None)
        end
        while i < 32 do
          let k = keys((stream and 3).usize())?
          let frame = (i + 1).u64()
          let left = orig(k.array(), frame) as Array[ByteSeq] val
          let right = copy(k.array(), frame) as Array[ByteSeq] val
          check.assert_array_eq[U8](_Join(left), _Join(right))
          stream = stream >> 2
          i = i + 1
        end
      })?

class \nodoc\ iso _TestStateSlotLimits is pt.UnitTest
  fun name(): String => "state-codec/limits-and-errors"

  fun apply(h: pt.TestHelper) ? =>
    let max = _Limits.bytes()
    let max_key: String val = "k".repeat_str(max)
    let max_val: _Bytes = recover val Array[U8].init('v', max) end

    let no_codec = _Via[String, String, _Counter](_Words(), _Word, _Count, 2)
    let mslots = Array[_StateSlot]
    let mbound = no_codec.bind(_Write[String](_Text) where slots = mslots)
    _Value(h, mbound("a".array(), 1), "1")
    h.assert_true(mslots(0)?.schema() is _SlotMissingCodec)
    h.assert_true(mslots(0)?.entries() is _SlotMissingCodec)
    h.assert_true(mslots(0)?.load("a", []) is _SlotMissingCodec)

    let empty_schema =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _EmptySchemaCodec)
    let sslots = Array[_StateSlot]
    empty_schema.bind(_Write[String](_Text) where slots = sslots)
    h.assert_true(sslots(0)?.schema() is _SlotEmptySchema)

    let stage =
      _Via[String, String, _Counter](_Words(), _Word, _Count, 2, _RawStateCodec)
    let eslots = Array[_StateSlot]
    stage.bind(_Write[String](_Text) where slots = eslots)
    h.assert_eq[USize](0, eslots(0)?.size())
    let empty_it = eslots(0)?.entries() as _SlotEntries
    (_, _, let empty_end) = empty_it.next()
    h.assert_true(empty_end is _SlotEnd)

    let lslots = Array[_StateSlot]
    let lbound = stage.bind(_Write[String](_Text) where slots = lslots)
    let slot = lslots(0)?
    h.assert_true(slot.load(max_key + "x", []) is _SlotKeyTooLarge)
    h.assert_true(slot.load("a", _Join([max_val; "x"])) is _SlotValueTooLarge)
    h.assert_true(slot.load(max_key, max_val) is None)
    h.assert_true(slot.load(max_key, max_val) is _SlotDuplicateKey)
    h.assert_true(slot.load("", []) is None)
    // Duplicate key at capacity still reports _SlotDuplicateKey.
    h.assert_true(slot.load("", []) is _SlotDuplicateKey)
    h.assert_true(slot.load("third", []) is _SlotKeyLimit)
    h.assert_eq[USize](2, slot.size())
    _Value(h, lbound("".array(), 1), "1")
    h.assert_eq[String](
      "stage 1 / Count / key limit 2", lbound("third".array(), 2) as String)

    let fslots = Array[_StateSlot]
    _Via[String, String, _Counter](_Words(), _Word, _Count, 2, _FailDecodeCodec)
      .bind(_Write[String](_Text) where slots = fslots)
    h.assert_true(fslots(0)?.load("a\x00b", [1]) is _SlotDecodeFailed)
    h.assert_eq[USize](0, fslots(0)?.size())

    let enc_fail = Array[_StateSlot]
    let ef =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _FailEncodeCodec)
      .bind(_Write[String](_Text) where slots = enc_fail)
    _Value(h, ef("a".array(), 1), "1")
    let ef_it = enc_fail(0)?.entries() as _SlotEntries
    (_, _, let ef_err) = ef_it.next()
    h.assert_true(ef_err is _SlotEncodeFailed)
    (_, _, let ef_sticky) = ef_it.next()
    h.assert_true(ef_sticky is _SlotEncodeFailed)

    let buf64: Array[ByteSeq] val =
      recover val Array[ByteSeq].init("x", 64) end
    let buf65: Array[ByteSeq] val =
      recover val Array[ByteSeq].init("", 65) end
    let exact_chunks: Array[ByteSeq] val = [max_val]
    let over_chunks: Array[ByteSeq] val = [max_val; "x"]

    let ok64 = Array[_StateSlot]
    let s64 =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _FixedChunks(buf64))
      .bind(_Write[String](_Text) where slots = ok64)
    _Value(h, s64("a".array(), 1), "1")
    _Value(h, s64("b".array(), 1), "1")
    let it64 = ok64(0)?.entries() as _SlotEntries
    (_, let got64, let st64a) = it64.next()
    h.assert_true(st64a is None)
    h.assert_true(got64 is buf64)
    (_, let got64b, let st64b) = it64.next()
    h.assert_true(st64b is None)
    h.assert_true(got64b is buf64)
    (_, _, let st64c) = it64.next()
    h.assert_true(st64c is _SlotEnd)

    let bad65 = Array[_StateSlot]
    let s65 =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _FixedChunks(buf65))
      .bind(_Write[String](_Text) where slots = bad65)
    _Value(h, s65("a".array(), 1), "1")
    _Value(h, s65("b".array(), 2), "1")
    let it65 = bad65(0)?.entries() as _SlotEntries
    (_, _, let st65) = it65.next()
    h.assert_true(st65 is _SlotTooManyBuffers)
    (_, _, let st65_sticky) = it65.next()
    h.assert_true(st65_sticky is _SlotTooManyBuffers)
    (_, _, let st65_after) = it65.next()
    h.assert_true(st65_after is _SlotTooManyBuffers)

    let ok1m = Array[_StateSlot]
    let s1m =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _FixedChunks(exact_chunks))
      .bind(_Write[String](_Text) where slots = ok1m)
    _Value(h, s1m(max_key.array(), 1), "1")
    let it1m = ok1m(0)?.entries() as _SlotEntries
    (let got1m_key, let got1m, let st1m) = it1m.next()
    h.assert_true(st1m is None)
    h.assert_eq[String](max_key, got1m_key)
    h.assert_true(got1m is exact_chunks)

    let bad1m = Array[_StateSlot]
    let sb1m =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _FixedChunks(over_chunks))
      .bind(_Write[String](_Text) where slots = bad1m)
    _Value(h, sb1m("a".array(), 1), "1")
    _Value(h, sb1m("b".array(), 2), "1")
    let itb1m = bad1m(0)?.entries() as _SlotEntries
    (_, _, let stb1m) = itb1m.next()
    h.assert_true(stb1m is _SlotValueTooLarge)
    (_, _, let stb1m_sticky) = itb1m.next()
    h.assert_true(stb1m_sticky is _SlotValueTooLarge)
    (_, _, let stb1m_after) = itb1m.next()
    h.assert_true(stb1m_after is _SlotValueTooLarge)

    let live_slots = Array[_StateSlot]
    let live =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _CounterCodec)
      .bind(_Write[String](_Text) where slots = live_slots)
    _Value(h, live(max_key.array(), 1), "1")
    h.assert_eq[String](
      "stage 1 / Count / key too large",
      live((max_key + "x").array(), 2) as String)
    h.assert_true(
      live_slots(0)?.load("late", _CounterBytes(1)) is _SlotOrderError)

    let order_slots = Array[_StateSlot]
    let order_head =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 4, _CounterCodec)
      .bind(_Write[String](_Text) where slots = order_slots)
    h.assert_true(order_slots(0)?.load("a", _CounterBytes(1)) is None)
    let load_it = order_slots(0)?.entries() as _SlotEntries
    h.assert_true(order_slots(0)?.load("b", _CounterBytes(1)) is None)
    (_, _, let load_ord1) = load_it.next()
    h.assert_true(load_ord1 is _SlotOrderError)
    (_, _, let load_ord2) = load_it.next()
    h.assert_true(load_ord2 is _SlotOrderError)

    let upd_it = order_slots(0)?.entries() as _SlotEntries
    (_, _, let upd_first) = upd_it.next()
    h.assert_true(upd_first is None)
    _Value(h, order_head("a".array(), 1), "2")
    (_, _, let upd_ord) = upd_it.next()
    h.assert_true(upd_ord is _SlotOrderError)

    let ins_it = order_slots(0)?.entries() as _SlotEntries
    (_, _, let ins_first) = ins_it.next()
    h.assert_true(ins_first is None)
    _Value(h, order_head("c".array(), 2), "1")
    (_, _, let ins_ord) = ins_it.next()
    h.assert_true(ins_ord is _SlotOrderError)

    let direct_stage =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _CounterCodec)
    let direct =
      _Keyed[String, String, _Counter](
        direct_stage, _Write[String](_Text), None, false)
    _Value(h, direct(max_key + "x", 1), "1")
    let direct_it = direct.entries() as _SlotEntries
    (_, _, let direct_err) = direct_it.next()
    h.assert_true(direct_err is _SlotKeyTooLarge)
    (_, _, let direct_sticky) = direct_it.next()
    h.assert_true(direct_sticky is _SlotKeyTooLarge)

class \nodoc\ iso _TestStateCodecCalls is pt.UnitTest
  fun name(): String => "state-codec/callbacks"

  fun apply(h: pt.TestHelper) ? =>
    h.long_test(time.Nanos.from_seconds(5))
    let spy = _StateSpy(h)
    let codec = _SpyStateCodec(spy)
    let comp = _SpyStateComp(spy)
    let max = _Limits.bytes()
    let over_key: String val = "k".repeat_str(max + 1)
    let over_val: _Bytes = recover val Array[U8].init('v', max + 1) end

    let stage = _Via[String, String, _Counter](_Words(), _Word, comp, 1, codec)
    let slots = Array[_StateSlot]
    stage.bind(_Write[String](_Text) where slots = slots)
    let slot = slots(0)?
    let order_it = slot.entries() as _SlotEntries
    h.assert_true(slot.load(over_key, []) is _SlotKeyTooLarge)
    h.assert_true(slot.load("a", over_val) is _SlotValueTooLarge)
    h.assert_true(slot.load("a", _CounterBytes(1)) is None)
    (_, _, let order_err) = order_it.next()
    h.assert_true(order_err is _SlotOrderError)
    h.assert_true(slot.load("a", _CounterBytes(2)) is _SlotDuplicateKey)
    h.assert_true(slot.load("b", _CounterBytes(2)) is _SlotKeyLimit)

    let live_slots = Array[_StateSlot]
    let live = stage.bind(_Write[String](_Text) where slots = live_slots)
    h.assert_eq[String](
      "stage 1 / Spy / key too large", live(over_key.array(), 1) as String)
    h.assert_true(live_slots(0)?.load("a", _CounterBytes(1)) is _SlotOrderError)

    let direct =
      _Keyed[String, String, _Counter](
        stage, _Write[String](_Text), None, false)
    _Value(h, direct(over_key, 1), "1")
    let direct_it = direct.entries() as _SlotEntries
    (_, _, let direct_err) = direct_it.next()
    h.assert_true(direct_err is _SlotKeyTooLarge)

    let fail_stage =
      _Via[String, String, _Counter](
        _Words(), _Word, _Count, 2, _SpyFailEncode(spy))
    let fail_slots = Array[_StateSlot]
    let fail_head =
      fail_stage.bind(_Write[String](_Text) where slots = fail_slots)
    _Value(h, fail_head("a".array(), 1), "1")
    _Value(h, fail_head("b".array(), 2), "1")
    let fail_it = fail_slots(0)?.entries() as _SlotEntries
    (_, _, let fail_err1) = fail_it.next()
    h.assert_true(fail_err1 is _SlotEncodeFailed)
    (_, _, let fail_err2) = fail_it.next()
    h.assert_true(fail_err2 is _SlotEncodeFailed)
    spy.expect(1, 0, 1, 1, false)

    let zero_stage =
      _Via[String, String, _Counter](_Words(), _Word, _Count, 0, codec)
    h.assert_eq[String](
      "stage 1 / Count / max_keys must be positive",
      zero_stage.issue() as String)

    let with_sc =
      _Via[String, String, _Counter](_Words(), _Word, _Count, 4, codec)
    let without_sc =
      _Via[String, String, _Counter](_Words(), _Word, _Count, 4)
    let local = with_sc.bind(_Write[String](_Text))
    _Value(h, local("alpha".array(), 1), "1")
    _Value(h, local("alpha".array(), 2), "2")
    _Value(h, local(over_key.array(), 3), "1")

    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app_with = Pipeline[String]._from("Input", with_sc).to_sink(sink)
    let app_without = Pipeline[String]._from("Input", without_sc).to_sink(sink)
    let job_with = app_with._job("App", "v1") as _Job
    let job_without = app_without._job("App", "v1") as _Job
    h.assert_eq[String](job_without.description, job_with.description)
    let routes = job_with.routes
    var index: USize = 0
    while index < routes.edges.size() do
      let sender = routes.sender(index)?
      let receiver = _Driver(routes.receiver(index)?)
      h.assert_eq[String]("1", _RunFrame(sender, "alpha".array(), receiver)?)
      index = index + 1
    end
    spy.expect(1, 0, 1, 1, true)

primitive \nodoc\ _CaptureSlot
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    slot: _StateSlot)
    : Array[(String, _Bytes)] ?
  =>
    let out = Array[(String, _Bytes)]
    let entries = slot.entries() as _SlotEntries
    var left = slot.size()
    while left > 0 do
      (let k, let chunks, let status) = entries.next()
      h.assert_true(status is None)
      out.push((k, _Join(chunks)))
      left = left - 1
    end
    (_, _, let tail) = entries.next()
    h.assert_true(tail is _SlotEnd)
    out

primitive \nodoc\ _PassWord is StatelessComputation[String, String]
  fun name(): String => "Pass"
  fun apply(input: String): Iterator[String] => [input].values()

primitive \nodoc\ _FirstTag is StateComputation[String, String, _Counter]
  fun name(): String => "First"
  fun initial_state(): _Counter => _Counter

  fun apply(input: String, state: _Counter): String =>
    state.value = state.value + 1
    "1:" + input + "=" + state.value.string()

primitive \nodoc\ _SecondTag is StateComputation[String, String, _Counter]
  fun name(): String => "Second"
  fun initial_state(): _Counter => _Counter

  fun apply(input: String, state: _Counter): String =>
    state.value = state.value + 1
    "2:" + input + "=" + state.value.string()

primitive \nodoc\ _BucketKey
  fun apply(input: String): String =>
    try
      let sep = input.find("=")?
      input.substring(sep + 1)
    else
      input
    end

class \nodoc\ val _FixedKey
  let _key: String

  new val create(key: String) => _key = key
  fun apply(input: String): String => _key

primitive \nodoc\ _CounterBytes
  fun apply(value: USize): _Bytes =>
    _Join(buffered.Writer .> u64_be(value.u64()).done())

primitive \nodoc\ _CounterCodec is StateCodec[_Counter]
  fun schema(): String => "counter/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    writer .> u64_be(state.value.u64()).done()

  fun decode(data: Array[U8] val): _Counter ? =>
    if data.size() != 8 then error end
    let raw = data.read_u64(0)?
    let c' = _Counter
    c'.value = (ifdef littleendian then raw.bswap() else raw end).usize()
    c'

primitive \nodoc\ _SecondCodec is StateCodec[_Counter]
  fun schema(): String => "counter/2"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    _CounterCodec.encode(state, writer)

  fun decode(data: Array[U8] val): _Counter ? =>
    _CounterCodec.decode(data)?

primitive \nodoc\ _EmptySchemaCodec is StateCodec[_Counter]
  fun schema(): String => ""

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    []

  fun decode(data: Array[U8] val): _Counter => _Counter

primitive \nodoc\ _EmptyCodec is StateCodec[_Counter]
  fun schema(): String => "empty/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    []

  fun decode(data: Array[U8] val): _Counter ? =>
    if data.size() != 0 then error end
    let c' = _Counter
    c'.value = 5
    c'

primitive \nodoc\ _RawStateCodec is StateCodec[_Counter]
  fun schema(): String => "raw/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    []

  fun decode(data: Array[U8] val): _Counter =>
    let c' = _Counter
    c'.value = data.size()
    c'

primitive \nodoc\ _FailDecodeCodec is StateCodec[_Counter]
  fun schema(): String => "fail-decode/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    []

  fun decode(data: Array[U8] val): _Counter ? => error

primitive \nodoc\ _FailEncodeCodec is StateCodec[_Counter]
  fun schema(): String => "fail-encode/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val ?
  =>
    error

  fun decode(data: Array[U8] val): _Counter => _Counter

class \nodoc\ val _FixedChunks is StateCodec[_Counter]
  let _chunks: Array[ByteSeq] val

  new val create(chunks: Array[ByteSeq] val) => _chunks = chunks

  fun schema(): String => "fixed/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val ?
  =>
    if writer.size() != 0 then error end
    // Leave a byte in the writer so the next call checks that it was cleared.
    writer.u8(1)
    _chunks

  fun decode(data: Array[U8] val): _Counter => _Counter

class \nodoc\ val _SpyStateComp is StateComputation[String, String, _Counter]
  let _spy: _StateSpy

  new val create(spy: _StateSpy) => _spy = spy

  fun name(): String => "Spy"

  fun initial_state(): _Counter =>
    _spy.init()
    _Counter

  fun apply(input: String, state: _Counter): String =>
    _Count(input, state)

class \nodoc\ val _SpyStateCodec is StateCodec[_Counter]
  let _spy: _StateSpy

  new val create(spy: _StateSpy) => _spy = spy

  fun schema(): String =>
    _spy.schema()
    "spy/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    _spy.encode()
    _CounterCodec.encode(state, writer)

  fun decode(data: Array[U8] val): _Counter ? =>
    _spy.decode()
    _CounterCodec.decode(data)?

class \nodoc\ val _SpyFailEncode is StateCodec[_Counter]
  let _spy: _StateSpy

  new val create(spy: _StateSpy) => _spy = spy

  fun schema(): String =>
    _spy.schema()
    "spy-fail/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val ?
  =>
    _spy.encode()
    error

  fun decode(data: Array[U8] val): _Counter => _Counter

actor \nodoc\ _StateSpy
  let _h: pt.TestHelper
  var _inits: USize = 0
  var _schemas: USize = 0
  var _encodes: USize = 0
  var _decodes: USize = 0

  new create(h: pt.TestHelper) => _h = h

  be init() => _inits = _inits + 1
  be schema() => _schemas = _schemas + 1
  be encode() => _encodes = _encodes + 1
  be decode() => _decodes = _decodes + 1

  be expect(
    inits: USize,
    schemas: USize,
    encodes: USize,
    decodes: USize,
    finish: Bool)
  =>
    _h.assert_eq[USize](inits, _inits)
    _h.assert_eq[USize](schemas, _schemas)
    _h.assert_eq[USize](encodes, _encodes)
    _h.assert_eq[USize](decodes, _decodes)
    if finish then _h.complete(true) end
