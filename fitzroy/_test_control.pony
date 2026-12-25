use m = "msgpack"
use pt = "pony_test"

class \nodoc\ iso _TestControl is pt.UnitTest
  fun name(): String => "protocol/control"

  fun apply(h: pt.TestHelper) ? =>
    let job = _CodecApp[String]("a")._job("A", "1") as _Job
    let hello = _Signals.encode(_Hello, job)?
    let prefix: _Bytes = [0; 0; 0; 99; 0x93; 1; 2; 0xc4; 94]
    h.assert_array_eq[U8](_Join([prefix; job.description]), _Join(hello))
    let cases: Array[(_Control, _Bytes)] val =
      [ (_Ready, [0; 0; 0; 3; 0x92; 1; 3])
        (_Started, [0; 0; 0; 3; 0x92; 1; 4])
        ((_Busy, U64(1)), [0; 0; 0; 4; 0x93; 1; 5; 1])
        ((_Credit, U64(2)), [0; 0; 0; 4; 0x93; 1; 6; 2])
        ((_End, U64(0), U64(0)), [0; 0; 0; 5; 0x94; 1; 7; 0; 0])
        ((_Drained, U64(3), U64(6)), [0; 0; 0; 5; 0x94; 1; 8; 3; 6])
        ((_Confirm, U64(4), U64(2)), [0; 0; 0; 5; 0x94; 1; 9; 4; 2]) ]
    let frames = _Frames(_Wire.limit())
    for (signal, bytes) in cases.values() do
      h.assert_array_eq[U8](bytes, _Join(_Signals.encode(signal, job)?))
      frames.append(bytes)
    end
    h.assert_true(_Signals.decode(frames.next() as _Bytes, job)? is _Ready)
    h.assert_true(_Signals.decode(frames.next() as _Bytes, job)? is _Started)
    _pulse(h, frames, job, _Busy, 1)?
    _pulse(h, frames, job, _Credit, 2)?
    _end(h, frames, job, _End, 0, 0)?
    _end(h, frames, job, _Drained, 3, 6)?
    _end(h, frames, job, _Confirm, 4, 2)?
    h.assert_true(frames.empty())
    let max = U64.max_value()
    for pulse in [as (_Busy | _Credit): _Busy; _Credit].values() do
      let encoded = _Signals.encode((pulse, max), job)?
      for chunk in encoded.values() do frames.append(chunk) end
      _pulse(h, frames, job, pulse, max)?
    end
    let last = _Signals.encode((_End, max, max), job)?
    for chunk in last.values() do frames.append(chunk) end
    _end(h, frames, job, _End, max, max)?

    let send: _Transfer = _Transfer
    let record = send(["a"], 3) as Array[ByteSeq] val
    for chunk in record.values() do frames.append(chunk) end
    let data = frames.next() as _Bytes
    h.assert_true(_Signals.decode(data, job)? is _Data)
    let reader = m.ZeroCopyReader
    h.assert_true(_Signals.decode(data, job, reader)? is _Data)
    h.assert_eq[USize](0, reader.size())
    try
      _Signals.decode([], job, reader)?
      h.fail("empty v1 frame accepted")
    end
    try
      _Signals.decode([0x93; 1; 5; 0], job, reader)?
      h.fail("invalid v1 frame accepted")
    end
    h.assert_eq[USize](0, reader.size())
    h.assert_true(
      _Signals.decode([0x92; 1; 3], job, reader)? is _Ready)
    h.assert_eq[USize](0, reader.size())
    let payload = _Record(data, 1, 0, false)?.body
    h.assert_eq[String]("a", String.from_array(payload))
    for (_, bytes) in cases.values() do
      _invalid(h, job, bytes.trim(4))?
    end
    _invalid(h, job, _Join(hello).trim(4))?

  fun _pulse(
    h: pt.TestHelper,
    frames: _Frames,
    job: _Job,
    expected: (_Busy | _Credit),
    seq: U64)
    ?
  =>
    (let kind, let actual) =
      _Signals.decode(frames.next() as _Bytes, job)? as ((_Busy | _Credit), U64)
    h.assert_true(kind is expected)
    h.assert_eq[U64](seq, actual)

  fun _end(
    h: pt.TestHelper,
    frames: _Frames,
    job: _Job,
    expected: (_End | _Drained | _Confirm),
    seq: U64,
    count: U64)
    ?
  =>
    (let kind, let actual, let frames') =
      _Signals.decode(frames.next() as _Bytes, job)?
        as ((_End | _Drained | _Confirm), U64, U64)
    h.assert_true(kind is expected)
    h.assert_eq[U64](seq, actual)
    h.assert_eq[U64](count, frames')

  fun _invalid(h: pt.TestHelper, job: _Job, valid: _Bytes) ? =>
    let kind = valid(2)?
    for i in valid.keys() do _Reject(h, job, valid.trim(0, i), kind) end
    let extra: _Bytes = [0]
    _Reject(h, job, _Join([valid; extra]), kind)
    let wrong = valid.clone()
    wrong(0)? = wrong(0)? + 1
    _Reject(h, job, consume wrong, kind)

primitive \nodoc\ _Reject
  fun apply(
    h: pt.TestHelper,
    job: _Job,
    bytes: _Bytes,
    kind: U8 = 0,
    loc: SourceLoc = __loc)
  =>
    try
      _Signals.decode(bytes, job)?
      h.fail(
        "accepted invalid control at line " + loc.line().string() +
        ", kind " + kind.string() + ", bytes " + bytes.size().string())
    end

class \nodoc\ iso _TestBadControl is pt.UnitTest
  fun name(): String => "protocol/invalid"

  fun apply(h: pt.TestHelper) ? =>
    let job = _CodecApp[String]("a")._job("A", "1") as _Job
    _Reject(h, job, [0x92; 0; 3])
    _Reject(h, job, [0x92; 1; 10])
    _Reject(h, job, [0x92; 1; 1])
    _Reject(h, job, [0x92; 1; 0xd0; 3])
    _Reject(h, job, [0x93; 1; 2; 0xc0])
    _Reject(h, job, [0x93; 1; 2; 0xc4; 0])
    _Reject(h, job, [0x93; 1; 5; 0])
    _Reject(h, job, [0x93; 1; 6; 0])
    _Reject(h, job, [0x93; 1; 6; 0xd0; 1])
    _Reject(h, job, [0x94; 1; 7; 1; 0xc0])
    _Reject(h, job, [0x94; 1; 8; 0xd0; 1; 2])
    let large: String val = "x".repeat_str(1_048_577)
    let head: _Bytes = [0x93; 1; 2; 0xc6; 0; 16; 0; 1]
    _Reject(h, job, _Join([head; large]))
    let data: _Bytes = [0x96; 1; 1]
    let body: String val = "a".repeat_str(_Wire.limit() - 2)
    _Reject(h, job, _Join([data; body]))
    for pulse in [as (_Busy | _Credit): _Busy; _Credit].values() do
      try
        _Signals.encode((pulse, U64(0)), job)?
        h.fail("sent a zero sequence")
      end
    end
