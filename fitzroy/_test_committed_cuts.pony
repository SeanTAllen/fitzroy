use buffered = "buffered"
use pt = "pony_test"

primitive \nodoc\ _CutSource
  fun decode(data: _Bytes): String => String.from_array(data).substring(1)

primitive \nodoc\ _CutKey
  fun apply(word: String): String =>
    if word == "z" then "single" else "other" end

primitive \nodoc\ _CutOutput is Codec[String]
  fun schema(): String => "cut-output"

  fun encode(value: String, writer: buffered.Writer): Array[ByteSeq] val =>
    match value
    | "x=1" => []
    | "y=2" => [""; ""]
    else ["\x00"; ""; value.array()]
    end

  fun decode(data: _Bytes): String ? => error

primitive \nodoc\ _CutExample
  fun apply(limit: USize = 8): CommittedApplication =>
    let src = ReplaySourceConfig[String](_CutSource, "127.0.0.1", 0, "s")
    let pipe = Fitzroy.replay_source[String]("Input", src)
      .to[String](_SplitWords, 4)
      .to[String](_Letters, limit)
      .key_by(_CutKey)
      .to[String, _Counter](_WordTag, 8, _CounterCodec)
    Fitzroy.to_committed_sink[String](pipe, _CutOutput, _TestDeclaration.id())

  fun inputs(): Array[String] val => ["/"; "/xy z"; "/"; "/x"; "/"]

  fun counts(): Array[U64] val => [5; 5; 3; 4; 4; 4; 4]

  fun expected(): Array[(U64, String)] val =>
    [(42, ""); (42, ""); (42, "\x00z=1"); (44, "\x00x=3")]

  fun unpack(chunks: Array[ByteSeq] val): _Bytes ? =>
    let frames = _Frames(_Wire.limit_v2())
    for chunk in chunks.values() do frames.append(chunk) end
    let data = frames.next() as _Bytes
    if not frames.empty() then error end
    data

// A failed listener cannot acknowledge the transfer that caused the error.
class \nodoc\ _CutRun
  let source: _Driver
  let listener: (_Driver | None)
  embed records: Array[(U64, String)] = Array[(U64, String)]
  embed transfers: Array[_Bytes] = Array[_Bytes]
  embed left: Array[_StateSlot] = Array[_StateSlot]
  embed right: Array[_StateSlot] = Array[_StateSlot]

  new local(app: CommittedApplication, base: U64 = 40) ? =>
    let spec = app._spec("Job", "1") as _CommittedSpec
    source = spec._bind_at(base)
    listener = None
    source._seal_restore()

  new bound(source': _Driver, listener': _Driver) =>
    source = source'
    listener = listener'

  new pair(
    routes: _CommittedRoutes,
    index: USize,
    base: U64 = 40,
    epoch: U64 = 9)
    ?
  =>
    let cut = routes.cut(index)?
    source = cut.connector(epoch, base, left)?
    listener = cut.listener(epoch, base, right)?

  fun ref run(input: String): (String | None) ? =>
    _drive(source, input.array(), listener)?

  fun ref _drive(driver: _Driver, data: _Bytes, peer: (_Driver | None))
    : (String | None) ?
  =>
    let completed = driver.completed()
    let original = driver.original_frame()
    var action = driver.start(data)
    var turns: USize = 0
    while turns < 100 do
      turns = turns + 1
      match \exhaustive\ action
      | let _: _Batch => error
      | let chunks: Array[ByteSeq] val =>
        if not driver.blocked() then error end
        _check_progress(driver, completed, original)?
        match \exhaustive\ peer
        | let target: _Driver =>
          let body = _CutExample.unpack(chunks)?
          transfers.push(body)
          match _drive(target, body, None)?
          | let failure: String => return failure
          end
        | None =>
          let bytes = String.from_array(_Join(chunks))
          records.push((driver.output_frame(), bytes))
        end
        if not driver.written() then error end
      | let reason: String =>
        if not driver.stopped() then error end
        _check_progress(driver, completed, original)?
        return reason
      | None => None
      end
      if driver.idle() then
        if driver.completed() != (completed + 1) then error end
        return None
      end
      if not driver.pending() then error end
      _check_progress(driver, completed, original)?
      action = driver.resume()
    end
    error

  fun _check_progress(driver: _Driver box, count: U64, frame: U64) ? =>
    if (driver.completed() != count) or (driver.original_frame() != frame) then
      error
    end

  fun check(
    h: pt.TestHelper,
    expected: Array[(U64, String)] box,
    label: String)
    ?
  =>
    h.assert_eq[USize](expected.size(), records.size(), label)
    for (i, (frame, payload)) in expected.pairs() do
      (let f, let p) = records(i)?
      h.assert_eq[U64](frame, f, label)
      h.assert_eq[String](payload, p, label)
    end

class \nodoc\ iso _TestCommittedCuts is pt.UnitTest
  fun name(): String => "committed/cuts/every-edge"

  fun apply(h: pt.TestHelper) ? =>
    let app = _CutExample()
    let routes = app._routes(_Registrations) as _CommittedRoutes
    h.assert_eq[USize](1, routes.preferred())
    let transfers = _CutExample.counts()
    h.assert_eq[USize](transfers.size(), routes.edges.size())
    let inputs = _CutExample.inputs()
    let expected = _CutExample.expected()
    let local = _CutRun.local(app)?
    for text in inputs.values() do local.run(text)? as None end
    local.check(h, expected, "local")?
    for index in routes.edges.keys() do
      let run = _CutRun.pair(routes, index)?
      let dest = run.listener as _Driver
      let edge = routes.edges(index)?.label()
      h.assert_eq[USize](1, run.left.size() + run.right.size(), edge)
      let slots = if index < 5 then run.right else run.left end
      h.assert_eq[USize](3, slots(0)?.position(), edge)
      for (i, text) in inputs.pairs() do
        run.run(text)? as None
        if i == 2 then
          let last: U64 = if index < 2 then 43 else 42 end
          h.assert_eq[U64](last, dest.original_frame(), edge)
        end
      end
      run.check(h, expected, edge)?
      h.assert_eq[U64](45, run.source.completed(), edge)
      h.assert_eq[U64](transfers(index)?, dest.completed(), edge)
      h.assert_eq[U64](
        if index < 2 then 45 else 44 end, dest.original_frame(), edge)
      let first = _Record(run.transfers(0)?, 1, 40, index == 4, 40, 9)?
      match index
      | 0 => h.assert_eq[String]("/", String.from_array(first.body))
      | 1 => h.assert_eq[USize](0, first.body.size())
      | 4 =>
        h.assert_eq[String]("other", first.key as String)
        h.assert_eq[String]("x", String.from_array(first.body))
      end
      run.source.close() as None
      dest.close() as None
    end

    let cases: Array[String] val = ["/"; "/xy z"; "/\xff"; "/x x"]
    for (x, a) in cases.pairs() do
      for (y, b) in cases.pairs() do
        let indices: String = " inputs " + x.string() + ", " + y.string()
        let reference = _CutRun.local(app)?
        reference.run(a)? as None
        reference.run(b)? as None
        for i in routes.edges.keys() do
          let pair = _CutRun.pair(routes, i)?
          pair.run(a)? as None
          pair.run(b)? as None
          let detail: String = routes.edges(i)?.label() + indices
          pair.check(h, reference.records, detail)?
        end
      end
    end
