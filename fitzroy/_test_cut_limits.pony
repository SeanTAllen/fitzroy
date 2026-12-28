use buffered = "buffered"
use pt = "pony_test"

primitive \nodoc\ _CutLimits is Codec[String]
  fun schema(): String => "cut-limits"

  fun encode(input: String, writer: buffered.Writer): Array[ByteSeq] val ? =>
    match input
    | "64" => recover val Array[ByteSeq].init("", 64) end
    | "65" => recover val Array[ByteSeq].init("", 65) end
    | "exact" => [_LedgerFixture.bytes(17, 1_048_576)]
    | "split" => [_LedgerFixture.bytes(17, 1_048_575); "\x11"]
    | "over" => [_LedgerFixture.bytes(17, 1_048_576); "x"]
    | "fail" => error
    else [input]
    end

  fun decode(data: _Bytes): String ? => error

class \nodoc\ iso _TestCutLimits is pt.UnitTest
  fun name(): String => "committed/cuts/limits"

  fun apply(h: pt.TestHelper) ? =>
    let src = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "s")
    let pipe = Fitzroy.replay_source[String]("Input", src)
      .to[String](_SplitWords, 4)
    let app =
      Fitzroy.to_committed_sink[String](pipe, _CutLimits, _TestDeclaration.id())
    let routes = app._routes(_Registrations) as _CommittedRoutes
    let full = String.from_array(_LedgerFixture.bytes(17, 1_048_576))
    let failures: Array[(String, String)] val =
      [ ("65", "output / too many buffers")
        ("over", "output / record too large")
        ("fail", "output / encode failed") ]
    let local = routes.edges.size()
    var i: USize = 0
    while i <= local do
      let success = _new_run(app, routes, i)?
      success.run("64 exact split")? as None
      success.check(h, [(41, ""); (41, full); (41, full)], i.string())?
      for (word, err) in failures.values() do
        let pair = _new_run(app, routes, i)?
        let input: String = "before " + word + " after"
        h.assert_eq[String](err, pair.run(input)? as String, i.string())
        pair.check(h, [(41, "before")], i.string())?
        h.assert_eq[U64](40, pair.source.completed())
        if i >= (local - 1) then
          h.assert_true(pair.source.stopped())
        else
          let dest = pair.listener as _Driver
          h.assert_true(dest.stopped())
          h.assert_true(pair.source.blocked())
          h.assert_false(pair.source.stopped())
          h.assert_eq[U64](if i == 2 then 1 else 0 end, dest.completed())
        end
      end
      i = i + 1
    end

    let limited = _CutExample(3)._routes(_Registrations) as _CommittedRoutes
    let split = _CutRun.pair(limited, 2)?
    h.assert_eq[String](
      "stage 2 / Letters / output limit 3", split.run("/xy zw")? as String)
    split.check(h, [(41, ""); (41, ""); (41, "\x00z=1")], "siblings")?
    h.assert_eq[U64](1, (split.listener as _Driver).completed())

  fun _new_run(app: CommittedApplication, routes: _CommittedRoutes, i: USize)
    : _CutRun ?
  =>
    if i == routes.edges.size() then _CutRun.local(app)?
    else _CutRun.pair(routes, i)?
    end
