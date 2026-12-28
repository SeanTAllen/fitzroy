use pt = "pony_test"

primitive \nodoc\ _PairCounters
  fun counts(): Array[USize] val => [0; 0; 0; 1; 1; 2; 2]

  fun apply(second_limit: USize = 8): CommittedApplication =>
    let src = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "s")
    let pipe = Fitzroy.replay_source[String]("Input", src)
      .key_by(_Word)
      .to[String, _Counter](_WordTag, 4, _CounterCodec)
      .key_by(_CutKey)
      .to[String, _Counter](_WordTag, second_limit, _CounterCodec)
    Fitzroy.to_committed_sink[String](
      pipe, _TestOutputText, _TestDeclaration.id())

class \nodoc\ iso _TestCutBinding is pt.UnitTest
  fun name(): String => "committed/cuts/binding"

  fun apply(h: pt.TestHelper) ? =>
    let routes = _CutExample()._routes(_Registrations) as _CommittedRoutes
    try
      routes.cut(routes.edges.size())?
      h.fail("accepted a missing edge")
    end
    let cut = routes.cut(6)?
    try
      cut.connector(0, 40, [])?
      h.fail("accepted a zero connector epoch")
    end
    try
      cut.listener(0, 40, [])?
      h.fail("accepted a zero listener epoch")
    end

    let invalid = "peer / invalid transfer / encoded output"
    for bad in [_wire(40)?; _wire(42, 8)?; _wire(42, 9, true)?].values() do
      let dest = cut.listener(9, 40, [])?
      h.assert_eq[String](invalid, dest.start(bad) as String)
      h.assert_true(dest.stopped())
      h.assert_eq[U64](40, dest.original_frame())
    end
    for next in [_wire(45)?; _wire(42, 9, true)?].values() do
      let dest = cut.listener(9, 40, [])?
      _accept(h, dest, _wire(44)?, 44)?
      h.assert_eq[String](invalid, dest.start(next) as String)
      h.assert_eq[U64](44, dest.original_frame())
    end

    let gap = "peer / invalid frame / encoded output"
    for pos in [as U64: 45; 46].values() do
      let dest = cut.listener(9, 40, [])?
      _accept(h, dest, _wire(44)?, 44)?
      dest.advance_floor(45)
      let next = _wire(pos, 9, true)?
      if pos == 45 then
        h.assert_eq[String](gap, dest.start(next) as String)
      else
        _accept(h, dest, next, 46)?
      end
    end

    let strict = _TestDeclaration()._routes(_Registrations) as _CommittedRoutes
    h.assert_eq[USize](2, strict.preferred())
    let encoded = strict.cut(strict.edges.size() - 1)?
    let first = encoded.listener(9, 0, [])?
    _accept(h, first, _wire(1)?, 1)?
    let second = encoded.listener(9, 40, [])?
    h.assert_eq[String](gap, second.start(_wire(42)?) as String)

    _ownership(h)?

    let raw = Pipeline[String]._from("Input", _Words())
      .to_sink(TCPSinkConfig[String](_Text, "::1", 1))
      ._prepare() as _Routes
    let driver = _Driver.inbound(raw.receiver(raw.edges.size() - 1)?)
    let send = _Transfer
    let empty = _CutExample.unpack(send([], 1) as Array[ByteSeq] val)?
    driver.start(empty) as None
    h.assert_true(driver.idle())
    h.assert_eq[U64](1, driver.completed())
    let full = _CutExample.unpack(send(["x"], 2) as Array[ByteSeq] val)?
    _accept(h, driver, full, 2)?

  fun _ownership(h: pt.TestHelper) ? =>
    let app = _PairCounters()
    let routes = app._routes(_Registrations) as _CommittedRoutes
    let counts = _PairCounters.counts()
    h.assert_eq[USize](counts.size(), routes.edges.size())
    for i in routes.edges.keys() do
      let pair = _CutRun.pair(routes, i where base = 0)?
      let split = counts(i)?
      h.assert_eq[USize](split, pair.left.size())
      h.assert_eq[USize](2 - split, pair.right.size())
      for (index, slot) in pair.left.pairs() do
        h.assert_eq[USize](index + 1, slot.position())
      end
      for (index, slot) in pair.right.pairs() do
        h.assert_eq[USize](split + index + 1, slot.position())
      end
      pair.run("a")? as None
      pair.run("a")? as None
      pair.check(h, [(1, "a=1=1"); (2, "a=2=2")], routes.edges(i)?.label())?
    end

  fun _wire(frame: U64, epoch: U64 = 9, second: Bool = false): _Bytes ? =>
    let send = _Transfer.for_epoch(epoch)?
    if second then send(["x"], 44) as Array[ByteSeq] val end
    _CutExample.unpack(send(["x"], frame) as Array[ByteSeq] val)?

  fun _accept(h: pt.TestHelper, driver: _Driver, data: _Bytes, frame: U64) ? =>
    let chunks = driver.start(data) as Array[ByteSeq] val
    h.assert_eq[String]("x", String.from_array(_Join(chunks)))
    h.assert_eq[U64](frame, driver.output_frame())
    h.assert_true(driver.written())
    h.assert_true(driver.idle())
    h.assert_eq[U64](frame, driver.original_frame())
