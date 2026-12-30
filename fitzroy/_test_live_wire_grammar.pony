use pt = "pony_test"

class \nodoc\ iso _TestLiveWireGrammar is pt.UnitTest
  fun name(): String => "ledger/wire/live/grammar"

  fun apply(h: pt.TestHelper) ? =>
    let f = _LiveFixture
    let conn = _ReceiverWire(_SegmentFixture.binding()?, 3)?
    let wire = _LiveWire(conn)
    for frame in
      [ f.data(); f.credit(); f.proof(40); f.proof(41); f.proof(42)
        f.proof(43); f.drain(44); f.drain(45); f.drain(46)
        f.rejected(1) ].values()
    do
      let body = frame.trim(4)
      let kind = body(2)?
      if (kind and 1) == 0 then
        h.assert_error({()? => wire.reply(body)? })
      else
        h.assert_error({()? => wire.request(body)? })
      end
      h.assert_error({()? => conn.decision(body)? })
      if kind != 37 then h.assert_error({()? => conn.reply(body)? }) end
      var i: USize = 0
      while i < body.size() do
        _bad(h, wire, body.trim(0, i), "prefix of kind " + kind.string())
        i = i + 1
      end
      _bad(h, wire, _Join([body; [as U8: 0xc0]]))
      _bad(h, wire, _replace(body, 0, [body(0)? + 1]))
      _bad(h, wire, _replace(body, 0, [0xdd; 0; 1; 0; body(0)? - 0x90]))
      _bad(h, wire, _replace(body, 1, [2]))
      _bad(h, wire, _replace(body, 2, [47]))
      _bad(h, wire, _replace(body, 2, [0xcd; 1; kind]))
      _bad(h, wire, _replace(body, 3, [0]))
      _bad(h, wire, _replace(body, 3, [4]))
      let fields: USize =
        match kind
        | 38 => 8
        | 39 => 6
        | 37 | 40 | 41 | 42 | 43 => 5
        else 4
        end
      i = 1
      while i < fields do
        let desc: String = "kind " + kind.string() + " field " + i.string()
        _bad(h, wire, _replace(body, i, [0xd0; body(i)?]), desc)
        if (i >= 4) and not ((kind == 38) and (i == 6)) then
          _bad(h, wire, _replace(body, i, [0]), desc)
        end
        i = i + 1
      end
    end

    for raw in _GreetingFixture.frames().values() do
      if raw(6)? != 37 then _bad(h, wire, _replace(raw.trim(4), 3, [3])) end
    end
    _bad(h, wire, [0x93; 1; 3; 3])
    _bad(h, wire, f.rejected(8).trim(4))
    _bad(h, wire, [0x94; 1; 37; 3; 0xcd; 1; 1])
    let data = f.data().trim(4)
    _bad(h, wire, _replace(_replace(data, 4, [1]), 6, [0]))
    _bad(h, wire, _replace(data, 8, [0xdb]))
    _bad(h, wire, _replace(data, 12, [2]))
    _bad(h, wire, _replace(data, 12, [4]))
    _bad(h, wire, _Join([data.trim(0, 8); [as U8: 0xc0]]))
    for kind in [as U8: 40; 41; 42; 43].values() do
      _bad(h, wire, [0x95; 1; kind; 3; 2; 0xc0])
      _bad(h, wire, _replace(f.proof(kind).trim(4), 5, [0x96]))
    end

  fun _replace(body: _Bytes, i: USize, field: _Bytes): _Bytes =>
    _Join([body.trim(0, i); field; body.trim(i + 1)])

  fun _bad(
    h: pt.TestHelper,
    wire: _LiveWire,
    body: _Bytes,
    context: String = "",
    loc: SourceLoc = __loc)
  =>
    let desc: String =
      if context.size() > 0 then context
      else try "kind " + body(2)?.string() else "short body" end
      end
    let msg: String = desc + " length " + body.size().string()
    h.assert_error({()? => wire.request(body)? }, msg, loc)
    h.assert_error({()? => wire.reply(body)? }, msg, loc)
