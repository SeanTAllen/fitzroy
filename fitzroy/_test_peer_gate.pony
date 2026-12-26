use pt = "pony_test"

class \nodoc\ _TestPeerGate
  embed _exchange: _Exchange = _Exchange
  var _step: (_TestPeerStep | None) = None

  fun ref begin(step: _TestPeerStep) ? =>
    if _step isnt None then error end
    _step = step

  fun readable(): Bool =>
    match _step
    | let step: _TestPeerStep =>
      (step.expected isnt None) and (not _exchange.answered())
    else false
    end

  fun ref sent(): (_TestPeerStep | None) ? =>
    let step = _step as _TestPeerStep
    if (step.expected is None) or _exchange.sent() then _step = None end

  fun ref reply(bytes: _Bytes): (_TestPeerStep | None) ? =>
    let step = _step as _TestPeerStep
    if not _DigestBytes.equal(step.expected as _Bytes, bytes) then error end
    if _exchange.answer()? then _step = None end

class \nodoc\ iso _TestPeerOrdering is pt.UnitTest
  fun name(): String => "ledger/service/peer"

  fun apply(h: pt.TestHelper) ? =>
    for bad in
      [ "serve-vtoe"; "serve-vote-extra"; "peer-vtoe-1"; "peer-stop-1"
        "peer-live"; "peer-live-0"; "peer-live-01"; "peer-live-65536"
        "peer-live-1-extra"; "other-live-1"
        "serve-quota"; "serve-reduced" ].values()
    do
      try
        _TestServeHelper.parse(bad)?
        h.fail("invalid helper command " + bad)
      end
    end
    let expected: _Bytes = [255]
    let step = _TestPeerStep(["request"], [[as U8: 0; 0; 0; 1; 255]])
    for first in [true; false].values() do
      let g = _TestPeerGate
      g.begin(step)?
      h.assert_true(g.readable())
      try
        g.reply([0])?
        h.fail("wrong reply accepted")
      end
      if first then
        h.assert_true(g.sent()? is None)
        h.assert_true(g.readable())
        h.assert_true(g.reply(expected)? is step)
      else
        h.assert_true(g.reply(expected)? is None)
        h.assert_false(g.readable())
        h.assert_true(g.sent()? is step)
      end
      h.assert_false(g.readable())
      try
        g.reply(expected)?
        h.fail("accepted reply before next request")
      end
      let last = _TestPeerStep(["confirm"], None)
      g.begin(last)?
      h.assert_false(g.readable())
      h.assert_true(g.sent()? is last)
    end
