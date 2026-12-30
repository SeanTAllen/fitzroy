use m = "msgpack"
use pt = "pony_test"

class \nodoc\ _TestOrigin
  let h: pt.TestHelper
  let roots: _TestPairRoots
  let epoch: U64
  let d: _TestDestination
  let s: _TestConnectorHost
  let owner: _PairConnectorOwner
  var sequence: U64 = 0

  new create(
    h': pt.TestHelper,
    index: USize = 0,
    prior: (_TestPairRoots | None) = None,
    fault: String = "",
    app: CommittedApplication = _CutExample())
    ?
  =>
    h = h'
    epoch = if prior is None then 8 else 9 end
    roots =
      match prior
      | let old: _TestPairRoots => _TestPairRoots.reopen(h, old, None, None)
      else _TestPairRoots(h, index, epoch, fault, app)?
      end
    d = _TestDestination(h where old = roots, epoch = epoch)?
    s = _TestConnectorHost(h)
    let verified = roots.c.run(roots.io)? as _VerifiedPairStore
    owner = _PairConnectorOwner(s, _WatchStub, verified, 1, 1)
    s.owner = owner

  fun ref dispose() =>
    owner.fail("done")
    owner.settled(h, "done")
    d.dispose()

  fun ref send() ? =>
    let raw = _Join(s.sent.shift()?)
    d.owner.receive(recover iso raw.clone() end)

  fun ref receive() ? =>
    let raw = _Join(d.s.sent.shift()?)
    owner.receive(recover iso raw.clone() end)

  fun ref inject(msg: _ToConnector) ? =>
    let raw = _Join(_PairListenerCodec.encode(msg)?)
    owner.receive(recover iso raw.clone() end)

  fun ref request(): _ListenerMessage ? =>
    let body = _CutExample.unpack(s.sent.shift()?)?
    _PairListenerCodec.decode(body, m.ZeroCopyReader)?

  fun ref tick() ? =>
    s.tick()?
    let busy = request()? as _CoordBusy
    h.assert_eq[U64](epoch, busy.epoch)
    h.assert_eq[U64](sequence, busy.sequence)
    d.feed(busy)?

  fun ref propose() ? =>
    owner.start()
    d.owner.start()
    inject(_CoordBusy(0, 0))?
    receive()?
    send()?
    h.assert_eq[USize](0, s.opens)

  fun ref authorize(delay: Bool = false, keyed: Bool = false) ? =>
    inject(_CoordBusy(epoch, 0))?
    receive()?
    h.assert_eq[USize](0, s.sent.size())
    if keyed then
      s.step()?
      h.assert_true(s.task isnt None)
      h.assert_eq[USize](0, s.sent.size())
    end
    tick()?
    if delay then s.mode = "delay" end
    s.run()?
    send()?
    h.assert_eq[USize](0, s.opens)
    d.s.run()?
    d.progress(d.ready()?)
    h.assert_eq[USize](0, s.opens)

  fun ref connect(position: U64 = 0, keyed: Bool = false) ? =>
    propose()?
    authorize(true, keyed)?
    receive()?
    h.assert_eq[USize](0, s.opens)
    s.mode = "inline"
    owner.sent_id(s.id)
    h.assert_eq[USize](1, s.opens)
    h.assert_eq[U64](position, s.current()?.position)
    tick()?

  fun ref input(text: String, delay: Bool = false) ? =>
    let before = s.current()?
    let count = s.completions
    if delay then s.mode = "delay" end
    owner.record(h, before, text.array())
    transfer(before, count, delay)?

  fun ref transfer(before: _InputTurn, count: USize, delay: Bool) ? =>
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      s.run()?
      if s.sent.size() == 0 then break end
      h.assert_true(s.turn is before)
      _duplicate(before)
      send()?
      if delay then
        d.s.tick(epoch, sequence)?
        inject(_CoordBusy(epoch, sequence))?
        d.s.mode = "delay"
      end
      d.records_for_transfer()?
      receive()?
      if delay then
        h.assert_true(s.turn is before)
        s.mode = "inline"
        owner.sent_id(s.id)
      end
      sequence = sequence + 1
      tick()?
      if delay then
        d.s.mode = "inline"
        d.owner.sent_id(d.s.id)
        s.mode = "delay"
      end
    end
    s.mode = "inline"
    h.assert_eq[USize](count + 1, s.completions)
    h.assert_eq[U64](before.position + 1, s.current()?.position)

  fun ref first() ? =>
    for text in _CutExample.inputs().values() do input(text, true)? end

  fun ref _duplicate(before: _InputTurn) =>
    owner.record(h, before, "/x".array())
    owner.checkpoint(h, before)
    h.assert_eq[USize](1, s.sent.size())
    h.assert_eq[USize](0, s.cancelled)

  fun ref prepare() ? =>
    let before = s.current()?
    owner.checkpoint(h, before)
    vote(before)?

  fun ref vote(before: _InputTurn) ? =>
    _duplicate(before)
    send()?
    d.vote()?
    d.s.run()?
    receive()?
    h.assert_true(s.task isnt None)
    h.assert_true(s.turn is before)
    h.assert_eq[USize](0, s.sent.size())

  fun ref publish(delay: Bool = false) ? =>
    let before = s.current()?
    let n = roots.io.done.size()
    tick()?
    if delay then s.mode = "delay" end
    s.step()?
    if s.task isnt None then
      h.assert_eq[USize](n + 1, roots.io.done.size())
      h.assert_eq[String]("step", roots.io.done(n)?)
      h.assert_eq[USize](0, s.sent.size())
    else
      h.assert_eq[String]("flush", roots.io.done(n)?)
      h.assert_eq[USize](1, s.sent.size())
    end
    s.run()?
    send()?
    d.promote()?
    h.assert_true(s.turn is before)

  fun ref checkpoint(delay: Bool = false) ? =>
    let before = s.current()?
    let count = s.commits
    prepare()?
    publish(delay)?
    receive()?
    if delay then
      h.assert_true(s.turn is before)
      s.mode = "inline"
      owner.sent_id(s.id)
    end
    h.assert_true(s.turn isnt before)
    h.assert_eq[USize](count + 1, s.commits)
    h.assert_eq[U64](before.position, s.current()?.position)
    tick()?

  fun ref finish() ? =>
    owner.settled(h, s.current()?)
    end_input()?

  fun ref end_input() ? =>
    send()?
    d.sequence = sequence
    d.complete_output()?
    d.owner.settled(h, _OutputFinished)

  fun ref drain() ? =>
    finish()?
    confirm()?

  fun ref confirm() ? =>
    s.mode = "delay"
    s.close_now = false
    receive()?
    send()?
    h.assert_eq[U64](s.current()?.position, d.result()? as U64)
    h.assert_eq[USize](0, s.closes)
    held()
    owner.sent_id(s.id)
    h.assert_eq[USize](1, s.closes)
    held()
    owner.closed()
    h.assert_eq[U64](s.current()?.position, result()? as U64)
    h.assert_eq[USize](0, s.cancelled)

  fun ref held() =>
    h.assert_eq[USize](0, s.results.size())
    h.assert_true(roots.c.open() is _StoreLocked)

  fun ref result(): _PairResult ? =>
    h.assert_eq[USize](1, s.results.size())
    (roots.c.run()? as _VerifiedPairStore).dispose()
    s.results(0)?
