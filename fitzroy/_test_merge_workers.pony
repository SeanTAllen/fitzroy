use pt = "pony_test"

class \nodoc\ iso _TestMergeWorkerBinding is pt.UnitTest
  fun name(): String => "merge-workers/binding"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let left = src.collect()
    let app = left.merge[String](left).to[String, _Counter](_Count, 1)
      .to[String](_Parts, 1).to_sink(_MergeFixture.sink())
    let job =
      _PrepareMerge("A", "1", app._binding(), _Registrations) as _MergeJob
    let sender = job.sender()?
    let heads = job.receiver()?
    let turns = _MergeTurns(heads.left, heads.right)
    turns.offer(_RightInput, "b".array())
    _finish(h, turns, _RightInput, "1")?
    let packet = _Join(sender.start("a".array()) as _SinkBuffers).trim(4)
    turns.offer(_LeftInput, packet)
    _finish(h, turns, _LeftInput, "2")?
    h.assert_eq[U64](1, heads.left.original_frame())
    h.assert_eq[U64](1, heads.left.sequence)
    h.assert_eq[U64](2, turns.records())

  fun _finish(
    h: pt.TestHelper,
    turns: _MergeTurns,
    side: _InputSide,
    expected: String)
    ?
  =>
    h.assert_true(turns.next() is None)
    _Value(h, turns.next() as _Result, expected)
    h.assert_true(turns.written())
    h.assert_true((turns.next() as _MergeLane).side is side)

class \nodoc\ iso _TestMergeWorkerConfig is pt.UnitTest
  fun name(): String => "merge-workers/config"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let ordinary = src.key_by(_Word)
    let global = src.collect()
    let local = src.local_key_by(_Word)
    let expanded = src.to[String](_Parts, 2).key_by(_Word)
    let prefix = ordinary.to[String, _Counter](_Count, 1).key_by(_Word)
    let once = src.to[String](_Named("Filter"), 1).key_by(_Word)
    let gap = _job(once, ordinary) as _MergeJob
    let split = src.to[String](_Parts, 2)
    let reset = split.to[String](_Parts, 1).key_by(_Word)
    let bounded = (_job(reset, ordinary) as _MergeJob).sender()?
    h.assert_true(bounded.start("a,b".array()) is None)
    h.assert_true(bounded.resume() is None)
    h.assert_true((bounded.resume() as _SinkBuffers).size() > 0)
    h.assert_true(bounded.written())
    h.assert_true(bounded.resume() is None)
    h.assert_true(bounded.resume() is None)
    h.assert_true((bounded.resume() as String).contains("output limit 1"))
    let kept = split.local_key_by(_Word).to[String, _Counter](_Count, 2)
    h.assert_eq[String](
      "left / merge requires at most one transfer per input frame",
      _job(kept.key_by(_Word), ordinary) as String)
    let input = TCPSourceConfig[String].u32_be(_Word, "127.0.0.1", 8123)
    let fixed = Fitzroy.source[String]("Input", input).key_by(_Word)
    let heads = gap.receiver()?
    let send: _Transfer = _Transfer
    let first = _Join(send(["a"], 3) as _SinkBuffers).trim(4)
    _Value(h, heads.left(first, 1), "1")
    let repeat_frame = _Join(send(["a"], 3) as _SinkBuffers).trim(4)
    h.assert_eq[String](
      "peer / invalid frame / stage 1 result",
      heads.left(repeat_frame, 2) as String)
    _Value(h, heads.right("a".array(), 3), "2")
    let a = _job(ordinary, ordinary) as _MergeJob
    let same = _job(ordinary, ordinary) as _MergeJob
    h.assert_eq[String](a.description, same.description)
    for job in
      [ as _MergeJob: _job(global, global) as _MergeJob
        gap
        _job(ordinary, fixed) as _MergeJob
        _job(ordinary, expanded) as _MergeJob
        _job(ordinary, ordinary, "2") as _MergeJob ].values()
    do
      h.assert_ne[String](a.description, job.description)
      let hello = _Join(_Signals.encode(_Hello, job)?).trim(4)
      h.assert_true(_Signals.decode(hello, a)? is _Mismatch)
    end
    h.assert_eq[String](
      "left / merge requires a global selector",
      _job(local, ordinary) as String)
    h.assert_eq[String](
      "right / merge requires a global selector",
      _job(ordinary, local) as String)
    h.assert_eq[String](
      "left / merge requires at most one transfer per input frame",
      _job(expanded, ordinary) as String)
    h.assert_eq[String](
      "right / stage 1 / Count / " +
        "merge requires worker-local state before the shared stage",
      _job(ordinary, prefix) as String)

  fun _job(
    a: KeyedPipeline[String],
    b: KeyedPipeline[String],
    revision: String = "1")
    : (_MergeJob | String)
  =>
    let app = a.merge[String](b).to[String, _Counter](_Count, 1)
      .to_sink(_MergeFixture.sink())
    _PrepareMerge("A", revision, app._binding(), _Registrations)

class \nodoc\ iso _TestMergeWorkerProtocol is pt.UnitTest
  fun name(): String => "merge-workers/protocol"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source().collect()
    let app = src.merge[String](src).to[String, _Counter](_Count, 1)
      .to_sink(_MergeFixture.sink())
    let job = app._job("A", "1") as _MergeJob
    let start = _Join(_Signals.encode(_Started, job)?)
    let bound = _Join(_Signals.encode(_BothBound, job)?)
    let pulse = _Join(_Signals.encode((_Joining, U64(0), U64(2)), job)?)
    let done = _Join(_Signals.encode((_Drained, U64(0), U64(2)), job)?)
    let data = _Join(_Transfer.apply(["a"], 1) as _SinkBuffers)
    let plain = _CodecApp[String]("x")._job("A", "1") as _Job
    for msg in [bound; pulse].values() do
      try
        _Signals.decode(msg.trim(4), plain)?
        h.fail("ordinary job accepted a merge signal")
      end
    end
    let peer = _ReadPeer(job)
    peer.feed(_Join([pulse; done]))
    h.assert_eq[USize](2, peer.seen)
    h.assert_true(peer.failure is None)
    peer.link.finish()
    for early in [true; false].values() do
      let gate: _MergeStart = _MergeStart
      if early then
        h.assert_false(gate.client())
        h.assert_true(gate.bound())
      else
        h.assert_false(gate.bound())
        h.assert_true(gate.client())
      end
      _request(h, job, early)?
      for suffix in [data; data.trim(0, 1)].values() do
        let together = _ready(h, job, early)?
        together.feed(_Join([start; suffix]))
        h.assert_true(together.failure isnt None)
        h.assert_eq[USize](0, together.started_seen)
        h.assert_false(together.replies.exchange.answered())
        let apart = _ready(h, job, early)?
        apart.feed(start)
        h.assert_true(apart.failure is None)
        apart.feed(suffix)
        h.assert_true(apart.failure isnt None)
      end
    end
    for status in [as USize: 0; 1; 2].values() do
      let p = _ready(h, job, false)?
      p.feed(start)
      h.assert_true(p.replies.connected()? is _BothBound)
      h.assert_false(p.readable())
      h.assert_true(p.replies.accepted() is _StartRight)
      h.assert_true(p.readable())
      let r = p.replies
      h.assert_true(r.received((_End, U64(0), U64(0)))? is _End)
      h.assert_true(r.sent() is None)
      h.assert_true(r.tick(true)? is _Joining)
      h.assert_true(r.tick(false)? is None)
      match status
      | 0 => h.assert_true(r.drained(true)? is _Drained)
      | 1 => h.assert_true(r.drained(false, true)? is _ReplaceJoining)
      else
        h.assert_true(r.drained(false)? is None)
        h.assert_true(r.sent() is _ScheduleDrained)
      end
      r.accepted()
      h.assert_true(r.sent() is _WaitConfirm)
      h.assert_true(r.received((_Confirm, U64(0), U64(0)))? is _ClosePeer)
      p.link.finish()
    end

  fun _ready(h: pt.TestHelper, job: _MergeJob, early: Bool): _V1DrainPeer ? =>
    let p = _V1DrainPeer(job)
    h.assert_true(p.replies.sent() is None)
    h.assert_true(p.replies.received(_Hello)? is _OpenSink)
    h.assert_true(p.replies.connected()? is _Ready)
    p.link.output.accepted(1)
    if not early then p.link.sent_id(1, p) end
    p

  fun _request(h: pt.TestHelper, job: _MergeJob, early: Bool) ? =>
    let q = _Requests(true)
    h.assert_true(q.received(_Hello)? is _Hello)
    h.assert_true(q.sent()? is None)
    h.assert_true(q.received(_Ready)? is _OpenInput)
    q.ready()?
    if early then
      h.assert_true(q.received(_BothBound)? is None)
      h.assert_true(q.sent()? is _Started)
    else
      h.assert_true(q.sent()? is None)
      h.assert_true(q.received(_BothBound)? is _Started)
    end
    if early then
      q.write()?
      h.assert_true(q.sent()? is _Silence)
      h.assert_true(q.received((_Credit, U64(1)))? is _Release)
    end
    let seq = q.sequence
    q.drain(2)?
    if not early then h.assert_true(q.sent()? is _WaitDrain) end
    try
      q.received((_Joining, seq, U64(1)))?
      h.fail("accepted a different remote count")
    end
    let stale = if seq > 0 then seq - 1 else seq + 1 end
    let wrong = _Join(_Signals.encode((_Joining, stale, U64(2)), job)?)
    let invalid = _Signals.decode(wrong.trim(4), job)?
    try
      q.received(invalid)?
      h.fail("accepted a different transfer count")
    end
    let pulse = _Join(_Signals.encode((_Joining, seq, U64(2)), job)?)
    let done = _Join(_Signals.encode((_Drained, seq, U64(2)), job)?)
    let decoded = _Signals.decode(pulse.trim(4), job)?
    h.assert_true(q.received(decoded)? is _WaitDrain)
    if early then h.assert_true(q.sent()? is _WaitDrain) end
    h.assert_true(q.received(_Signals.decode(done.trim(4), job)?)? is _Confirm)
    h.assert_true(q.sent()? is _ClosePeer)

class \nodoc\ iso _TestMergeWorkerOutputs is pt.UnitTest
  fun name(): String => "merge-workers/outputs"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let left = src.collect()
    let right = src.to[String](_Parts, 2).collect()
    let shared = left.merge[String](right)
    let out = TCPSinkConfig[None](_Sample[None]("fixture", None), "::1", 1)
    let missing = shared.to[None, _Counter](_ProduceNone, 1).to_sink(out)
    h.assert_eq[String](
      "shared / stage 1 / Nothing / missing codec",
      missing._job("A", "1") as String)
    let counts = shared.to[String, _Counter](_Count, 1)
    let sink = _MergeFixture.sink()
    let one = counts.to_sink(sink)._job("A", "1") as _MergeJob
    let job = counts.to_sinks(sink, [sink])._job("A", "1") as _MergeJob
    h.assert_ne[String](one.description, job.description)
    let heads = job.receiver()?
    let turns = _MergeTurns(heads.left, heads.right)
    turns.offer(_RightInput, "a,b".array())
    h.assert_true(turns.next() is None)
    let packet = _Join(job.sender()?.start("c".array()) as _SinkBuffers)
    turns.offer(_LeftInput, packet.trim(4))
    _batch(h, turns, "1")?
    _batch(h, turns, "2")?
    h.assert_true((turns.next() as _MergeLane).side is _RightInput)
    _batch(h, turns, "3")?
    h.assert_true((turns.next() as _MergeLane).side is _LeftInput)
    h.assert_eq[U64](2, turns.records())

  fun _batch(h: pt.TestHelper, turns: _MergeTurns, expected: String) ? =>
    let batch = turns.next() as _Batch
    h.assert_eq[USize](2, batch.writes)
    for slot in batch.slots.values() do
      h.assert_eq[String](expected, String.from_array(_Join(slot)))
    end
    h.assert_true(turns.next() is _MergeWait)
    h.assert_true(turns.written())
