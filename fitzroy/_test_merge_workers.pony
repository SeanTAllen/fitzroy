use m = "msgpack"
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
    h.assert_array_eq[USize]([0], turns.key_counts())
    _finish(h, turns, _RightInput, "1")?
    let packet = _Join(sender.start("a".array()) as _SinkBuffers).trim(4)
    turns.offer(_LeftInput, packet)
    _finish(h, turns, _LeftInput, "2")?
    h.assert_array_eq[USize]([], sender.key_counts())
    h.assert_array_eq[USize]([1], turns.key_counts())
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
    let restricted = _job(reset, ordinary) as _MergeJob
    h.assert_eq[USize](1, restricted.left_limit)
    h.assert_eq[String]("merge/1", _protocol(restricted)?)
    try
      _Signals.encode((_FrameEnd, U64(1), U64(1)), restricted)?
      h.fail("sent a marker after a single-value stage")
    end
    let bounded = restricted.sender()?
    h.assert_true(bounded.start("a,b".array()) is None)
    h.assert_true(bounded.resume() is None)
    h.assert_true((bounded.resume() as _SinkBuffers).size() > 0)
    h.assert_true(bounded.written())
    h.assert_true(bounded.resume() is None)
    h.assert_true(bounded.resume() is None)
    h.assert_true((bounded.resume() as String).contains("output limit 1"))
    let kept = split.local_key_by(_Word).to[String, _Counter](_Count, 7)
    let local_job = _job(kept.key_by(_Word), ordinary) as _MergeJob
    h.assert_eq[USize](2, local_job.left_limit)
    h.assert_eq[String]("merge/2", _protocol(local_job)?)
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
    let multi = _job(expanded, ordinary) as _MergeJob
    h.assert_eq[USize](2, multi.left_limit)
    h.assert_eq[USize](1, gap.left_limit)
    h.assert_ne[String](a.description, multi.description)
    h.assert_eq[String](
      "right / stage 1 / Count / " +
        "merge requires worker-local state before the shared stage",
      _job(ordinary, prefix) as String)

  fun _protocol(job: _MergeJob): String ? =>
    let input = m.ZeroCopyReader
    input.append(job.description.array())
    m.MessagePackZeroCopyDecoder.array(input)?
    m.MessagePackZeroCopyDecoder.uint(input)?
    String.from_array(m.MessagePackZeroCopyDecoder.byte_array(input)?)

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

class \nodoc\ iso _TestMergeWorkerExpansion is pt.UnitTest
  fun name(): String => "merge-workers/expansion"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let left = src.to[String](_Parts, 2).collect()
    let merged =
      left.merge[String](src.collect()).to[String, _Counter](_Count, 1)
    let job = merged.to_sink(_MergeFixture.sink())._job("A", "1") as _MergeJob
    let heads = job.receiver()?
    let turns = _MergeTurns(heads.left, heads.right)
    let send: _Transfer = _Transfer
    turns.offer(_LeftInput, _packet(send, 3)?)
    turns.offer(_RightInput, "a".array())
    _value(h, turns, _LeftInput, "1")?
    turns.reserve()
    h.assert_true(turns.next() is _MergeWait)
    turns.offer(_LeftInput, _packet(send, 3)?)
    _value(h, turns, _LeftInput, "2")?
    turns.reserve()
    h.assert_true(turns.next() is _MergeWait)
    h.assert_false(heads.left.finish(1, 3))
    h.assert_false(heads.left.finish(2, 4))
    h.assert_true(heads.left.finish(2, 3))
    h.assert_false(heads.left.finish(2, 3))
    turns.release()
    turns.offer(_LeftInput, _packet(send, 5)?)
    _value(h, turns, _RightInput, "3")?
    _value(h, turns, _LeftInput, "4")?
    for mode in ["changed"; "closed"; "excess"].values() do
      let pair = job.receiver()?
      let wire: _Transfer = _Transfer
      _Value(h, pair.left(_packet(wire, 3)?, 1), "1")
      if mode == "closed" then h.assert_true(pair.left.finish(1, 3)) end
      if mode == "excess" then
        _Value(h, pair.left(_packet(wire, 3)?, 2), "2")
      end
      let bad = _packet(wire, if mode == "changed" then 4 else 3 end)?
      h.assert_true((pair.left(bad, 3) as String).contains("invalid"))
      let expected = if mode == "excess" then "3" else "2" end
      _Value(h, pair.right("a".array(), 4), expected)
    end

    let app = merged.to[String](_Parts, 1).to_sink(_MergeFixture.sink())
    let pair = (app._job("A", "1") as _MergeJob).receiver()?
    let limited = _MergeTurns(pair.left, pair.right)
    let stream: _Transfer = _Transfer
    limited.offer(_LeftInput, _packet(stream, 1)?)
    h.assert_true(limited.next() is None)
    _value(h, limited, _LeftInput, "1")?
    limited.reserve()
    limited.offer(_LeftInput, _packet(stream, 1)?)
    h.assert_true(limited.next() is None)
    h.assert_eq[String](
      "left / shared / stage 2 / Parts / output limit 1",
      limited.next() as String)

  fun _packet(send: _Transfer, frame: U64): _Bytes ? =>
    _Join(send(["a"], frame) as _SinkBuffers).trim(4)

  fun _value(
    h: pt.TestHelper,
    turns: _MergeTurns,
    side: _InputSide,
    expected: String)
    ?
  =>
    _Value(h, turns.next() as _Result, expected)
    h.assert_true(turns.written())
    h.assert_true((turns.next() as _MergeLane).side is side)

class \nodoc\ iso _TestMergeWorkerBoundary is pt.UnitTest
  fun name(): String => "merge-workers/boundary"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let right = src.collect()
    let left = src.to[String](_Parts, 2).collect()
    let job = _job(left, right)?
    let single = _job(right, right)?
    let seq = U64(1)
    let frame = U64(3)
    let marker = _Join(_Signals.encode((_FrameEnd, seq, frame), job)?)
    let ack = _Join(_Signals.encode((_FrameClosed, seq, frame), job)?)
    let pulse = _Join(_Signals.encode((_FrameProgress, seq, frame), job)?)
    let data = _Join(_Transfer.apply(["a"], frame) as _SinkBuffers)
    let both = _Join([pulse; data])
    var cut: USize = 0
    while cut < both.size() do
      cut = cut + 1
      let peer = _ReadPeer(job)
      peer.feed(both.trim(0, cut))
      if cut < both.size() then peer.feed(both.trim(cut)) end
      h.assert_true(peer.failure is None)
      h.assert_eq[USize](2, peer.seen)
      h.assert_false(peer.readable())
      peer.link.finish()
    end
    for control in [marker; ack].values() do
      let invalid = _ReadPeer(job)
      invalid.feed(_Join([control; data]))
      h.assert_true(invalid.failure isnt None)
      h.assert_eq[USize](0, invalid.seen)
    end
    let refused = _ReadPeer(job)
    let output = refused.link.output
    let credit = _Signals.encode((_Credit, seq), job)?
    h.assert_true(output.offer(credit, _ScriptedSender(output, credit)))
    refused.feed(pulse)
    h.assert_true(refused.failure isnt None)
    h.assert_eq[USize](0, refused.seen)
    let codec = _V1LinkCodec(job)
    for msg in [marker; ack; pulse].values() do
      for index in [as USize: 1; 2].values() do
        let broken =
          recover val
            let body = msg.trim(4).clone()
            body(body.size() - index)? = 0
            consume body
          end
        try
          _Signals.decode(broken, job)?
          h.fail("accepted a zero frame or sequence")
        end
      end
      try
        _Signals.decode(msg.trim(4), single)?
        h.fail("single-value job accepted a group control")
      end
    end
    h.assert_true(codec.allow_pipelined(_Signals.decode(pulse.trim(4), job)?))
    h.assert_false(codec.allow_pipelined(_Signals.decode(marker.trim(4), job)?))
    h.assert_false(codec.allow_pipelined(_Signals.decode(ack.trim(4), job)?))
    for early in [true; false].values() do
      let q = _Requests(true, true)
      q.phase = _CanWrite
      try
        q.boundary(frame, true)?
        h.fail("closed an empty group")
      end
      q.write()?
      h.assert_true(q.sent()? is _Silence)
      h.assert_true(q.received((_Credit, seq))? is _Release)
      try
        q.drain(frame)?
        h.fail("ended an open group")
      end
      q.boundary(frame, false)?
      h.assert_true(q.sent()? is _AdvanceFrame)
      q.boundary(frame, true)?
      if not early then h.assert_true(q.sent()? is _Silence) end
      try
        q.received((_FrameClosed, seq, frame + 1))?
        h.fail("accepted a different group")
      end
      try
        q.received((_FrameClosed, seq + 1, frame))?
        h.fail("accepted a different transfer sequence")
      end
      let result = q.received(_Signals.decode(ack.trim(4), job)?)?
      if early then
        h.assert_true(result is None)
        h.assert_true(q.sent()? is _AdvanceFrame)
      else h.assert_true(result is _AdvanceFrame)
      end
      q.drain(frame)?
      h.assert_eq[U64](1, q.sequence)

      let r = _Replies(false, true, true)
      r.phase = _Serving
      h.assert_true(r.received(_Data)? is _Data)
      h.assert_true(r.completed(seq, frame, _Send)? is _Credit)
      h.assert_false(r.readable())
      r.accepted()
      if not early then h.assert_true(r.sent() is _WaitValue) end
      try
        r.received((_End, seq, frame))?
        h.fail("drained before the frame closed")
      end
      try
        r.received((_FrameProgress, seq + 1, frame))?
        h.fail("renewed wait for a different sequence")
      end
      try
        r.received((_FrameProgress, seq, frame + 1))?
        h.fail("renewed wait for a different frame")
      end
      try
        r.received((_FrameEnd, seq, frame + 1))?
        h.fail("closed a different frame")
      end
      try
        r.received((_FrameEnd, seq + 1, frame))?
        h.fail("closed a different sequence")
      end
      let progress = _Signals.decode(pulse.trim(4), job)?
      h.assert_true(r.received(progress)? is _WaitValue)
      let close = _Signals.decode(marker.trim(4), job)?
      h.assert_true(r.received(close)? is _CloseFrame)
      if early then
        h.assert_true(r.released(false)? is None)
        h.assert_true(r.sent() is _ScheduleClosed)
      else h.assert_true(r.released(true)? is _ScheduleClosed)
      end
      h.assert_false(r.readable())
      r.accepted()
      try
        r.received(close)?
        h.fail("closed the same group twice")
      end
      h.assert_true(r.received((_End, seq, frame))? is _End)
      h.assert_true(r.sent() is None)
    end
    let pace: _FramePace = _FramePace
    h.assert_false(pace.active())
    pace.data(0)
    h.assert_true(pace.active())
    h.assert_false(pace.due(0))
    h.assert_false(pace.due(9_999_999_999))
    h.assert_true(pace.due(10_000_000_000))
    pace.data(0)
    h.assert_false(pace.due(29_000_000_000))
    h.assert_true(pace.due(29_000_000_001))
    pace.offer(false, 29_000_000_001)
    pace.sent()
    h.assert_true(pace.active())
    h.assert_false(pace.due(29_000_000_001))
    h.assert_false(pace.due(39_000_000_000))
    h.assert_true(pace.due(39_000_000_001))
    pace.offer(false, 39_000_000_001)
    pace.sent()
    h.assert_false(pace.due(58_000_000_001))
    h.assert_true(pace.due(58_000_000_002))
    pace.offer(true, 58_000_000_002)
    pace.sent()
    h.assert_false(pace.active())

  fun _job(a: KeyedPipeline[String], b: KeyedPipeline[String]): _MergeJob ? =>
    let app = a.merge[String](b).to[String, _Counter](_Count, 1)
      .to_sink(_MergeFixture.sink())
    app._job("A", "1") as _MergeJob
