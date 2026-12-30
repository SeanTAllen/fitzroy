use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestExchange is pt.UnitTest
  fun name(): String => "peer/credit"

  fun apply(h: pt.TestHelper) ? =>
    let exchange = _Exchange
    h.assert_false(exchange.sent())
    h.assert_true(exchange.answer()?)
    h.assert_false(exchange.answer()?)
    h.assert_true(exchange.answered())
    try
      exchange.answer()?
      h.fail("duplicate response before write completion")
    end
    h.assert_true(exchange.sent())
    h.assert_false(exchange.answered())
    h.assert_false(exchange.sent())
    h.assert_true(exchange.answer()?)

    let one = _Counts(true)
    h.assert_true(one.valid(0, 0))
    h.assert_false(one.valid(0, 1))
    one.advance()?
    try
      one.complete(1, 2)?
      h.fail("frame gap before expansion")
    end
    one.complete(1, 1)?
    h.assert_true(one.valid(1, 1))
    h.assert_false(one.valid(1, 2))
    h.assert_false(one.valid(0, 1))

    let expanded = _Counts(false)
    h.assert_true(expanded.valid(0, 3))
    expanded.advance()?
    try
      expanded.complete(2, 3)?
      h.fail("unexpected transfer number")
    end
    try
      expanded.complete(1, 0)?
      h.fail("frame zero")
    end
    expanded.complete(1, 3)?
    expanded.advance()?
    try
      expanded.complete(2, 2)?
      h.fail("frame before the previous frame")
    end
    expanded.complete(2, 3)?
    expanded.advance()?
    expanded.complete(3, 5)?
    h.assert_true(expanded.valid(3, 6))
    h.assert_false(expanded.valid(3, 4))
    h.assert_false(expanded.valid(2, 6))

class \nodoc\ iso _TestHeartbeat is pt.UnitTest
  fun name(): String => "peer/heartbeat"

  fun apply(h: pt.TestHelper) ? =>
    let job = _CodecApp[String]("input")._job("A", "1") as _Job
    let busy = _Signals.encode((_Busy, U64(1)), job)?
    let credit = _Signals.encode((_Credit, U64(1)), job)?
    let replies = _ServingPeer(h)?
    let send: _Send = _Send
    h.assert_true(replies.tick(send.idle())? is _Busy)
    let socket = _ScriptedSender(send, busy)
    h.assert_true(send.offer(busy, socket))
    h.assert_true(send.refused())
    h.assert_true(replies.tick(send.idle())? is None)
    h.assert_true(replies.completed(1, 1, send)? is _ReplaceBusy)
    h.assert_false(replies.readable())
    send.replace(credit)?
    let retry = _ScriptedSender(send, credit)
    retry.refuse = false
    h.assert_true(send.flush(retry))
    replies.accepted()
    h.assert_true(replies.readable())
    h.assert_eq[USize](1, socket.arms)
    h.assert_eq[USize](0, retry.arms)
    h.assert_true(send.sent(1, retry))
    h.assert_true(replies.sent() is None)
    h.assert_eq[USize](1, retry.cancels)

    let peer = _ReadPeer(job)
    let link = peer.link
    let blocked = _Refused(link)
    h.assert_true(link.output.offer(busy, blocked))
    let original = link.write_timer.current as time.Timer tag
    link.replace_heartbeat((_Credit, U64(42)))?
    h.assert_true(link.output.flush(blocked))
    h.assert_array_eq[U8](
      _Join(_Signals.encode((_Credit, U64(42)), job)?), blocked.last)
    h.assert_true(link.write_timer.current is original)
    h.assert_false(link.timeout(original, true, peer))
    h.assert_eq[String](
      "peer / write deadline exceeded", peer.failure as String)

    let next = _ServingPeer(h)?
    let accepted: _Send = _Send
    h.assert_true(next.tick(accepted.idle())? is _Busy)
    let first = _ScriptedSender(accepted, busy)
    first.refuse = false
    h.assert_true(accepted.offer(busy, first))
    next.accepted()
    h.assert_true(next.completed(1, 1, accepted)? is None)
    h.assert_false(next.readable())
    try
      accepted.replace(credit)?
      h.fail("replaced accepted heartbeat")
    end
    h.assert_true(accepted.sent(1, first))
    h.assert_true(next.sent() is _ScheduleCredit)
    h.assert_false(next.readable())
    let last = _InlineCredit(accepted, next, credit)
    h.assert_true(accepted.offer(credit, last))
    h.assert_true(accepted.idle())
    h.assert_true(last.completed)
    h.assert_true(next.readable())

class \nodoc\ _InlineCredit is _Sender
  let _send: _Send
  let _replies: _Replies
  let _credit: Array[ByteSeq] val
  var completed: Bool = false

  new create(send': _Send, replies': _Replies, credit: Array[ByteSeq] val) =>
    _send = send'
    _replies = replies'
    _credit = credit

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    if data isnt _credit then return net.SendErrorNotConnected end
    _send.accepted(1)
    _replies.accepted()
    let readable = _replies.readable()
    if _send.sent(1, this) then
      completed = (_replies.sent() is None) and readable
    end
    net.SendAccepted

  fun ref arm(): Bool => false
  fun ref cancel() => None

class \nodoc\ _Refused is _Sender
  let _link: _Link[_Control, _Message]
  var last: _Bytes = []

  new create(link: _Link[_Control, _Message]) => _link = link

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    last = _Join(data)
    net.SendErrorNotWriteable

  fun ref arm(): Bool => _link.arm()
  fun ref cancel() => _link.cancel()

class \nodoc\ iso _TestClock is pt.UnitTest
  fun name(): String => "peer/clock"

  fun apply(h: pt.TestHelper) ? =>
    let job = _CodecApp[String]("x")._job("A", "1") as _Job
    let link = _Link[_Control, _Message](_V1LinkCodec(job), _WatchStub)
    let first = link.wait.start(link, 30)
    let second = link.wait.start(link, 30)
    h.assert_false(link.wait.take(first))
    h.assert_true(link.wait.active())
    h.assert_true(link.wait.take(second))
    h.assert_false(link.wait.active())
    h.assert_false(link.wait.take(second))
    let last = link.wait.start(link, 30)
    link.wait.cancel(link)
    h.assert_false(link.wait.take(last))
    link.finish()

actor \nodoc\ _WatchStub
  be expired(timer: time.Timer tag, fired: Bool) => None

primitive \nodoc\ _ServingPeer
  fun apply(h: pt.TestHelper): _Replies ? =>
    let r = _Replies(true)
    h.assert_true(r.sent() is None)
    h.assert_true(r.received(_Hello)? is _OpenSink)
    h.assert_true(r.connected()? is _Ready)
    h.assert_true(r.sent() is None)
    h.assert_true(r.received(_Started)? is _Started)
    h.assert_true(r.received(_Data)? is _Data)
    r

class \nodoc\ iso _TestPeerEvents is pt.UnitTest
  fun name(): String => "peer/events"

  fun apply(h: pt.TestHelper) ? =>
    let q = _Requests
    h.assert_true(q.received(_Hello)? is _Hello)
    try
      q.received(_Started)?
      h.fail("Started before Ready")
    end
    h.assert_true(q.received(_Ready)? is None)
    h.assert_false(q.readable())
    h.assert_true(q.sent()? is _OpenInput)
    q.ready()?
    h.assert_true(q.sent()? is _Started)
    q.write()?
    try
      q.received((_Credit, U64(2)))?
      h.fail("wrong sequence")
    end
    h.assert_true(q.received((_Credit, U64(1)))? is None)
    h.assert_false(q.readable())
    try
      q.received((_Credit, U64(1)))?
      h.fail("duplicate credit")
    end
    h.assert_true(q.sent()? is _Release)
    h.assert_false(q.readable())
    q.write()?
    h.assert_true(q.sent()? is _Silence)
    try
      q.received((_Busy, U64(1)))?
      h.fail("stale heartbeat")
    end
    h.assert_true(q.received((_Busy, U64(2)))? is _Silence)
    h.assert_true(q.received((_Credit, U64(2)))? is _Release)
    q.drain(3)?
    h.assert_true(q.sent()? is _WaitDrain)
    try
      q.received((_Drained, U64(2), U64(2)))?
      h.fail("wrong final frame count")
    end
    try
      q.received((_Drained, U64(1), U64(3)))?
      h.fail("wrong sequence in Drained")
    end
    h.assert_true(q.received((_Drained, U64(2), U64(3)))? is _Confirm)
    h.assert_false(q.confirmed())
    h.assert_true(q.sent()? is _ClosePeer)
    h.assert_true(q.confirmed())

    let mismatch = _Replies(true)
    h.assert_true(mismatch.sent() is None)
    h.assert_true(mismatch.received(_Mismatch)? is _Mismatch)

    let r = _Replies(false)
    h.assert_true(r.received(_Hello)? is None)
    h.assert_false(r.readable())
    h.assert_true(r.sent() is _OpenSink)
    h.assert_true(r.connected()? is _Ready)
    try
      r.received(_Ready)?
      h.fail("Ready in place of Started")
    end
    h.assert_true(r.received(_Started)? is None)
    h.assert_false(r.readable())
    h.assert_true(r.sent() is _Started)
    let idle: _Send = _Send
    let frames: Array[U64] val = [3; 3; 5]
    for (i, frame) in frames.pairs() do
      h.assert_true(r.received(_Data)? is _Data)
      h.assert_false(r.readable())
      h.assert_true(r.completed(i.u64() + 1, frame, idle)? is _Credit)
      h.assert_false(r.readable())
      r.accepted()
      h.assert_true(r.readable())
      if i < 2 then h.assert_true(r.sent() is None) end
    end
    try
      r.received((_End, U64(3), U64(4)))?
      h.fail("end before last frame")
    end
    try
      r.received((_End, U64(2), U64(6)))?
      h.fail("wrong sequence at end")
    end
    h.assert_true(r.received((_End, U64(3), U64(6)))? is _End)
    h.assert_true(r.drained(false)? is None)
    h.assert_true(r.sent() is _ScheduleDrained)
    h.assert_false(r.readable())
    r.accepted()
    try
      r.received((_Confirm, U64(2), U64(6)))?
      h.fail("wrong sequence in Confirm")
    end
    try
      r.received((_Confirm, U64(3), U64(5)))?
      h.fail("wrong count in Confirm")
    end
    h.assert_true(r.received((_Confirm, U64(3), U64(6)))? is None)
    h.assert_false(r.confirmed())
    h.assert_true(r.sent() is _ClosePeer)
    h.assert_true(r.confirmed())

    _empty_stream(h)?

    let driver = _Driver(_OutputBytes)
    let frames_in = _Frames(32)
    h.assert_eq[String](
      "setup / source connection failed",
      _InputEnd(false, driver, frames_in, None) as String)
    h.assert_eq[U64](0, _InputEnd(true, driver, frames_in, None) as U64)

  fun _empty_stream(h: pt.TestHelper) ? =>
    let q = _Requests
    h.assert_true(q.received(_Hello)? is _Hello)
    h.assert_true(q.sent()? is None)
    h.assert_true(q.received(_Ready)? is _OpenInput)
    q.ready()?
    h.assert_true(q.sent()? is _Started)
    q.drain(0)?
    h.assert_true(q.received((_Drained, U64(0), U64(0)))? is None)
    h.assert_false(q.readable())
    h.assert_true(q.sent()? is _Confirm)
    h.assert_false(q.confirmed())
    h.assert_true(q.sent()? is _ClosePeer)
    h.assert_true(q.confirmed())

    let r = _Replies(true)
    h.assert_true(r.sent() is None)
    h.assert_true(r.received(_Hello)? is _OpenSink)
    h.assert_true(r.connected()? is _Ready)
    h.assert_true(r.sent() is None)
    h.assert_true(r.received(_Started)? is _Started)
    h.assert_true(r.received((_End, U64(0), U64(0)))? is _End)
    h.assert_true(r.drained(true)? is _Drained)
    r.accepted()
    h.assert_true(r.sent() is _WaitConfirm)
    h.assert_true(r.readable())
    h.assert_false(r.confirmed())
    h.assert_true(r.received((_Confirm, U64(0), U64(0)))? is _ClosePeer)
    h.assert_true(r.confirmed())

class \nodoc\ _ReadPeer is _Peer[_Message]
  embed link: _Link[_Control, _Message]
  var failure: (String | None) = None
  var seen: USize = 0
  var listening: Bool = true

  new create(job: _PlainJob) =>
    link = _Link[_Control, _Message](_V1LinkCodec(job), _WatchStub)

  fun readable(): Bool => listening
  fun defer_drain(): Bool => false
  fun ref sent() => None

  fun ref received(message: _Message, bytes: _Bytes) =>
    seen = seen + 1
    if message is _Data then listening = false end

  fun ref fail(reason: String) =>
    failure = reason
    link.finish()

  fun ref feed(bytes: _Bytes) =>
    link.receive(recover iso bytes.clone() end, this)

class \nodoc\ iso _TestPeerReads is pt.UnitTest
  fun name(): String => "peer/read-order"

  fun apply(h: pt.TestHelper) ? =>
    let job = _CodecApp[String]("x")._job("A", "1") as _Job
    let hello = _Join(_Signals.encode(_Hello, job)?)
    let ready = _Join(_Signals.encode(_Ready, job)?)
    let start = _Join(_Signals.encode(_Started, job)?)
    let busy = _Join(_Signals.encode((_Busy, U64(1)), job)?)
    let credit = _Join(_Signals.encode((_Credit, U64(1)), job)?)
    let data = _Join(_Transfer.apply([], 1) as Array[ByteSeq] val)
    let large = _ReadPeer(job)
    large.feed([255; 255; 255; 255])
    h.assert_eq[USize](0, large.seen)
    h.assert_true(large.link.stopped)
    h.assert_eq[String]("peer / invalid frame", large.failure as String)

    let invalid = _ReadPeer(job)
    invalid.feed([0; 0; 0; 1; 0xc1])
    h.assert_eq[USize](0, invalid.seen)
    h.assert_true(invalid.link.stopped)
    h.assert_eq[String]("peer / unexpected message", invalid.failure as String)

    for suffix in [ready; ready.trim(0, 1)].values() do
      let early = _ReadPeer(job)
      early.feed(_Join([hello; suffix]))
      h.assert_eq[USize](0, early.seen)
      h.assert_true(early.failure isnt None)
    end
    let server = _ReadPeer(job)
    server.feed(_Join([start; data]))
    h.assert_eq[USize](2, server.seen)
    h.assert_true(server.failure is None)
    server.feed(data.trim(0, 1))
    h.assert_true(server.failure isnt None)

    let client = _ReadPeer(job)
    client.feed(busy.trim(0, 1))
    let partial = client.link.partial.current as time.Timer tag
    let wait = client.link.wait.start(client.link, 30)
    client.feed(_Join([busy.trim(1); credit]))
    h.assert_eq[USize](2, client.seen)
    h.assert_false(client.link.timeout(partial, true, client))
    h.assert_false(client.link.timeout(partial, false, client))
    h.assert_true(client.failure is None)
    h.assert_true(client.link.timeout(wait, true, client))
    h.assert_true(client.link.finish())

    for n in [as USize: 1; 4; 5].values() do
      let incomplete = _ReadPeer(job)
      incomplete.feed(hello.trim(0, n))
      h.assert_true(incomplete.failure is None)
      h.assert_false(incomplete.link.finish())
    end
    let unfinished = _ReadPeer(job)
    let message = _Signals.encode(_Ready, job)?
    let pending_send = unfinished.link.output
    let writer = _ScriptedSender(pending_send, message)
    writer.refuse = false
    h.assert_true(pending_send.offer(message, writer))
    h.assert_false(unfinished.link.finish())

    let slow = _ReadPeer(job)
    slow.feed(hello.trim(0, 1))
    let original = slow.link.partial.current as time.Timer tag
    slow.feed(hello.trim(1, 4))
    h.assert_true(slow.link.partial.current is original)
    slow.feed(hello.trim(4, 5))
    h.assert_true(slow.link.partial.current is original)
    h.assert_false(slow.link.timeout(original, true, slow))
    h.assert_eq[String](
      "peer / frame deadline exceeded", slow.failure as String)

    let cancelled = _ReadPeer(job)
    cancelled.feed(hello.trim(0, 1))
    let timer = cancelled.link.partial.current as time.Timer tag
    h.assert_false(cancelled.link.timeout(timer, false, cancelled))
    h.assert_eq[String]("peer / timer failed", cancelled.failure as String)

    let writing = _ReadPeer(job)
    h.assert_true(writing.link.arm())
    let pending = writing.link.write_timer.current as time.Timer tag
    h.assert_false(writing.link.timeout(pending, false, writing))
    h.assert_eq[String]("peer / timer failed", writing.failure as String)

    let waiting = _ReadPeer(job)
    let current = waiting.link.wait.start(waiting.link, 30)
    h.assert_false(waiting.link.timeout(current, false, waiting))
    h.assert_eq[String]("peer / timer failed", waiting.failure as String)

    let refused = _ReadPeer(job)
    let output = refused.link.output
    let bytes = _Signals.encode(_Hello, job)?
    h.assert_true(output.offer(bytes, _ScriptedSender(output, bytes)))
    refused.feed(ready.trim(0, 1))
    h.assert_true(refused.failure isnt None)

class \nodoc\ iso _TestLifecycle is pt.UnitTest
  fun name(): String => "peer/startup"

  fun apply(h: pt.TestHelper) =>
    let failed: _Lifecycle = _Lifecycle(_Connecting)
    h.assert_true(failed.connected())
    h.assert_true(failed.fail())
    h.assert_false(failed.bound())
    h.assert_false(failed.accept())
    h.assert_false(failed.setup())
    h.assert_false(failed.fail())

    let local: _Lifecycle = _Lifecycle(_Connecting)
    h.assert_false(local.bound())
    h.assert_true(local.connected())
    _start(h, local)
    h.assert_false(local.drained())
    h.assert_true(local.drain())
    h.assert_false(local.setup())
    h.assert_true(local.drained())
    h.assert_false(local.fail())

    let peer: _Lifecycle = _Lifecycle(_Binding)
    _start(h, peer)
    h.assert_true(peer.finished())
    h.assert_false(peer.finished())

    let restoring_fail: _Lifecycle = _Lifecycle(_Restoring)
    h.assert_true(restoring_fail.restoring())
    h.assert_true(restoring_fail.setup())
    h.assert_false(restoring_fail.connected())
    h.assert_false(restoring_fail.bound())
    h.assert_true(restoring_fail.fail())
    h.assert_false(restoring_fail.restoring())
    h.assert_false(restoring_fail.restored())
    h.assert_false(restoring_fail.fail())

    let recoverable: _Lifecycle = _Lifecycle(_Restoring)
    h.assert_true(recoverable.restoring())
    h.assert_true(recoverable.restored())
    h.assert_false(recoverable.restoring())
    h.assert_false(recoverable.restored())
    h.assert_true(recoverable.connected())
    _start(h, recoverable)
    h.assert_true(recoverable.drain())
    h.assert_false(recoverable.released())
    h.assert_true(recoverable.releasing())
    h.assert_true(recoverable.source_bound())
    h.assert_true(recoverable.status() is _Draining)
    h.assert_false(recoverable.releasing())
    h.assert_false(recoverable.fail())
    h.assert_true(recoverable.released())
    h.assert_false(recoverable.source_bound())
    h.assert_true(recoverable.status() is _Finished)
    h.assert_false(recoverable.released())
    h.assert_false(recoverable.fail())

  fun _start(h: pt.TestHelper, life: _Lifecycle) =>
    h.assert_true(life.bound())
    h.assert_true(life.listening())
    h.assert_true(life.accept())
    h.assert_false(life.listening())
    h.assert_false(life.accept())
    h.assert_true(life.starting())
    h.assert_true(life.setup())
    h.assert_true(life.started())
    h.assert_false(life.starting())
    h.assert_false(life.setup())
