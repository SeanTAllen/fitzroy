use net = "net"
use pt = "pony_test"

class \nodoc\ iso _TestFrames is pt.UnitTest
  fun name(): String => "passthrough/frame-boundaries"

  fun apply(h: pt.TestHelper) ? =>
    let stream = "\x00\x00\x00\x02ab\x00\x00\x00\x00\x00\x00\x00\x01c"
    var i: U16 = 0
    while i.usize() <= stream.size() do
      _CheckChunks(h, stream, U16(1) << i)
      i = i + 1
    end
    _CheckChunks(h, stream, U16.max_value())
    h.for_all[U16](recover pt.Generators.u16() end)(
      {(mask, check) => _CheckChunks(check, stream, mask) })?

    let large = _Frames(2)
    large.append("\x00\x00\x00\x03")
    h.assert_true(large.next() is _Oversized)

    let high = _Frames(1_048_576)
    high.append("\x01\x00\x00\x00")
    h.assert_true(high.next() is _Oversized)
    let medium = _Frames(256)
    let body: String val = "b".repeat_str(256)
    medium.append("\x00\x00\x01\x00" + body)
    match medium.next()
    | let bytes: Array[U8] val =>
      h.assert_eq[String](body, String.from_array(bytes))
    else h.fail("missing 256-byte frame")
    end
    h.assert_true(medium.empty())

    let incomplete = _Frames(2)
    incomplete.append("\x00\x00\x00\x02a")
    h.assert_true(incomplete.next() is None)
    h.assert_false(incomplete.empty())

    h.for_all[U8](recover pt.Generators.u8() end)(
      {(value, check) =>
        let decoder = _Frames(1)
        decoder.append("\x00\x00\x00\x01")
        decoder.append(recover val [value] end)
        match decoder.next()
        | let bytes: Array[U8] val => check.assert_array_eq[U8]([value], bytes)
        else check.fail("missing payload")
        end
      })?

primitive \nodoc\ _CheckChunks
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    stream: String,
    mask: U16)
  =>
    let decoder = _Frames(2)
    let actual = Array[String]
    var start: USize = 0
    var i: USize = 0
    while i <= stream.size() do
      if ((mask and (U16(1) << i.u16())) != 0) or (i == stream.size()) then
        let part = recover iso stream.array().slice(start, i) end
        decoder.receive(consume part)
        start = i
        while true do
          match \exhaustive\ decoder.next()
          | let bytes: Array[U8] val =>
            if actual.size() == 3 then
              h.fail("extra frame at " + i.string())
              return
            end
            actual.push(String.from_array(bytes))
          | None => break
          | _Oversized =>
            h.fail("rejected valid stream at " + i.string())
            return
          end
        end
      end
      i = i + 1
    end
    h.assert_array_eq[String](["ab"; ""; "c"], actual, mask.string())
    h.assert_true(decoder.empty())

class \nodoc\ iso _TestSend is pt.UnitTest
  fun name(): String => "passthrough/send-lifecycle"

  fun apply(h: pt.TestHelper) =>
    let send: _Send = _Send
    let payload: Array[U8] val = [7]
    let socket = _ScriptedSender(send, payload)
    h.assert_true(send.offer(payload, socket))
    h.assert_false(send.idle())
    h.assert_eq[USize](1, socket.attempts)
    h.assert_true(send.flush(socket))
    h.assert_false(send.idle())
    h.assert_true(send.flush(socket))
    h.assert_eq[USize](2, socket.attempts)
    h.assert_false(send.sent(2))
    h.assert_false(send.idle())
    h.assert_true(send.sent(1))
    h.assert_true(send.idle())

    socket.inline = true
    h.assert_true(send.offer(payload, socket))
    h.assert_true(send.idle())
    h.assert_true(send.flush(socket))
    h.assert_eq[USize](3, socket.attempts)
    h.assert_true(send.close())

    let refused: _Send = _Send
    let blocked = _ScriptedSender(refused, payload)
    h.assert_true(refused.offer(payload, blocked))
    h.assert_false(refused.close())
    h.assert_true(refused.flush(blocked))
    h.assert_eq[USize](1, blocked.attempts)

    let disconnected: _Send = _Send
    let lost = _ScriptedSender(disconnected, payload)
    lost.connected = false
    h.assert_false(disconnected.offer(payload, lost))
    h.assert_false(disconnected.close())
    h.assert_true(disconnected.flush(lost))
    h.assert_eq[USize](1, lost.attempts)

    let interrupted: _Send = _Send
    let stalled = _ScriptedSender(interrupted, payload)
    h.assert_true(interrupted.offer(payload, stalled))
    h.assert_true(interrupted.flush(stalled))
    match _CloseReason(interrupted, _Frames(2), None)
    | let reason: String => h.assert_eq[String]("output incomplete", reason)
    else h.fail("closed with unfinished output")
    end
    h.assert_false(interrupted.sent(1))
    h.assert_false(interrupted.idle())
    h.assert_true(interrupted.flush(stalled))
    h.assert_eq[USize](2, stalled.attempts)

class \nodoc\ _ScriptedSender is _Sender
  let _send: _Send
  let _expected: Array[U8] val
  var connected: Bool = true
  var inline: Bool = false
  var attempts: USize = 0

  new create(send': _Send, expected: Array[U8] val) =>
    _send = send'
    _expected = expected

  fun ref send(data: (ByteSeq | ByteSeqIter)): net.SendResult =>
    attempts = attempts + 1
    if (not connected) or (data isnt _expected) then
      return net.SendErrorNotConnected
    end
    if attempts == 1 then return net.SendErrorNotWriteable end
    _send.accepted(1)
    if inline then _send.sent(1) end
    net.SendAccepted
