use pt = "pony_test"
use proc = "process"

class \nodoc\ iso _TestPairCapture is pt.UnitTest
  fun name(): String => "integration/receiver/harness"

  fun apply(h: pt.TestHelper) =>
    let line = "listening 127.0.0.1 1234\n"
    let both: String = line + "confirmed\n"
    var i: USize = 0
    while i <= both.size() do
      let p = _ReceiverPair("live")
      let transcript = _Transcript
      var launches: USize = 0
      for part in [both.trim(0, i); both.trim(i)].values() do
        match transcript.startup(part)
        | let text: String =>
          match p.output(text)
          | let port: U16 =>
            h.assert_eq[U16](1234, port)
            launches = launches + 1
          end
        end
      end
      h.assert_eq[USize](1, launches)
      p.finished(true, proc.Exited(0), transcript.string(), "", false)
      h.assert_true(p.problem is None)
      i = i + 1
    end
    for bad in ["0"; "65536"; "x"; "001"; ""; "1 "; "+45"].values() do
      _reject(h, "listening 127.0.0.1 " + bad + "\n")
    end
    _reject(h, "listening 127.0.0.2 1234\n")
    for op in ["duplicate"; "overflow"; "stderr"; "status"; "missing"]
      .values()
    do
      let p = _ReceiverPair("live")
      if op != "missing" then p.output(line) end
      let output: String = if op == "duplicate" then line + both else both end
      let err = if op == "stderr" then "error" else "" end
      let status = proc.Exited(if op == "status" then 1 else 0 end)
      p.finished(true, status, output, err, op == "overflow")
      h.assert_true(p.problem isnt None, op)
    end
    for first in [true; false].values() do
      _finish(h, first, both)
      _wait(h, first, line)
    end
    _abort(h, line)
    _peer(h, line)

  fun _peer(h: pt.TestHelper, line: String) =>
    for op in ["overflow"; "stderr"; "status"; "missing"; "cancel"].values() do
      let p = _ReceiverPair(if op == "cancel" then "cancel" else "live" end)
      let server: _PairStub = _PairStub
      p.server = server
      p.output(line)
      p.peer = _PairStub
      let out = if op == "missing" then "" else "checked\n" end
      let err = if op == "stderr" then "error" else "" end
      let status = proc.Exited(if op == "status" then 1 else 0 end)
      p.finished(false, status, out, err, op == "overflow")
      h.assert_true((p.problem isnt None) and p.active(), op)
      h.assert_eq[USize](1, server.stops, op)
    end

  fun _reject(h: pt.TestHelper, text: String) =>
    let p = _ReceiverPair("live")
    h.assert_true(p.output(text) is None)
    h.assert_true(p.problem isnt None)

  fun _finish(h: pt.TestHelper, server: Bool, output: String) =>
    let p = _ReceiverPair("live")
    p.server = _PairStub
    p.output(output)
    p.peer = _PairStub
    let reply = "checked\n"
    let ok = proc.Exited(0)
    p.finished(server, ok, if server then output else reply end, "", false)
    h.assert_true(p.active() and (p.problem is None))
    p.finished(not server, ok, if server then reply else output end, "", false)
    h.assert_true((not p.active()) and (p.problem is None))

  fun _wait(h: pt.TestHelper, receiver: Bool, line: String) =>
    let p = _ReceiverPair("vote")
    let server: _PairStub = _PairStub
    let peer: _PairStub = _PairStub
    p.server = server
    p.output(line)
    p.peer = peer
    let err = proc.ProcessError(proc.WaitpidError)
    p.finished(receiver, err, "", "", false)
    h.assert_true(p.uncertain and (p.problem isnt None) and p.active())
    h.assert_eq[USize](if receiver then 0 else 1 end, server.stops)
    h.assert_eq[USize](if receiver then 1 else 0 end, peer.stops)
    p.finished(not receiver, proc.Exited(0), "", "", false)
    h.assert_true(p.uncertain and (not p.active()))

  fun _abort(h: pt.TestHelper, line: String) =>
    let launch = _ReceiverPair("live")
    let a: _PairStub = _PairStub
    launch.server = a
    launch.output(line)
    launch.fail("peer launch failed")
    h.assert_eq[USize](1, a.stops)
    h.assert_true(launch.active())
    launch.finished(true, proc.Exited(1), "", "", false)
    h.assert_true((not launch.active()) and (launch.problem isnt None))
    let p = _ReceiverPair("live")
    p.output(line)
    let b: _PairStub = _PairStub
    let c: _PairStub = _PairStub
    p.server = b
    p.peer = c
    p.fail("timeout")
    p.fail("timeout")
    h.assert_eq[USize](1, b.stops)
    h.assert_eq[USize](1, c.stops)
    p.finished(false, proc.ProcessError(proc.WaitpidError), "", "", false)
    h.assert_true(p.active() and p.uncertain)
    p.finished(true, proc.Exited(0), "", "", false)
    h.assert_true(p.problem isnt None)
    h.assert_true((not p.active()) and p.uncertain)

class \nodoc\ _PairStub
  var stops: USize = 0

  fun ref dispose() => stops = stops + 1
  fun ref done_writing() => None
