use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestPrintFailures is pt.UnitTest
  fun name(): String => "ledger/command/failures"

  fun apply(h: pt.TestHelper) ? =>
    let d = _ReceiverFixture.root(h)?
    let s = _History(d)?
    s.add(3, 2, 4, ["abc".array()])?
    s.publish(1)?
    let header = _Printed.header("4")
    let interval: String = header + "interval 3 1 4 1\n"
    let record: String = interval + "record 1 2 1 616263\n"
    let all: String = record + "end 4\n"
    let write = "receiver / stdout / write failed"
    _fail(
      h, d, [], header, "receiver / snapshot / closed"
      where interrupt = true)?
    _fail(h, d, [0], "", write)?
    _fail(h, d, [256; -1], header, write)?
    _fail(h, d, [256; 256; 3; 0], interval + "rec", write)?
    _fail(h, d, [256; 256; 256; -1], record, write)?
    _fail(h, d, [], all, "receiver / stdout / close failed", true)?
    _fail(
      h, d, [], record, "receiver / replay / 1 / close failed"
      where fault = "segment-close")?
    _fail(
      h, d, [], "", "receiver / snapshot / identity mismatch"
      where id = _ReceiverFixture.other())?
    let big = _ReceiverFixture.root(h)?
    let t = _History(big)?
    let payload: _Bytes = recover val Array[U8].init(0xff, 65_536) end
    t.add(3, 2, 4, [payload])?
    t.publish(1)?
    _fail(h, big, [256; 256; 256; 1; 0], interval + "record 1 2 1 f", write)?

  fun _fail(
    h: pt.TestHelper,
    dir: files.FilePath,
    limits: Array[ISize] val,
    prefix: String,
    message: String,
    closed: Bool = false,
    fault: String = "",
    id: _Bytes = _ReceiverFixture.id(),
    interrupt: Bool = false)
    ?
  =>
    let cap = _CommandCapture(_ReceiverFixture.root(h)?, limits, closed)?
    let probe = _SnapshotProbe(fault, 2)
    let input = _LedgerSnapshot(dir, probe)
    try
      let print = _SnapshotPrinter(input, id, cap.out)
      if interrupt then
        var turns: USize = 0
        while (cap.writer.calls == 0) and (turns < 64) do
          if print.step() isnt _StepProgress then error end
          turns = turns + 1
        end
        h.assert_eq[String](prefix, cap.text()?)
        input.dispose()
      end
      let calls = cap.writer.calls
      match \exhaustive\ _Printed.drive(h, print, probe)?
      | let err: String => h.assert_eq[String](message, err)
      | _StepDone => h.fail("unexpected success, expected " + message)
      end
      h.assert_eq[Bool](fault != "", probe.hit)
      h.assert_eq[String](prefix, cap.text()?)
      if not closed then h.assert_eq[I32](-1, cap.fd.fd()) end
      probe.check(h)
      if interrupt then h.assert_eq[USize](calls, cap.writer.calls) end
      let events = probe.events
      h.assert_true(input.step() is _LedgerClosed)
      h.assert_eq[USize](events, probe.events)
    else error
    then
      input.dispose()
      cap.dispose()
    end
