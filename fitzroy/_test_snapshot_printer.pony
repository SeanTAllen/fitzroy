use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestSnapshotPrinter is pt.UnitTest
  fun name(): String => "ledger/command/snapshot"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let d = _ReceiverFixture.root(h)?
    let s = _History(d)?
    s.add(3, 2, 5, ["abc".array()])?
    s.add(7, 6, 7, [])?
    s.add(9, 8, U64.max_value(), ["".array(); [0; 255; 1; 0]])?
    s.publish(1)?
    let first = "interval 3 1 5 1\nrecord 1 2 1 616263\n"
    let old: String = _Printed.header("5") + first
    let end' = "end 5\n"
    let cap = _CommandCapture(root, [1; 2; 1; 3])?
    let probe = _SnapshotProbe
    let pin = _LedgerSnapshot(d, probe)
    try
      let print = _SnapshotPrinter(pin, s.binding.receiver, cap.out)
      h.assert_true(print.step() is _StepProgress)
      h.assert_eq[USize](1, probe.pins)
      h.assert_eq[USize](0, probe.reads)
      h.assert_eq[USize](0, cap.writer.calls)
      let writer = _Snapshots.writer(d)?
      try _LedgerManifestIO.install(writer, s.state(3)?) as None
      else error
      then writer.dispose()
      end
      // No bytes can reach the reader until the entire prefix verifies.
      let header = _Printed.header("5")
      let interval: String = header + "interval 3 1 5 1\n"
      for prefix in [""; ""; ""; header; interval; old].values() do
        h.assert_true(print.step() is _StepProgress)
        h.assert_eq[String](prefix, cap.text()?)
      end
      h.assert_true(print.step() is _StepDone)
      h.assert_eq[String](old + end', cap.text()?)
      h.assert_eq[I32](-1, cap.fd.fd())
      probe.check(h)
    else error
    then
      pin.dispose()
      cap.dispose()
    end
    let max = "18446744073709551615"
    let fresh: String =
      _Printed.header(max) + first + "interval 7 2 7 0\ninterval 9 3 " + max +
        " 2\nrecord 1 8 1 -\nrecord 2 8 2 00ff0100\nend " + max + "\n"
    h.assert_eq[String](fresh, _Printed.read(h, d, root)?)
    _frames(h, root)?

  fun _frames(h: pt.TestHelper, root: files.FilePath) ? =>
    let d = _ReceiverFixture.root(h)?
    let b = _History(d)?.binding
    let k = _LedgerRequest(b, 3, 1)
    let seal = _Segment.sealer(b, 3, None, 59) as _SegmentSealer
    seal.add(1, 2, 1, []) as None
    seal.add(2, 4, 1, ["abc"]) as None
    let r = seal.finish(5) as _LedgerReceipt
    let w = _Live.start(_Live.ready(d, 3)?, k)?
    w.add(k, 1, 2, 1, []) as None
    w.add(k, 2, 4, 1, ["abc"]) as None
    _Live.commit(w.prepare(k, r) as _PreparedLedger, r)?.dispose()
    let text: String =
      _Printed.header("5") + "interval 3 1 5 2\nrecord 1 2 1 -\n" +
        "record 2 4 1 616263\nend 5\n"
    h.assert_eq[String](text, _Printed.read(h, d, root)?)

primitive \nodoc\ _Printed
  fun header(position: String): String =>
    "snapshot 1 72656365697665722d31323334353637 " + position +
      "\nbinding 6c696e656167652d4142434445464748 696e00 646f6e65\n"

  fun drive(h: _SnapCheck, print: _SnapshotPrinter, probe: _SnapshotProbe)
    : (_StepDone | String) ?
  =>
    var turns: USize = 0
    while turns < 64 do
      let before = probe.work
      let result = print.step()
      h.assert_true(probe.work <= (before + 1))
      match result
      | let done: (_StepDone | String) => return done
      end
      turns = turns + 1
    end
    error

  fun read(h: _SnapCheck, d: files.FilePath, root: files.FilePath): String ? =>
    let cap = _CommandCapture(root)?
    let probe = _SnapshotProbe
    let pin = _LedgerSnapshot(d, probe)
    try
      let print = _SnapshotPrinter(pin, _ReceiverFixture.id(), cap.out)
      drive(h, print, probe)? as _StepDone
      h.assert_eq[I32](-1, cap.fd.fd())
      probe.check(h)
      cap.text()?
    else error
    then
      pin.dispose()
      cap.dispose()
    end
