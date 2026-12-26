use pt = "pony_test"

class \nodoc\ iso _TestLiveWrite is pt.UnitTest
  fun name(): String => "ledger/live/short-write"

  fun apply(h: pt.TestHelper) ? =>
    for phase in ["record"; "trailer"; "flush"].values() do
      _case(h, phase)?
    end

  fun _case(h: pt.TestHelper, phase: String) ? =>
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let io = f.io
    io.limits = [120; -1]
    let w = _Live.start(f.ready, f.k)?
    let length: USize =
      match phase
      | "record" => 65_420
      | "trailer" => 65_419
      else 17
      end
    let data = _LedgerFixture.bytes(42, length)
    let records: Array[_Bytes] val = ["".array(); data]
    let r = _Live.seal(f.s.binding, 3, None, 2, 4, records)?
    let bytes = _LiveImage(r, 2, records)
    w.add(f.k, 1, 2, 1, []) as None
    let split = length.min(65_419)
    let result = w.add(f.k, 2, 2, 2, [data.trim(0, split); data.trim(split)])
    let reason =
      if phase == "record" then
        h.assert_false(io.tried("attempt-trailer"))
        result as String
      else
        result as None
        w.prepare(f.k, r) as String
      end
    h.assert_true(reason.contains(phase + " failed"), reason)
    h.assert_eq[Bool](phase == "flush", io.tried("attempt-flush"))
    h.assert_false(io.tried("attempt-sync") or io.tried("prepare-clean"))
    h.assert_true(io.closed and io.locked)
    h.assert_eq[USize](1, io.closes)
    let file = _ReceiverFixture.path(f.d, "attempt.3.1")?
    h.assert_array_eq[U8](bytes.trim(0, 120), _ReadAllBytes(file)?)
    io.reset()
    h.assert_true(w.prepare(f.k, r) is _LedgerClosed)
    w.dispose()
    io.idle(h)
    _Resolution.check(h, f.s, 3, 0, None)?
    _Live.ready(f.d, 4)?.dispose()
    h.assert_false(file.exists())
