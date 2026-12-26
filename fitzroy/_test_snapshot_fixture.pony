use files = "files"
use pt = "pony_test"

type _SnapCheck is (pt.TestHelper | pt.PropertyHelper)

class \nodoc\ _SnapshotProbe is _LedgerOps
  let _fault: String
  let _at: USize
  var _calls: USize = 0
  var hit: Bool = false
  var reads: USize = 0
  var events: USize = 0
  var work: USize = 0
  var opens: USize = 0
  var closes: USize = 0
  var pins: USize = 0
  var releases: USize = 0
  var previews: USize = 0
  var action: ({ref(String)} | None) = None

  new create(fault: String = "", at: USize = 1) =>
    _fault = fault
    _at = at

  fun ref fail_unlock(): Bool => fail("unlock")

  fun ref fail(point: String): Bool =>
    events = events + 1
    if point == "read" then reads = reads + 1 end
    if point == _fault then
      _calls = _calls + 1
      if _calls == _at then
        hit = true
        return true
      end
    end
    false

  fun ref after(point: String) =>
    events = events + 1
    match point
    | "manifest-open" => pins = pins + 1
    | "manifest-close" => releases = releases + 1
    | "segment-open" => opens = opens + 1
    | "segment-close" => closes = closes + 1
    | "preview" => previews = previews + 1
    | "header" | "record" | "trailer" => work = work + 1
    end
    match action
    | let run: {ref(String)} => run(point)
    end

  fun check(h: _SnapCheck) =>
    h.assert_eq[USize](opens, closes)
    h.assert_eq[USize](pins, releases)

class \nodoc\ val _ExpectedInterval
  let epoch: U64
  let frame: U64
  let position: U64
  let records: Array[_Bytes] val

  new val create(
    epoch': U64,
    frame': U64,
    position': U64,
    records': Array[_Bytes] val)
  =>
    epoch = epoch'
    frame = frame'
    position = position'
    records = records'

class \nodoc\ _History
  let dir: files.FilePath
  let binding: _LedgerBinding
  embed intervals: Array[_ExpectedInterval] = Array[_ExpectedInterval]
  embed receipts: Array[_LedgerReceipt] = Array[_LedgerReceipt]

  new create(dir': files.FilePath, b: (_LedgerBinding | None) = None) ? =>
    dir = dir'
    binding =
      match b
      | let value: _LedgerBinding => value
      else _SegmentFixture.binding()?
      end
    _LedgerStorage.init(dir, _ReceiverFixture.gen()) as _Bytes

  fun file(cp: USize): files.FilePath ? =>
    _ReceiverFixture.path(dir, "committed." + cp.string())?

  fun head(cut: USize): (_LedgerReceipt | None) ? =>
    if cut > 0 then receipts(cut - 1)? end

  fun ref add(epoch: U64, frame: U64, position: U64, records: Array[_Bytes] val)
    ?
  =>
    let interval = _ExpectedInterval(epoch, frame, position, records)
    let cp = intervals.size() + 1
    let receipt = write(cp, interval, head(cp - 1)?)?
    intervals.push(interval)
    receipts.push(receipt)

  fun write(
    cp: USize,
    interval: _ExpectedInterval,
    prior: (_LedgerReceipt | None))
    : _LedgerReceipt ?
  =>
    let out = _CaptureImage
    let e = interval.epoch
    let limit = U64.max_value()
    let sealer = _Segment.sealer(binding, e, prior, limit) as _SegmentSealer
    let writer =
      _Segment.writer(out, binding, e, prior, limit) as _SegmentWriter
    for (i, bytes) in interval.records.pairs() do
      let n = i.u64() + 1
      sealer.add(n, interval.frame, n, [bytes]) as None
      writer.add(n, interval.frame, n, [bytes]) as None
    end
    let receipt = sealer.finish(interval.position) as _LedgerReceipt
    writer.finish(receipt) as _LedgerReceipt
    _CoordApp.write_raw(file(cp)?, out.data())?
    receipt

  fun state(cut: USize, next: _LedgerNext = None): _LedgerState ? =>
    _RestoreLedger(binding, 100, head(cut)?, next) as _LedgerState

  fun publish(cut: USize, next: _LedgerNext = None) ? =>
    put(state(cut, next)?)?

  fun put(state': _LedgerState) ? =>
    let path = _ReceiverFixture.path(dir, "receiver")?
    _WriteAllBytes(path, _LedgerManifestFile.encode(state') as _Bytes)?

  fun check(
    h: _SnapCheck,
    cut: USize,
    snap: _LedgerSnapshot,
    probe: _SnapshotProbe,
    bound: Bool = true)
    ?
  =>
    let input = _PullSnapshot(h, snap, probe)
    let header = input() as _SnapshotHeader
    h.assert_array_eq[U8](binding.receiver, header.receiver)
    if bound then
      h.assert_true(binding.matches(header.binding as _LedgerBinding))
    else
      h.assert_true(header.binding is None)
    end
    let position = if cut == 0 then U64(0) else intervals(cut - 1)?.position end
    h.assert_eq[U64](position, header.position)
    h.assert_eq[USize](cut, probe.opens)
    h.assert_eq[USize](cut, probe.closes)
    h.assert_eq[USize](0, probe.previews)
    var i: USize = 0
    while i < cut do
      let expected = intervals(i)?
      let interval = input() as _SnapshotInterval
      h.assert_eq[U64](expected.epoch, interval.epoch)
      h.assert_eq[U64](i.u64() + 1, interval.cp_id)
      h.assert_eq[U64](expected.position, interval.position)
      h.assert_eq[U64](expected.records.size().u64(), interval.count)
      for (j, bytes) in expected.records.pairs() do
        let record = input() as _ProvisionalRecord
        h.assert_eq[U64](j.u64() + 1, record.sequence)
        h.assert_eq[U64](expected.frame, record.frame)
        h.assert_eq[U64](j.u64() + 1, record.ordinal)
        h.assert_array_eq[U8](bytes, record.payload)
      end
      i = i + 1
    end
    h.assert_true(input() is _SnapshotEnd)
    h.assert_eq[USize](2 * cut, probe.opens)
    h.assert_eq[USize](cut, probe.previews)
    input.retired()

class \nodoc\ _PullSnapshot
  let _h: _SnapCheck
  let _snap: _LedgerSnapshot
  let _probe: _SnapshotProbe

  new create(h: _SnapCheck, snap: _LedgerSnapshot, probe: _SnapshotProbe) =>
    _h = h
    _snap = snap
    _probe = probe

  fun ref apply(): _SnapshotResult =>
    var n: USize = 0
    while n < 128 do
      let before = _probe.work
      let result = _snap.step()
      _h.assert_true((_probe.work - before) <= 1)
      if result isnt _StepProgress then return result end
      n = n + 1
    end
    _h.fail("reader did not produce an event")
    _LedgerClosed

  fun ref retired() =>
    _probe.check(_h)
    let before = _probe.events
    _h.assert_true(_snap.step() is _LedgerClosed)
    _snap.dispose()
    _snap.dispose()
    _h.assert_true(_snap.step() is _LedgerClosed)
    _h.assert_eq[USize](before, _probe.events)

  fun ref failure(replay: Bool = false): String ? =>
    var n: USize = 0
    while n < 128 do
      match apply()
      | let err: String =>
        retired()
        return err
      | let _: (_SnapshotInterval | _ProvisionalRecord) if replay => None
      else error
      end
      n = n + 1
    end
    error
