use pt = "pony_test"

class \nodoc\ _TestPairProbe is (_LedgerOps & _RecoveryObserver)
  let _h: pt.TestHelper
  let _disk: _TestPairDisk
  let _which: USize
  let _offset: USize
  embed trace: _LedgerTrace
  embed inputs: Array[_TestRecoveryInput] = Array[_TestRecoveryInput]
  var closes: USize = 0

  new create(
    h: pt.TestHelper,
    disk: _TestPairDisk,
    which: USize = 0,
    offset: USize = USize.max_value(),
    point: String = "")
  =>
    _h = h
    _disk = disk
    _which = which
    _offset = offset
    trace = _LedgerTrace(point, which)

  fun ref fail_unlock(): Bool => trace.fail_unlock()

  fun ref fail(point: String): Bool =>
    if point == "recover-close" then
      try
        _WorkerLocks(_h, _disk.dir, false, true, "pair.lock")?
        _h.assert_eq[I32](-1, inputs(closes)?.fd.fd())
      else _h.fail("missing input or lock at close")
      end
      closes = closes + 1
    elseif point == "recover-open" then
      _h.assert_eq[USize](inputs.size(), closes)
    end
    trace.fail(point)

  fun ref after(point: String) => trace.after(point)

  fun ref worker_input(fd: _OwnedFD, source: _ImageInput): _ImageInput =>
    let i = _TestRecoveryInput(fd, source)
    if inputs.size() == _which then i.fail_at = _offset end
    inputs.push(i)
    i
