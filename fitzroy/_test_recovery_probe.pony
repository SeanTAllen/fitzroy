use files = "files"
use pt = "pony_test"

class \nodoc\ _TestRecoveryProbe is (_LedgerOps & _RecoveryObserver)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  embed trace: _LedgerTrace
  var input: (_TestRecoveryInput | None) = None
  var closes: USize = 0
  var early: Bool = false
  var fail_header: Bool = false

  new create(h: pt.TestHelper, dir: files.FilePath, point: String = "") =>
    _h = h
    _dir = dir
    trace = _LedgerTrace(point)

  fun ref fail_unlock(): Bool => trace.fail_unlock()

  fun ref fail(point: String): Bool =>
    if point == "recover-close" then
      try _WorkerLocks(_h, _dir, false, true)?
      else _h.fail("lock probe failed at " + point)
      end
      closes = closes + 1
      match input
      | let i: _TestRecoveryInput =>
        if i.fd.fd() != -1 then early = true end
      else early = true
      end
    end
    trace.fail(point)

  fun ref after(point: String) =>
    if (point == "recover-clean") or (point == "recover-sync") or
      point.at("reserve-")
    then
      if (input isnt None) and (closes != 1) then early = true end
    end
    trace.after(point)

  fun ref worker_input(fd: _OwnedFD, source: _ImageInput): _ImageInput =>
    let i = _TestRecoveryInput(fd, source)
    if fail_header then i.fail_at = 0 end
    input = i
    i

class \nodoc\ _TestRecoveryInput is _ImageInput
  let fd: _OwnedFD
  let _source: _ImageInput
  embed offsets: Array[USize] = Array[USize]
  var reads: USize = 0
  var bytes: USize = 0
  var fail_at: USize = USize.max_value()
  var hit: Bool = false

  new create(fd': _OwnedFD, source: _ImageInput) =>
    fd = fd'
    _source = source

  fun errno(): files.FileErrNo =>
    if hit then files.FileError else _source.errno() end

  fun ref read(len: USize): Array[U8] iso^ =>
    offsets.push(bytes)
    reads = reads + 1
    if bytes == fail_at then
      hit = true
      return recover Array[U8] end
    end
    let part = _source.read(len)
    bytes = bytes + part.size()
    consume part
