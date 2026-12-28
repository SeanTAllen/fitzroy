use files = "files"
use pt = "pony_test"

class \nodoc\ _TestPublishProbe is (_LedgerOps & _AttemptObserver)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _fault: String
  var _fd: (_OwnedFD | None) = None
  var limits: (Array[ISize] val | None) = None
  var writer: (_ScriptedRawWriter | None) = None
  var hit: Bool = false
  var closes: USize = 0
  embed done: Array[String] = Array[String]

  new create(h: pt.TestHelper, dir: files.FilePath, fault: String = "") =>
    _h = h
    _dir = dir
    _fault = fault

  fun ref attempt_writer(fd: _OwnedFD): (_RawWriter | None) =>
    _fd = fd
    match limits
    | let script: Array[ISize] val =>
      let w = _ScriptedRawWriter(fd, script)
      writer = w
      w
    end

  fun ref fail_unlock(): Bool => false

  fun ref fail(point: String): Bool =>
    if point == "publish-close" then
      closes = closes + 1
      try
        _h.assert_eq[I32](-1, (_fd as _OwnedFD).fd())
        _WorkerLocks(_h, _dir, false, true)?
      else _h.fail("missing descriptor or lock at close")
      end
    end
    if point == ("publish-" + _fault) then
      hit = true
      return true
    end
    false

  fun ref after(point: String) =>
    if not point.at("publish-") then return end
    done.push(point.substring(8))
    if (_fault == "invalid") and (point == "publish-flush") then
      try
        (_fd as _OwnedFD).dispose()
        hit = true
      else _h.fail("missing descriptor at flush")
      end
    end
