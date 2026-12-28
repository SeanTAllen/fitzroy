use files = "files"
use pt = "pony_test"

class \nodoc\ _CommandCapture
  let path: files.FilePath
  let fd: _OwnedFD
  let writer: _ScriptedRawWriter
  let out: _ReceiverStdout

  new create(
    root: files.FilePath,
    limits: Array[ISize] val = [],
    closed: Bool = false,
    role: String = "receiver")
    ?
  =>
    path = _ReceiverFixture.path(root, "captured")?
    if path.exists() then error end
    fd = _OpenTestFD(path, true, true) as _OwnedFD
    writer = _ScriptedRawWriter(fd, limits)
    // The capture must stay writable when we simulate a close failure.
    let owner = if closed then _OwnedFD._create(-1) else fd end
    out = _ReceiverStdout(owner, writer, role)

  fun text(): String ? =>
    // File.read(0) reports FileEOF even for a successful empty capture.
    if files.FileInfo(path)?.size == 0 then return "" end
    String.from_array(_ReadAllBytes(path)?)

  fun ref dispose() =>
    fd.dispose()
    path.remove()

class \nodoc\ iso _TestCommandOutput is pt.UnitTest
  fun name(): String => "ledger/command/status"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let line = "listening 127.0.0.1 12\n"
    let ok: String = line + "confirmed\n"
    let failure = "receiver / stdout / write failed"
    _case(h, root, [1; 1; 1], true, ok, None)?
    _case(h, root, [3; 0], false, "lis", failure)?
    _case(h, root, [3; 0], false, "lis", failure, true)?
    _case(h, root, [100; 2; -1], true, line + "co", failure)?
    _case(h, root, [], true, ok, "receiver / stdout / close failed", true)?
    let cap = _CommandCapture(root)?
    try
      let status = _ReceiverStatus(cap.out)
      let e = "receiver / listen failed"
      h.assert_eq[String](e, status.finish(e) as String)
      h.assert_eq[String]("", cap.text()?)
      h.assert_eq[I32](-1, cap.fd.fd())
    else error
    then cap.dispose()
    end

  fun _case(
    h: pt.TestHelper,
    root: files.FilePath,
    limits: Array[ISize] val,
    ready: Bool,
    expected: String,
    problem: (String | None),
    closed: Bool = false)
    ?
  =>
    let cap = _CommandCapture(root, limits, closed)?
    try
      let status = _ReceiverStatus(cap.out)
      h.assert_eq[Bool](ready, status.ready(12))
      if ready then h.assert_eq[String]("listening 127.0.0.1 12\n", cap.text()?)
      end
      let calls = cap.writer.calls
      let result = status.finish(_ReceiverConfirmed)
      if not ready then h.assert_eq[USize](calls, cap.writer.calls) end
      match \exhaustive\ problem
      | None => h.assert_true(result is None)
      | let err: String =>
        match result
        | let reason: String => h.assert_eq[String](err, reason)
        else h.fail("unexpected success, expected " + err)
        end
      end
      h.assert_eq[String](expected, cap.text()?)
      if not closed then h.assert_eq[I32](-1, cap.fd.fd()) end
    else error
    then cap.dispose()
    end
