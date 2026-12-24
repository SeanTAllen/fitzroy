use files = "files"
use pt = "pony_test"
use proc = "process"
use time = "time"

actor \nodoc\ Main is pt.TestList
  new create(env: Env) => pt.PonyTest(env, this)
  new make() => None

  fun tag tests(test: pt.PonyTest) =>
    test(_TestTranscript)
    test(_TestCompletion)
    test(_TestExecFailure)
    test(_TestWorker("read-error", _BadExit))
    test(_TestWorker("watchdog", _EarlyExit))
    test(_TestWorker("short", _Mismatch))
    test(_TestWorker("short-err", _Mismatch))
    test(_TestWorker("echo", _Success))
    test(_TestWorker("missing", _Missing))
    test(_TestWorker("early", _EarlyExit))
    test(_TestWorker("signal", _BadExit))
    test(_TestWorker("fail", _BadExit))
    test(_TestWorker("stderr", _Mismatch))
    test(_TestWorker("extra", _Mismatch))
    test(_TestWorker("overflow", _Overflow))
    test(_TestWorker("stderr-overflow", _Overflow))
    test(_TestWorker("hang", _RunTimeout))
    test(_TestWorker("silent", _StartupTimeout))

class \nodoc\ iso _TestTranscript is pt.UnitTest
  fun name(): String => "transcript/fragmented-ready-and-limit"

  fun apply(h: pt.TestHelper) =>
    let out = _Transcript(6)
    out.append("rea")
    h.assert_false(out.starts_with("ready\n"))
    out.append("dy\n")
    h.assert_true(out.starts_with("ready\n"))
    h.assert_false(out.overflow())
    out.append("x")
    h.assert_true(out.overflow())
    h.assert_eq[String]("ready\n", out.string())

class \nodoc\ iso _TestWorker is pt.UnitTest
  let _mode: String
  let _expected: _Outcome

  new iso create(mode: String, expected: _Outcome) =>
    _mode = mode
    _expected = expected

  fun name(): String => "integration/worker/" + _mode

  fun apply(h: pt.TestHelper) ? =>
    let runner = h.env.args(0)?
    let file =
      if _mode == "missing" then files.Path.join(runner, "absent")
      else files.Path.join(files.Path.dir(runner), "fixture")
      end
    let path = files.FilePath(files.FileAuth(h.env.root), file)
    let expected = _expected
    let mode = _mode
    let startup =
      if mode == "silent" then time.Nanos.from_millis(200)
      elseif mode == "hang" then time.Nanos.from_seconds(30)
      else time.Nanos.from_seconds(10)
      end
    let timeout =
      if _mode == "hang" then time.Nanos.from_millis(200)
      else time.Nanos.from_seconds(5)
      end
    h.long_test(time.Nanos.from_seconds(25))
    let report: _Report =
      {(actual, out, err, status) =>
        h.assert_true(
          expected is actual,
          mode + " expected " + _Label(expected) + ", got " +
            _Label(actual) + " " + status.string() + " stdout bytes " +
            out.size().string() + " stderr bytes " + err.size().string())
        _CheckFixture(h, mode, status, out, err)
        h.complete(true)
      }
    let worker = _Worker(h.env, path, mode, startup, timeout, report)
    h.dispose_when_done(worker)

primitive \nodoc\ _Label
  fun apply(result: _Outcome): String =>
    match \exhaustive\ result
    | _Success => "success"
    | _Missing => "missing executable"
    | _EarlyExit => "exit before readiness"
    | _BadExit => "failure after readiness"
    | _Mismatch => "unexpected output"
    | _Overflow => "output limit exceeded"
    | _StartupTimeout => "startup timeout"
    | _RunTimeout => "timeout after readiness"
    | let err: proc.ProcessError =>
      if err.error_type is proc.WaitpidError then "child cleanup unverified"
      else err.string()
      end
    end

primitive \nodoc\ _CheckFixture
  fun apply(
    h: pt.TestHelper,
    mode: String,
    status: _Status,
    out: String,
    err: String)
  =>
    match mode
    | "signal" | "hang" | "silent" =>
      match status
      | let signal: proc.Signaled => h.assert_true(signal.signal() > 0)
      else h.fail(status.string())
      end
    | "missing" =>
      match status
      | let e: proc.ProcessError =>
        h.assert_true(e.error_type is proc.ExecutableNotFound)
      else h.fail(status.string())
      end
    else
      match status
      | let exit: proc.Exited =>
        let code: I32 =
          match mode
          | "watchdog" => 3
          | "read-error" => 4
          | "fail" => 7
          else 0
          end
        h.assert_eq[I32](code, exit.exit_code())
      else h.fail(status.string())
      end
    end

    let echo = "ready\nhello\n"
    let drained = "drained\n"
    (let stdout, let stderr) =
      match mode
      | "early" | "silent" | "missing" | "watchdog" => ("", "")
      | "hang" => ("ready\n", "")
      | "read-error" => (echo, "")
      | "short" => ("ready\nhello", drained)
      | "short-err" => (echo, "drained")
      | "extra" => (echo + "extra\n", drained)
      | "stderr" => (echo, drained + "extra\n")
      | "overflow" => (echo + "A".repeat_str(4096 - echo.size()), drained)
      | "stderr-overflow" =>
        (echo, drained + "A".repeat_str(4096 - drained.size()))
      else (echo, drained)
      end
    _stream(h, "stdout", stdout, out)
    _stream(h, "stderr", stderr, err)

  fun _stream(
    h: pt.TestHelper,
    name: String,
    expected: String,
    actual: String)
  =>
    if expected == actual then return end
    var offset: USize = 0
    try
      while expected(offset)? == actual(offset)? do offset = offset + 1 end
    end
    h.fail(
      name + " differs at byte " + offset.string() + ", expected " +
        expected.size().string() + " bytes, got " + actual.size().string())
