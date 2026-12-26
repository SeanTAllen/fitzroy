use files = "files"
use pt = "pony_test"
use proc = "process"
use time = "time"

class \nodoc\ iso _TestStartup is pt.UnitTest
  let _program: String
  let _case: String
  let _args: Array[String] val
  let _message: String

  new iso create(program: String, arg: String, message: String) =>
    _program = program
    _case = arg
    _args = [arg]
    _message = message

  new iso with_args(
    program: String,
    case_name: String,
    args: Array[String] val,
    message: String)
  =>
    _program = program
    _case = case_name
    _args = args
    _message = message

  fun name(): String => "integration/startup/" + _program + "/" + _case

  fun apply(h: pt.TestHelper) ? =>
    let bin = files.Path.dir(h.env.args(0)?)
    let path =
      files.FilePath(files.FileAuth(h.env.root), files.Path.join(bin, _program))
    // A parser regression must never run a worker in a shared directory.
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-cli-")?
    let expected = _message
    let delay = time.Nanos.from_seconds(5)
    h.long_test(time.Nanos.from_seconds(15))
    let report: _Report =
      {(result, out, err, status) =>
        h.assert_true(result is _EarlyExit)
        match status
        | let exit: proc.Exited => h.assert_eq[I32](1, exit.exit_code())
        else h.fail(status.string())
        end
        _CheckStream(h, "stdout", "", out)
        _CheckStream(h, "stderr", expected, err)
        try h.assert_false(files.FilePath.from(dir, "lock")?.exists())
        else h.fail("cannot check directory lock")
        end
        h.assert_true(dir.remove())
        h.complete(true)
      }
    let worker =
      _Worker(h.env, path, _args, delay, delay, report where dir = dir)
    h.dispose_when_done(worker)
