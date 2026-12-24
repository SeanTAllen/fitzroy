use files = "files"
use pt = "pony_test"
use proc = "process"
use time = "time"

class \nodoc\ iso _TestExecFailure is pt.UnitTest
  var _dir: (files.FilePath | None) = None

  fun name(): String => "integration/worker/exec-failure"

  fun ref apply(h: pt.TestHelper) ? =>
    let dir = files.FilePath.mkdtemp(files.FileAuth(h.env.root), "exec-")?
    _dir = dir
    let path = dir.join("empty")?
    files.File(path).dispose()
    let deadline = time.Nanos.from_seconds(5)
    h.long_test(time.Nanos.from_seconds(15))
    let report: _Report =
      {(actual, out, err, status) =>
        match actual
        | let e: proc.ProcessError =>
          h.assert_true(e.error_type is proc.ExecveError, e.string())
        else h.fail(_Label(actual))
        end
        h.assert_true((out == "") and (err == ""), status.string())
        h.complete(true)
      }
    let worker = _Worker(h.env, path, ["bad"], deadline, deadline, report)
    h.dispose_when_done(worker)

  fun ref tear_down(h: pt.TestHelper) =>
    match _dir
    | let dir: files.FilePath => h.assert_true(dir.remove())
    end
