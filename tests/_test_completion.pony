use pt = "pony_test"
use proc = "process"

class \nodoc\ iso _TestCompletion is pt.UnitTest
  fun name(): String => "worker/error-completion"

  fun apply(h: pt.TestHelper) =>
    let pending = _Completion
    let write = proc.ProcessError(proc.WriteError)
    h.assert_true(pending.failed(write) is None)
    h.assert_true(pending.exited(proc.Exited(0)) is write)

    let wait = proc.ProcessError(proc.WaitpidError)
    h.assert_true(_Completion.failed(wait) is wait)
    let ok = proc.Exited(0)
    h.assert_true(_Completion.exited(ok) is ok)
