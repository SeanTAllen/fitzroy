use proc = "process"

class \nodoc\ _Completion
  """
  A wait failure replaces the exit callback. Other errors precede it.
  """
  var _error: (proc.ProcessError | None) = None

  fun ref failed(err: proc.ProcessError): (proc.ProcessError | None) =>
    if err.error_type is proc.WaitpidError then return err end
    _error = err
    None

  fun exited(status: proc.ProcessExitStatus): _Status =>
    match \exhaustive\ _error
    | let err: proc.ProcessError => err
    | None => status
    end
