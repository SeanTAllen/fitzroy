interface \nodoc\ tag _RecProcOwner
  be proc_listening(run_id: USize, port: U16)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
