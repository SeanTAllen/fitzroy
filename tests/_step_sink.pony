interface \nodoc\ tag _StepSink
  be step_done(
    tag_name: String,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)

  be step_ready(tag_name: String, line: String)
