interface \nodoc\ tag _RecClientOwner
  be client_resume(run_id: USize, pos: U64, stream_id: String)
  be client_checkpointed(run_id: USize, pos: U64)
  be client_closed(run_id: USize)
  be client_failed(run_id: USize, reason: String)
