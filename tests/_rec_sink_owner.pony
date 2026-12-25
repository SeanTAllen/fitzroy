interface \nodoc\ tag _RecSinkOwner
  be sink_listened(port: U16)
  be sink_received(conn_id: USize, text: String)
  be sink_closed(conn_id: USize)
  be sink_unused_ok()
  be sink_failed(reason: String)
