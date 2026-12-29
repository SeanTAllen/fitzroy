interface tag _ReceiverOwner
  be listened(port: U16)
  be failed(reason: String)
  be receiver_ready()
  be received(bytes: String)
  be receiver_closed()
