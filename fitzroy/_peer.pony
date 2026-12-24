interface ref _Peer
  fun readable(): Bool
  fun ref received(message: _Message, bytes: _Bytes) ?
  fun ref fail(reason: String)
  fun ref sent()
