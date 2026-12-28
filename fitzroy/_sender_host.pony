interface _SenderHost
  fun ref announce() ?
  fun ref attach(fd: U32)
  fun ref close_listener()
  fun ref setup(): _Startup
  fun ref stop(reason: String)
  fun ref begin_input()
  fun ref report(result: (_InputTurn | String))
