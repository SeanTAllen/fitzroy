use net = "net"

interface _PairLaunchHost
  fun ref setup(): _Startup
  fun ref arm()
  fun ref cancel(child: net.TCPConnectionActor)
  fun ref schedule()
  fun ref bind()
  fun ref listening(port: U16)
  fun ref close_listener()
  fun ref dial(store: _VerifiedPairStore iso): net.TCPConnectionActor
  fun ref accept(fd: U32, store: _VerifiedPairStore iso): net.TCPConnectionActor
  fun ref report(result: _ReplayResult)

interface tag _PairObserver
  be peer_listening(port: U16)
  be sender_listening(port: U16)
  be sender_ready()
  be worker_finished(role: _CoordRole, result: _ReplayResult)
