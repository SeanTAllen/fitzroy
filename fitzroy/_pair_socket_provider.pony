interface _PairSocketProvider
  fun ref socket(): _ReceiverSocket

class _PairPulse is _PairTurnPort
  let _host: _PairSocketProvider
  var current: _CoordBusy = _CoordBusy(0, 0)

  new create(host: _PairSocketProvider) => _host = host

  fun ref socket(): _ReceiverSocket => _host.socket()
  fun heartbeat(): _CoordBusy => current

  fun valid(busy: _CoordBusy): Bool =>
    (busy.epoch == current.epoch) and (busy.sequence == current.sequence)
