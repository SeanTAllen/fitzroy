use m = "msgpack"
use time = "time"

interface box _TimerHost
  fun owner(): _Watch
  fun timers(): time.Timers

interface val _LinkCodec[C: Any val, M: Any val]
  fun limit(): USize
  fun encode(control: C): Array[ByteSeq] val ?
  fun decode(data: _Bytes, reader: m.ZeroCopyReader): M ?
  fun allow_pipelined(message: M): Bool

interface ref _Peer[M: Any val]
  fun readable(): Bool
  fun defer_drain(): Bool
  fun ref received(message: M, bytes: _Bytes) ?
  fun ref fail(reason: String)
  fun ref sent()
