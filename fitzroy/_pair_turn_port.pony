interface _PairTurnPort
  fun ref socket(): _ReceiverSocket
  fun heartbeat(): _CoordBusy
  fun valid(busy: _CoordBusy): Bool

class val _PairIncoming[M: Any val]
  let message: M
  let body: _Bytes

  new val create(message': M, body': _Bytes) =>
    message = message'
    body = body'

primitive _PairClosed
primitive _PairStarting
primitive _PairLocal
primitive _PairHeartbeat
primitive _PairWriting
primitive _PairRemote
primitive _PairTerminal
primitive _PairConfirming
primitive _PairClosing
primitive _PairStopped

type _PairWrite is (_PairWriting | _PairTerminal)

class val _PairQueued
  let chunks: Array[ByteSeq] val
  let next: _PairWrite

  new val create(chunks': Array[ByteSeq] val, next': _PairWrite) =>
    chunks = chunks'
    next = next'

type _PairTurnPhase[M: Any val] is
  ( _PairStarting
  | _PairLocal
  | _PairHeartbeat
  | _PairQueued
  | _PairWrite
  | _PairRemote
  | _PairIncoming[M]
  | _PairConfirming
  | _PairClosing
  | _PairStopped )

type _PairEvent[M: Any val] is (_PairIncoming[M] | _PairClosed | String)
