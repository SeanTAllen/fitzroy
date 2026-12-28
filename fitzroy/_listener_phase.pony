type _ListenerAdvance is
  (_WorkerRecord | _WorkerPending | _CoordCredit | String)

type _ListenerReply is
  (_WorkerPending | _CoordCredit | _StepProgress | _CoordCommitted | String)

type _ListenerPhase is
  ( _WorkerAvailable | _WorkerAwaitCredit | _ListenerVote | _ListenerWriting
  | _ListenerPrepared | _WorkerAwaitConfirmation | _WorkerFinishing
  | _CoordDrained | _StepDone | String | _LedgerClosed )

class val _ListenerVote
  let ready: _OutputReady
  let request: _CoordPrepare
  let pause: _DriverPause

  new val create(a: _WorkerAvailable, r: _CoordPrepare, p: _DriverPause) =>
    ready = a.ready
    request = r
    pause = p

class _ListenerWriting
  let turn: _OutputTurn
  let pause: _DriverPause
  let job: _PreparingPair

  new create(t: _OutputTurn, p: _DriverPause, j: _PreparingPair) =>
    turn = t
    pause = p
    job = j

class _ListenerPrepared
  let turn: _OutputTurn
  let pause: _DriverPause
  let prepared: _PreparedPair

  new create(w: _ListenerWriting, p: _PreparedPair) =>
    turn = w.turn
    pause = w.pause
    prepared = p
