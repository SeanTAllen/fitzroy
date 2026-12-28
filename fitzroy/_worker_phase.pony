type _WorkerPhase is
  ( _WorkerAwaitReady | _WorkerAvailable | _WorkerAwaitCredit | _WorkerAwaitVote
  | _WorkerPublication | _WorkerAwaitConfirmation | _WorkerFinishing
  | _WorkerFailed | _LedgerClosed )

primitive _WorkerAwaitReady
primitive _WorkerFinishing
primitive _WorkerFailed

class val _WorkerAvailable
  let ready: _OutputReady
  let turn: _OutputTurn

  new val create(ready': _OutputReady, turn': _OutputTurn) =>
    ready = ready'
    turn = turn'

class val _WorkerAwaitCredit
  let spent: _WorkerAvailable

  new val create(spent': _WorkerAvailable) => spent = spent'

class val _WorkerAwaitVote
  let ready: _OutputReady
  let pause: _DriverPause

  new val create(ready': _OutputReady, pause': _DriverPause) =>
    ready = ready'
    pause = pause'

class val _WorkerAwaitConfirmation
  let pause: _DriverPause
  let vote: _OutputPrepared

  new val create(pause': _DriverPause, vote': _OutputPrepared) =>
    pause = pause'
    vote = vote'

  fun matches(ack: _OutputCommitted, owner: _WorkerDecision, pos: U64): Bool =>
    vote.receipt.matches(ack.receipt) and
      (ack.ready.quota == vote.prior.quota) and
      ack.ready.matches(owner, vote.receipt, pos)
