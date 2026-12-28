type _ConnectorProgress is (_WorkerIdle | _WorkerPending | String)

type _ConnectorAdvance is (_ConnectorProgress | Array[ByteSeq] val)

type _ConnectorPhase is
  ( _ConnectorAvailable | _ConnectorAwaitCredit | _ConnectorAwaitPrepared
  | _ConnectorDeciding | _ConnectorAwaitCommitted | _CoordEnd | _StepDone
  | String | _LedgerClosed )

primitive _ConnectorAvailable
primitive _ConnectorAwaitCredit

class val _ConnectorAwaitPrepared
  let request: _CoordPrepare
  let pause: _DriverPause

  new val create(r: _CoordPrepare, p: _DriverPause) =>
    request = r
    pause = p

class _ConnectorDeciding
  let job: _DecidingPair
  let pause: _DriverPause

  new create(j: _DecidingPair, p: _DriverPause) =>
    job = j
    pause = p

class val _ConnectorAwaitCommitted
  let decision: _DecidedPair
  let pause: _DriverPause

  new val create(d: _DecidedPair, p: _DriverPause) =>
    decision = d
    pause = p
