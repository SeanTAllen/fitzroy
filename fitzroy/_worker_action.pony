type _WorkerAdvance is (_WorkerIdle | _WorkerPending | _WorkerRecord | String)

type _WorkerReply is
  (_WorkerIdle | _WorkerPending | _StepProgress | _WorkerConfirmed | String)

type _WorkerAction is
  ( _WorkerAdvance | _WorkerReply | _WorkerPrepare
  | _WorkerCommit | _WorkerFinish )

class val _WorkerIdle
  let position: U64

  new val create(position': U64) => position = position'

primitive _WorkerPending

class val _WorkerRecord
  let turn: _OutputTurn
  let frame: U64
  let chunks: Array[ByteSeq] val

  new val create(turn': _OutputTurn, frame': U64, chunks': Array[ByteSeq] val)
  =>
    turn = turn'
    frame = frame'
    chunks = chunks'

class val _WorkerPrepare
  let turn: _OutputTurn
  let cp: U64
  let position: U64

  new val create(turn': _OutputTurn, cp': U64, position': U64) =>
    turn = turn'
    cp = cp'
    position = position'

class val _WorkerCommit
  let turn: _OutputTurn
  let decision: _LiveCommit

  new val create(turn': _OutputTurn, decision': _LiveCommit) =>
    turn = turn'
    decision = decision'

class val _WorkerConfirmed
  let terminal: Bool
  let cp: U64
  let position: U64

  new val create(receipt: _LedgerReceipt) =>
    terminal = receipt.terminal()
    cp = receipt.cp_id
    position = receipt.position

class val _WorkerFinish
  let turn: _OutputTurn
  let position: U64

  new val create(turn': _OutputTurn, position': U64) =>
    turn = turn'
    position = position'
