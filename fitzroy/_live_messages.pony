class val _ReceiverData
  let request: _LedgerRequest
  let sequence: U64
  let frame: U64
  let ordinal: U64
  let body: _Bytes

  new val create(
    request': _LedgerRequest,
    sequence': U64,
    frame': U64,
    ordinal': U64,
    body': _Bytes)
  =>
    request = request'
    sequence = sequence'
    frame = frame'
    ordinal = ordinal'
    body = body'

class val _ReceiverCredit
  let request: _LedgerRequest
  let sequence: U64

  new val create(request': _LedgerRequest, sequence': U64) =>
    request = request'
    sequence = sequence'

class val _ReceiverPrepare
  let request: _LedgerRequest
  let receipt: _LedgerReceipt

  new val create(request': _LedgerRequest, receipt': _LedgerReceipt) =>
    request = request'
    receipt = receipt'

class val _ReceiverYes
  let request: _LedgerRequest
  let receipt: _LedgerReceipt

  new val create(request': _LedgerRequest, receipt': _LedgerReceipt) =>
    request = request'
    receipt = receipt'

class val _ReceiverCommitted
  let request: _LedgerRequest
  let receipt: _LedgerReceipt

  new val create(request': _LedgerRequest, receipt': _LedgerReceipt) =>
    request = request'
    receipt = receipt'

class val _ReceiverEnd
  let head: (_LedgerReceipt | None)

  new val create(head': (_LedgerReceipt | None)) => head = head'

class val _ReceiverDrained
  let head: (_LedgerReceipt | None)

  new val create(head': (_LedgerReceipt | None)) => head = head'

class val _ReceiverConfirm
  let head: (_LedgerReceipt | None)

  new val create(head': (_LedgerReceipt | None)) => head = head'

type _LiveRequest is
  ( _ReceiverData
  | _ReceiverPrepare
  | _LiveCommit
  | _ReceiverEnd
  | _ReceiverConfirm )

type _LiveReply is
  ( _ReceiverCredit
  | _ReceiverYes
  | _ReceiverCommitted
  | _ReceiverDrained
  | _ReceiverReject )
