interface _PairConnectorHost
  fun ref socket(): _ReceiverSocket
  fun ref open(turn: _InputTurn): _InputTarget
  fun ref schedule(task: _ConnectorTask)
  fun ref finished(result: _ReplayResult)

type _ConnectorResource is
  ( _VerifiedPairStore
  | _ReservedPair
  | _ActivatingPair
  | _WaitingConnector
  | _PairConnector )

primitive _ActivateConnector
primitive _ResumeConnector
primitive _PublishConnector

type _ConnectorWork is
  (_ActivateConnector | _ResumeConnector | _PublishConnector)

class val _ConnectorTask
  let work: _ConnectorWork

  new val create(work': _ConnectorWork) => work = work'
