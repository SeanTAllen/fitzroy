interface _PairListenerHost
  fun ref socket(): _ReceiverSocket
  fun ref open(decision: _WorkerDecision): (_OutputTarget | String)
  fun ref schedule(task: _ListenerTask)
  fun ref finished(result: _ReplayResult)

class _ListenerRestore
  let job: _ActivatingPair
  let auth: _PairAuthorization

  new create(job': _ActivatingPair, auth': _PairAuthorization) =>
    job = job'
    auth = auth'

type _ListenerResource is
  ( _VerifiedPairStore
  | _AdoptedPair
  | _ListenerRestore
  | _ReconcilingListener
  | _PairListener )

primitive _ActivateListener
primitive _ResumeListener
primitive _PublishListener

type _ListenerWork is (_ActivateListener | _ResumeListener | _PublishListener)

class val _ListenerTask
  let work: _ListenerWork

  new val create(work': _ListenerWork) => work = work'

type _ListenerCommand is
  (_WorkerRecord | _WorkerPrepare | _WorkerCommit | _WorkerFinish)

type _ListenerAction is
  ( _ListenerAdvance
  | _ListenerReply
  | _WorkerPrepare
  | _WorkerCommit
  | _WorkerFinish
  | _CoordPrepared
  | _CoordDrained )
