use net = "net"
use time = "time"

class _PairConnectorOwner
  let _host: _PairConnectorHost
  let _name: String
  var _input: (_Uninitialized | _Listening | _Running) = _Uninitialized
  embed _pulse: _PairPulse
  embed turns: _PairTurns[_ToListener, _ToConnector]
  let _entries: USize
  let _bytes: USize
  var _resource: _ConnectorResource
  var _target: (_InputTarget | None) = None
  var _turn: (_InputTurn | None) = None
  var _task: (_ConnectorTask | None) = None
  var _failure: (String | None) = None
  var _confirmed: (U64 | None) = None
  var _peer_done: Bool = false
  var _finished: Bool = false

  new create(
    host: _PairConnectorHost,
    watch: _Watch,
    store: _VerifiedPairStore,
    entries: USize = 64,
    bytes: USize = 262_144)
  =>
    _host = host
    _name = store.spec.endpoints.source
    _pulse = _PairPulse(host)
    turns =
      _PairTurns[_ToListener, _ToConnector](
        _pulse, watch, _PairConnectorCodec)
    _resource = store
    _entries = entries
    _bytes = bytes

  fun status(): _StatusPhase =>
    if _finished or (_failure isnt None) then return _Finished end
    match _resource
    | let worker: _PairConnector box => worker.status(_input is _Running)
    else _Uninitialized
    end

  fun key_counts(): (Array[USize] val | _CountsUnavailable) =>
    if status() is _Finished then return _CountsUnavailable end
    match _resource
    | let worker: _PairConnector box => worker.key_counts()
    else _CountsUnavailable
    end

  fun ref start() =>
    if _finished then return end
    turns.await_peer()
    _events()

  fun ref receive(data: Array[U8] iso): net.ReadAction =>
    let action = turns.receive(consume data)
    _events()
    action

  fun ref accepted(id: USize) => turns.accepted(id)

  fun ref sent_id(id: USize) =>
    turns.sent_id(id)
    _events()

  fun ref writable() =>
    turns.writable()
    _events()

  fun ref expired(timer: time.Timer tag, fired: Bool) =>
    turns.expired(timer, fired)
    _events()

  fun ref closed() =>
    turns.closed()
    _events()

  fun ref fail(reason: String) =>
    turns.fail(reason)
    _events()

  // An incoming message can produce an inline close or write failure.
  // Consume that event before returning to the socket.
  fun ref _events() =>
    if _finished then return end
    match turns.rejection()
    | let reason: String => _stop(reason)
    end
    while not _peer_done do
      match \exhaustive\ turns.take()
      | None => break
      | let event: _PairIncoming[_ToConnector] =>
        if _failure is None then _incoming(event.message) end
      | _PairClosed =>
        _peer_done = true
        if _confirmed is None then _stop("peer / missing drain") end
      | let err: String =>
        _peer_done = true
        _stop(err)
      end
    end
    if _peer_done and (_target is None) then _complete() end

  fun ref _incoming(msg: _ToConnector) =>
    match (_resource, msg)
    | (let store: _VerifiedPairStore, let summary: _PairSummary) =>
      match \exhaustive\ store.reserve(summary)
      | let r: _ReservedPair =>
        _resource = r
        _pulse.current = _CoordBusy(r.installed.epoch, 0)
        turns.control(r.message)
      | let err: String => _fail(err)
      end
    | (let r: _ReservedPair, let ready: _PairReady) =>
      if not r.message.matches(ready.accepted) then
        _fail("checkpoint / adoption mismatch")
        return
      end
      match \exhaustive\ r.confirm(ready)
      | let a: _ConfirmedPair =>
        match \exhaustive\ a.activate(_entries, _bytes)
        | let job: _ActivatingPair =>
          _resource = job
          _schedule(_ActivateConnector)
        | let err: String => _fail(err)
        end
      | let err: String => _fail(err)
      end
    | (let w: _WaitingConnector, let reply: _PairReconciled) =>
      if not w.message.proposal.matches(reply.proposal) then
        _fail("checkpoint / reconciliation mismatch")
        return
      end
      match \exhaustive\ w.accept(reply)
      | let active: _ReconciledConnector =>
        try
          let worker = _PairConnector(active)?
          _resource = worker
          _target = _host.open(_grant(worker.saved()))
        else
          active.dispose()
          _fail("checkpoint / connector handoff failed")
        end
      | let err: String => _fail(err)
      end
    | (let worker: _PairConnector, let c: _CoordCredit) =>
      let progress = worker.credit(c)
      match progress
      | let err: String => _fail(err)
      else
        _pulse.current = _CoordBusy(c.epoch, c.sequence)
        _dispatch(progress)
      end
    | (let worker: _PairConnector, let p: _CoordPrepared) =>
      _dispatch(worker.prepared(p, _entries, _bytes))
    | (let worker: _PairConnector, let c: _CoordCommitted) =>
      match \exhaustive\ worker.committed(c)
      | let n: U64 => _notify(n, true)
      | let err: String => _fail(err)
      end
    | (let worker: _PairConnector, let d: _CoordDrained) =>
      match \exhaustive\ worker.drained(d)
      | let msg': _CoordConfirm =>
        _confirmed = msg'.count
        turns.terminal(msg')
      | let err: String => _fail(err)
      end
    else _fail("peer / unexpected connector message")
    end

  fun ref _schedule(work: _ConnectorWork) =>
    let task = _ConnectorTask(work)
    _task = task
    _host.schedule(task)

  fun ref advance(task: _ConnectorTask) =>
    if _task isnt task then return end
    _task = None
    match (_resource, task.work)
    | (let job: _ActivatingPair, _ActivateConnector) => _activate(job)
    | (let w: _PairConnector, _ResumeConnector) => _dispatch(w.resume())
    | (let w: _PairConnector, _PublishConnector) => _dispatch(w.step())
    else _Unreachable()
    end
    _events()

  fun ref _activate(job: _ActivatingPair) =>
    match \exhaustive\ job.step()
    | _StepProgress => _schedule(_ActivateConnector)
    | let c: _RestoredConnector =>
      match \exhaustive\ c.authorize()
      | let w: _WaitingConnector =>
        _resource = w
        turns.control(w.message)
      | let err: String => _fail(err)
      end
    | let other: _RestoredListener =>
      other.dispose()
      _fail("checkpoint / unexpected listener")
    | let err: String => _fail(err)
    end

  fun ref _grant(n: U64): _InputTurn =>
    let turn = _InputTurn(n)
    _turn = turn
    turn

  fun ref _notify(n: U64, commit: Bool) =>
    match _target
    | let target: _InputTarget =>
      if commit then target.committed(_grant(n))
      else target.completed(_grant(n))
      end
    else _Unreachable()
    end

  fun ref input_listening(source: Any tag): Bool =>
    if not input_active(source) then return false end
    _input = _Listening
    true

  fun ref input_ready(source: Any tag): Bool =>
    if not input_active(source) then return false end
    _input = _Running
    true

  fun source_id(): ((String, Bool) | None) =>
    if (_input isnt _Uninitialized) and (status() isnt _Finished) then
      (_name, true)
    end

  fun input_active(source: Any tag): Bool =>
    (_failure is None) and _current(source)

  fun _current(source: Any tag): Bool =>
    match _target
    | let target: _InputTarget box => target.identity() is source
    else false
    end

  fun ref _take(source: Any tag, turn: _InputTurn): (_PairConnector | None) =>
    if _current(source) and (_turn is turn) then
      _turn = None
      match _resource
      | let w: _PairConnector => return w
      else _Unreachable()
      end
    end

  fun ref record(source: Any tag, turn: _InputTurn, payload: _Bytes) =>
    match _take(source, turn)
    | let w: _PairConnector =>
      _dispatch(w.start(payload))
      _events()
    end

  fun ref checkpoint(source: Any tag, turn: _InputTurn) =>
    match _take(source, turn)
    | let w: _PairConnector =>
      _dispatch(w.prepare())
      _events()
    end

  fun ref settled(source: Any tag, result: (_InputTurn | String)) =>
    if not _current(source) then return end
    _target = None
    let last = _turn = None
    if _failure is None then
      match (_resource, result)
      | (_, let err: String) => _fail(err)
      | (let w: _PairConnector, let turn: _InputTurn)
        if (turn is last) and (turn.position == w.saved()) =>
        _dispatch(w.finish())
      else _fail("input / unexpected settlement")
      end
    end
    _events()

  fun ref _dispatch(
    action: (_ConnectorAdvance | _StepProgress | _CoordPrepare
      | _CoordCommit | _CoordEnd))
  =>
    match \exhaustive\ action
    | let err: String => _fail(err)
    | _WorkerPending => _schedule(_ResumeConnector)
    | _StepProgress => _schedule(_PublishConnector)
    | let idle: _WorkerIdle => _notify(idle.position, false)
    | let chunks: Array[ByteSeq] val => turns.offer(chunks)
    | let msg: (_CoordPrepare | _CoordCommit | _CoordEnd) => turns.control(msg)
    end

  fun ref _fail(reason: String) =>
    _stop(reason)
    if turns.can_reject() then turns.reject(reason)
    else turns.fail(reason)
    end

  fun ref _stop(reason: String) =>
    if _failure isnt None then return end
    _failure = reason
    _task = None
    _turn = None
    match _resource
    | let worker: _PairConnector => _failure = worker.stop(reason)
    end
    match _target
    | let target: _InputTarget => target.cancel()
    end

  fun ref _complete() =>
    _finished = true
    let cleanup: (String | None) =
      match \exhaustive\ _resource
      | let store: _VerifiedPairStore => store.dispose()
      | let a: _ReservedPair => a.dispose()
      | let r: _ActivatingPair => r.dispose()
      | let r: _WaitingConnector => r.dispose()
      | let worker: _PairConnector => worker.dispose()
      end
    _host.finished(_PairOutcome(_confirmed, _failure, cleanup))
