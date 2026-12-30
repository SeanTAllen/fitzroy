use net = "net"
use time = "time"

class _PairListenerOwner
  let _host: _PairListenerHost
  embed _pulse: _PairPulse
  embed turns: _PairTurns[_ToConnector, _ListenerMessage]
  let _entries: USize
  let _bytes: USize
  var _resource: _ListenerResource
  var _target: (_OutputTarget | None) = None
  var _task: (_ListenerTask | None) = None
  var _failure: (String | None) = None
  var _confirmed: (U64 | None) = None
  var _peer_done: Bool = false
  var _finished: Bool = false

  new create(
    host: _PairListenerHost,
    watch: _Watch,
    store: _VerifiedPairStore,
    entries: USize = 64,
    bytes: USize = 262_144)
  =>
    _host = host
    _pulse = _PairPulse(host)
    turns =
      _PairTurns[_ToConnector, _ListenerMessage](
        _pulse, watch, _PairListenerCodec)
    _resource = store
    _entries = entries
    _bytes = bytes

  fun source_id(): None => None

  fun status(): _StatusPhase =>
    if _finished or (_failure isnt None) then return _Finished end
    match _resource
    | let worker: _PairListener box => worker.status()
    else _Uninitialized
    end

  fun key_counts(): (Array[USize] val | _CountsUnavailable) =>
    if status() is _Finished then return _CountsUnavailable end
    match _resource
    | let worker: _PairListener box => worker.key_counts()
    else _CountsUnavailable
    end

  fun ref start() =>
    if _finished then return end
    turns.begin_local()
    match _resource
    | let store: _VerifiedPairStore =>
      match \exhaustive\ store.summary()
      | let summary: _PairSummary => turns.control(summary)
      | let err: String => _fail(err)
      end
    end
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
      | let event: _PairIncoming[_ListenerMessage] =>
        if _failure is None then _incoming(event) end
      | _PairClosed =>
        _peer_done = true
        if _confirmed is None then _stop("peer / missing confirmation") end
      | let err: String =>
        _peer_done = true
        _stop(err)
      end
    end
    if _peer_done and (_target is None) then _complete() end

  fun ref _incoming(event: _PairIncoming[_ListenerMessage]) =>
    match (_resource, event.message)
    | (let s: _VerifiedPairStore, let msg: _PairProposal) =>
      match \exhaustive\ s.adopt(msg)
      | let a: _AdoptedPair =>
        _resource = a
        _pulse.current = _CoordBusy(a.installed.epoch, 0)
        turns.control(a.ready)
      | let err: String => _fail(err)
      end
    | (let a: _AdoptedPair, let auth: _PairAuthorization) =>
      if not a.ready.accepted.matches(auth.proposal) then
        _fail("checkpoint / authorization mismatch")
        return
      end
      match \exhaustive\ a.activate(_entries, _bytes)
      | let job: _ActivatingPair =>
        _resource = _ListenerRestore(job, auth)
        _schedule(_ActivateListener)
      | let err: String => _fail(err)
      end
    | (let worker: _PairListener, _CoordData) =>
      _dispatch(worker.transfer(event.body))
    | (let worker: _PairListener, let p: _CoordPrepare) =>
      _dispatch(worker.prepare(p))
    | (let worker: _PairListener, let c: _CoordCommit) =>
      _dispatch(worker.commit(c))
    | (let worker: _PairListener, let e: _CoordEnd) =>
      _dispatch(worker.finish(e))
    | (let worker: _PairListener, let confirm: _CoordConfirm) =>
      match \exhaustive\ worker.confirm(confirm)
      | _StepDone =>
        _confirmed = confirm.count
        turns.finish()
      | let err: String => _fail(err)
      end
    else _fail("peer / unexpected listener message")
    end

  fun ref _schedule(work: _ListenerWork) =>
    let task = _ListenerTask(work)
    _task = task
    _host.schedule(task)

  fun ref advance(task: _ListenerTask) =>
    if _task isnt task then return end
    _task = None
    match (_resource, task.work)
    | (let restore: _ListenerRestore, _ActivateListener) => _activate(restore)
    | (let worker: _PairListener, _ResumeListener) => _dispatch(worker.resume())
    | (let worker: _PairListener, _PublishListener) => _dispatch(worker.step())
    else _Unreachable()
    end
    _events()

  fun ref _activate(restore: _ListenerRestore) =>
    match \exhaustive\ restore.job.step()
    | _StepProgress => _schedule(_ActivateListener)
    | let listener: _RestoredListener =>
      match \exhaustive\ listener.reconcile(restore.auth)
      | let r: _ReconcilingListener =>
        _resource = r
        match \exhaustive\ _host.open(r.decision)
        | let target: _OutputTarget => _target = target
        | let err: String => _fail(err)
        end
      | let err: String => _fail(err)
      end
    | let other: _RestoredConnector =>
      other.dispose()
      _fail("checkpoint / unexpected connector")
    | let err: String => _fail(err)
    end

  fun _current(client: Any tag): Bool =>
    match _target
    | let target: _OutputTarget box => target.identity() is client
    else false
    end

  fun ref output(client: Any tag, turn: _OutputTurn) =>
    if (_failure isnt None) or (not _current(client)) then return end
    match _resource
    | let r: _ReconcilingListener =>
      match \exhaustive\ r.output(turn)
      | let active: _ReconciledListener =>
        try
          _resource = _PairListener(active)?
          turns.control(active.reply)
        else
          active.dispose()
          _fail("checkpoint / listener handoff failed")
        end
      | let err: String => _fail(err)
      end
    | let worker: _PairListener =>
      _dispatch(worker.output(turn, _entries, _bytes))
    else _Unreachable()
    end
    _events()

  fun ref settled(client: Any tag, result: _OutputResult) =>
    if not _current(client) then return end
    _target = None
    if _failure is None then
      match _resource
      | let worker: _PairListener => _dispatch(worker.settled(result))
      else _fail(_OutputError(result))
      end
    end
    _events()

  fun ref _dispatch(action: _ListenerAction) =>
    match \exhaustive\ action
    | let err: String => _fail(err)
    | _WorkerPending => _schedule(_ResumeListener)
    | _StepProgress => _schedule(_PublishListener)
    | let c: _CoordCredit =>
      // An early BUSY can name this credit before sent_id arrives.
      _pulse.current = _CoordBusy(c.epoch, c.sequence)
      turns.control(c)
    | let reply: (_CoordPrepared | _CoordCommitted | _CoordDrained) =>
      turns.control(reply)
    | let cmd: _ListenerCommand =>
      match _target
      | let target: _OutputTarget =>
        match \exhaustive\ cmd
        | let r: _WorkerRecord => target.record(r)
        | let p: _WorkerPrepare => target.prepare(p)
        | let k: _WorkerCommit => target.commit(k)
        | let f: _WorkerFinish => target.finish(f)
        end
      else _Unreachable()
      end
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
    match _resource
    | let r: _ReconcilingListener => r.stop()
    | let worker: _PairListener => _failure = worker.stop(reason)
    end
    match _target
    | let target: _OutputTarget => target.cancel()
    end

  // A cancelled client can still have progress in the mailbox. Keep the
  // listener's directory locked until the client and the worker link settle.
  fun ref _complete() =>
    _finished = true
    let cleanup: (String | None) =
      match \exhaustive\ _resource
      | let store: _VerifiedPairStore => store.dispose()
      | let a: _AdoptedPair => a.dispose()
      | let r: _ListenerRestore => r.job.dispose()
      | let r: _ReconcilingListener => r.dispose()
      | let worker: _PairListener => worker.dispose()
      end
    _host.finished(_PairOutcome(_confirmed, _failure, cleanup))
