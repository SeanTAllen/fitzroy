use net = "net"

// After the output client starts, keep the worker lock until that client
// reports output_finished, even on cancellation.
class _CommittedReplay
  let _every: U64
  var _state:
    (_OpeningWorker | _ReservedWorker | _ActiveOutput | _LedgerClosed | String)

  new create(
    every: U64,
    opening: (_OpeningWorker | _StoreLocked | String))
  =>
    _every = every
    _state =
      match \exhaustive\ opening
      | _StoreLocked => "checkpoint / storage / store locked"
      | let r: (_OpeningWorker | String) => r
      end

  fun ref step_open(): (_StepProgress | _WorkerDecision | String | None) =>
    match _state
    | let err: String => err
    | let opening: _OpeningWorker =>
      match \exhaustive\ opening.step()
      | let w: _ReservedWorker =>
        _state = w
        w.decision()
      | _StepProgress => _StepProgress
      | let err: String =>
        _state = err
        err
      end
    end

  fun ref connected(target: _OutputTarget) =>
    match _state
    | let w: _ReservedWorker => _state = _ActiveOutput(w, target)
    else _Unreachable()
    end

  fun ref output(client: Any tag, turn: _OutputTurn)
    : (_WorkerReply | _ReplayListen | None)
  =>
    match _state
    | let a: _ActiveOutput if a.target.identity() is client =>
      if a.phase is _Draining then return "output / reply during drain" end
      match a.phase
      | let _: String => return None
      end
      let reply = a.worker.output(turn)
      match reply
      | let _: _WorkerIdle if a.phase is _Connecting =>
        a.phase = _Running
        return _ReplayListen
      end
      reply
    end

  fun stream_id(): String =>
    match _state
    | let a: _ActiveOutput box => a.worker.decision().binding.stream
    else
      _Unreachable()
      ""
    end

  fun completed(): U64 =>
    match _state
    | let a: _ActiveOutput box => a.worker.completed()
    else 0
    end

  fun key_counts(): (Array[USize] val | _CountsUnavailable) =>
    match \exhaustive\ _state
    | let a: _ActiveOutput box =>
      match \exhaustive\ a.phase
      | _Running | _Draining => a.worker.key_counts()
      | _Connecting | let _: String => _CountsUnavailable
      end
    | let _: (_OpeningWorker box | _ReservedWorker box | String)
    | _LedgerClosed => _CountsUnavailable
    end

  fun driver_pending(): Bool =>
    match _state
    | let a: _ActiveOutput box => a.worker.pending()
    else false
    end

  fun should_checkpoint(): Bool =>
    match _state
    | let a: _ActiveOutput box =>
      a.worker.idle() and (completed() > a.saved()) and
        ((completed() - a.saved()) >= _every)
    else false
    end

  fun has_unsaved_work(): Bool =>
    match _state
    | let a: _ActiveOutput box => completed() > a.saved()
    else false
    end

  fun ref flush_windows(): (Bool | String) =>
    match _state
    | let a: _ActiveOutput if a.phase is _Running => a.worker.flush_windows()
    else "output / inactive worker"
    end

  fun ref driver_start(payload: _Bytes): _ReplayAction =>
    match _state
    | let a: _ActiveOutput if a.phase is _Running =>
      _advance(a.worker.start(payload))
    else "output / inactive worker"
    end

  fun ref driver_resume(): _ReplayAction =>
    match _state
    | let a: _ActiveOutput if a.phase is _Running =>
      _advance(a.worker.resume())
    else "output / inactive worker"
    end

  fun _advance(action: _WorkerAdvance): _ReplayAction =>
    match \exhaustive\ action
    | let r: _WorkerRecord => r
    | let err: String => err
    | _WorkerPending | let _: _WorkerIdle => None
    end

  fun ref write(r: _WorkerRecord) =>
    match _state
    | let a: _ActiveOutput if a.phase is _Running => a.target.record(r)
    end

  fun ref start_checkpoint(): (_ReplayWaitDownstream | String) =>
    match _state
    | let a: _ActiveOutput if a.phase is _Running =>
      match \exhaustive\ a.worker.prepare()
      | let p: _WorkerPrepare =>
        a.target.prepare(p)
        _ReplayWaitDownstream
      | let err: String => err
      end
    else "output / inactive worker"
    end

  fun ref step_checkpoint(): (_StepProgress | _ReplayWaitDownstream | String) =>
    match _state
    | let a: _ActiveOutput if a.phase is _Running =>
      match \exhaustive\ a.worker.step()
      | _StepProgress => _StepProgress
      | let c: _WorkerCommit =>
        a.target.commit(c)
        _ReplayWaitDownstream
      | let err: String => err
      end
    else "output / inactive worker"
    end

  fun ref driver_close(): (String | None) =>
    match _state
    | let a: _ActiveOutput if a.phase is _Running =>
      match \exhaustive\ a.worker.finish()
      | let f: _WorkerFinish =>
        a.phase = _Draining
        a.target.finish(f)
        None
      | let err: String => err
      end
    else "output / inactive worker"
    end

  fun ref stop(reason: String): (_ReplayResult | None) =>
    match \exhaustive\ _state
    | let opening: _OpeningWorker =>
      _state = _LedgerClosed
      _ReplayResult(reason, opening.dispose())
    | let w: _ReservedWorker =>
      _state = _LedgerClosed
      _ReplayResult(reason, w.dispose())
    | let a: _ActiveOutput =>
      match a.phase
      | let _: String => return None
      end
      a.phase = reason
      a.target.cancel()
      None
    | let err: String =>
      _state = _LedgerClosed
      _ReplayResult(reason, err)
    | _LedgerClosed => None
    end

  fun ref settled(client: Any tag, result: _OutputResult)
    : (_ReplayResult | None)
  =>
    match _state
    | let a: _ActiveOutput if a.target.identity() is client =>
      _state = _LedgerClosed
      let failure =
        match a.phase
        | let first: String => first
        | _Draining if result is _OutputFinished => None
        else
          _OutputError(result)
        end
      _ReplayResult(failure, a.worker.dispose())
    end

primitive _OutputError
  fun apply(result: _OutputResult): String =>
    match \exhaustive\ result
    | let err: _OutputFailure => err.description()
    | let err: String => err
    | net.ConnectionFailedTCP => "output / connection failed"
    | net.ConnectionFailedDNS => "output / address lookup failed"
    | net.ConnectionFailedSSL => "output / TLS handshake failed"
    | net.ConnectionFailedTimeout => "output / connection timed out"
    | net.ConnectionFailedTimerError => "output / connect timer failed"
    | _OutputCancelled => "output / cancelled"
    | _OutputFinished => "output / unexpected finish"
    end

primitive _ReplayListen

class val _ReplayResult
  let failure: (String | None)

  new val create(first: (String | None), cleanup: (String | None)) =>
    failure =
      match (first, cleanup)
      | (let a: String, let b: String) if a != b => a + " / " + b
      | (let a: String, _) => a
      else cleanup
      end

class _ActiveOutput
  let worker: _ReservedWorker
  let target: _OutputTarget
  var phase: (_Connecting | _Running | _Draining | String) = _Connecting

  new create(w: _ReservedWorker, t: _OutputTarget) =>
    worker = w
    target = t

  fun saved(): U64 =>
    match worker.decision().receipt
    | let r: _LedgerReceipt => r.position
    else 0
    end
