class \nodoc\ _TestWorkerDrive
  let worker: _ReservedWorker
  var ready: _OutputReady
  var turn: _OutputTurn

  new create(w: _ReservedWorker) ? =>
    worker = w
    let d = w.decision()
    let state =
      _RestoreLedger(d.binding, d.session, d.receipt, None) as _LedgerState
    ready = _OutputReady(state, 4096)
    turn = _OutputTurn(ready)
    let idle = worker.output(turn) as _WorkerIdle
    if idle.position != ready.position() then error end

  fun ref frame(input: String): Array[String] val ? =>
    let pos = worker.completed()
    let next = pos +? 1
    let outputs = recover trn Array[String] end
    var action: _WorkerAction = worker.start(input.array())
    var turns: USize = 0
    while turns < 64 do
      turns = turns + 1
      match action
      | let record: _WorkerRecord =>
        if (record.turn isnt turn) or (record.frame != next) or
          (worker.completed() != pos) or worker.idle()
        then
          error
        end
        outputs.push(String.from_array(_Join(record.chunks)))
        turn = _OutputTurn(_OutputCredited)
        action = worker.output(turn)
      | _WorkerPending =>
        if (worker.completed() != pos) or worker.idle() then error end
        action = worker.resume()
      | let idle: _WorkerIdle =>
        if (idle.position != next) or (worker.completed() != next) or
          (not worker.idle())
        then
          error
        end
        return consume outputs
      else error
      end
    end
    error

  fun ref prepare(): _WorkerPrepare ? =>
    let p = worker.prepare() as _WorkerPrepare
    if (p.turn isnt turn) or (p.position != worker.completed()) or
      (not worker.paused())
    then
      error
    end
    p

  fun ref begin(
    receipt: _LedgerReceipt,
    entries: USize = 64,
    bytes: USize = 262_144)
    ?
  =>
    let p = prepare()?
    if (p.cp != receipt.cp_id) or (p.position != receipt.position) then
      error
    end
    turn = _OutputTurn(_OutputPrepared(ready, receipt))
    worker.output(turn, entries, bytes) as _StepProgress

  fun ref publish(): _WorkerCommit ? =>
    var steps: USize = 0
    while steps < 128 do
      steps = steps + 1
      match \exhaustive\ worker.step()
      | _StepProgress => None
      | let commit: _WorkerCommit =>
        if (commit.turn isnt turn) or (not worker.paused()) then error end
        return commit
      | let _: String => error
      end
    end
    error

  fun ref confirm(receipt: _LedgerReceipt) ? =>
    let d = worker.decision()
    let s = _RestoreLedger(d.binding, d.session, receipt, None) as _LedgerState
    ready = _OutputReady(s, ready.quota)
    turn = _OutputTurn(_OutputCommitted(ready, receipt))
    let ack = worker.output(turn) as _WorkerConfirmed
    if (ack.cp != receipt.cp_id) or (ack.position != receipt.position) or
      (not worker.idle()) or (not _SameHead(worker.decision().receipt, receipt))
    then
      error
    end
