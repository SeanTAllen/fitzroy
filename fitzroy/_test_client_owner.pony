use net = "net"

primitive \nodoc\ _ClientMode
  fun apply(mode: String): Bool =>
    match mode
    | "client" | "save" | "unsaved" | "publish" | "abandon" | "mismatch" =>
      true
    else false
    end

  fun launch(env: Env, proof: _TestOutputProof, mode: String, port: U16) ? =>
    let b =
      if mode == "mismatch" then _Resolution.other(proof.binding)?
      else proof.binding
      end
    let epoch: U64 =
      if (mode == "publish") or (mode == "abandon") then 4 else 3 end
    let decision =
      if mode == "publish" then
        _WorkerDecision.checkpoint(b, epoch, proof.receipt)
      else _WorkerDecision.genesis(b, epoch)
      end
    _TestClientOwner(env, proof, mode, port, _ReceiverWire(b, epoch)?, decision)

// The parent checks this process's decision before launching another
// process with the corresponding fixture. No worker checkpoint is on disk.
actor \nodoc\ _TestClientOwner is _OutputObserver
  let _env: Env
  let _proof: _TestOutputProof
  let _mode: String
  let _client: _OutputClient
  var _saved: (_LedgerReceipt | None) = None
  var _step: USize = 0
  var _stopping: Bool = false
  var _done: Bool = false

  new create(
    env: Env,
    proof: _TestOutputProof,
    mode: String,
    port: U16,
    wire: _ReceiverWire,
    decision: _WorkerDecision)
  =>
    _env = env
    _proof = proof
    _mode = mode
    let auth = net.TCPConnectAuth(env.root)
    _client = _OutputClient(auth, port, wire, decision, this)

  be output(client: _OutputClient, turn: _OutputTurn) =>
    try
      if (_client isnt client) or _done then error end
      _advance(turn)?
      if _stopping then
        // Simulate a queued vote after cancellation starts.
        _advance(turn)?
        if _step != 4 then error end
      end
    else
      _fail("unexpected client progress")
      _stopping = true
      _client.dispose()
    end

  fun ref _advance(turn: _OutputTurn) ? =>
    if _stopping then return end
    _step = _step + 1
    _proof.locked()?
    match (_step, turn.event)
    | (1, let ready: _OutputReady) => _ready(turn, ready)?
    | (2, _OutputCredited) => _client.record(turn, 2, [_proof.data])
    | (3, _OutputCredited) => _client.prepare(turn, 1, 4)
    | (4, let vote: _OutputPrepared) =>
      if not _proof.receipt.matches(vote.receipt) then error end
      _proof.snapshot(false)?
      if _mode != "unsaved" then _saved = vote.receipt end
      if _mode == "client" then
        _client.commit(turn, _Live.decision(_saved as _LedgerReceipt)?)
      else
        _stopping = true
        _client.dispose()
      end
    | (5, let ack: _OutputCommitted) =>
      if not (_saved as _LedgerReceipt).matches(ack.receipt) then error end
      _proof.snapshot(true)?
      _client.finish(turn, 4)
    else error
    end

  fun _ready(turn: _OutputTurn, ready: _OutputReady) ? =>
    if not ready.state.binding.matches(_proof.binding) then error end
    if not ready.can_advance() then error end
    if (_mode == "publish") or (_mode == "abandon") then
      if (ready.state.fence != 4) or (ready.quota != 0) then error end
      if _mode == "publish" then
        if not _proof.receipt.matches(ready.state.head as _LedgerReceipt) then
          error
        end
        _proof.snapshot(true)?
        _client.finish(turn, 4)
      else
        if ready.state.head isnt None then error end
        _proof.snapshot(false)?
        _client.finish(turn, 0)
      end
      _env.out.print("position " + ready.position().string())
    else
      if (_mode == "mismatch") or (ready.position() != 0) or
        (ready.state.fence != 3) or (ready.quota != 61)
      then error
      end
      _client.record(turn, 2, [])
    end

  be output_finished(client: _OutputClient, result: _OutputResult) =>
    try
      if (_client isnt client) or _done then error end
      _done = true
      match (_mode, _step, result)
      | ("mismatch", 0, let e: _OutputFailure) =>
        let reject = e.cause as _ReceiverReject
        if (e.operation != "hello") or (reject.reason isnt _LedgerMismatch)
        then error
        end
      | ("save", 4, _OutputCancelled) =>
        if not _proof.receipt.matches(_saved as _LedgerReceipt) then error end
        _env.out.print("saved")
      | ("unsaved", 4, _OutputCancelled) =>
        if _saved isnt None then error end
        _env.out.print("genesis")
      | ("client", 5, _OutputFinished)
      | ("publish", 1, _OutputFinished)
      | ("abandon", 1, _OutputFinished) => None
      else error
      end
      _env.out.print("checked")
    else _fail("unexpected client result")
    end

  fun _fail(reason: String) =>
    _env.err.print(_mode + " step " + _step.string() + " " + reason)
    _env.exitcode(1)
