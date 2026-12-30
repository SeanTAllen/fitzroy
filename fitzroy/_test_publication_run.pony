use files = "files"

primitive \nodoc\ _TestPublicationRun
  fun apply(
    env: Env,
    root: files.FilePath,
    worker: files.FilePath,
    ledger: files.FilePath,
    args: Array[String] val)
    ?
  =>
    let replies = args(0)? == "replies"
    let round = args(2)?.u64()?
    if (round < 1) or (round > 4) then error end
    let app = _app()
    let f = _ReceiverFixture
    let w = _TestWorkerFixture
    match (args(1)?, args.size())
    | ("serve", 3) =>
      if round == 1 then
        if not (ledger.mkdir() and worker.mkdir()) then error end
        let spec = app._spec("Job", "1") as _CommittedSpec
        _LedgerStorage.init(ledger, f.gen()) as _Bytes
        _CommittedStorage.init(worker, spec, w.gen()) as _Bytes
      end
      let hook =
        if replies and (round == 1) then
          recover iso _KillLedger(root, "head-publish") end
        end
      _RunReceiver(
        env,
        ledger,
        _ListenReceiver(f.id(), 0, 4096),
        _CommandStdout(env.root)?,
        consume hook)
    | ("run", 4) =>
      let port = args(3)?.u16()?
      let lineage = _TestDeclaration.lineage()
      if (round == 2) or ((round == 1) and (not replies)) then
        (let job, let config, let id) =
          app._prepare("Job", "1", lineage, port)
            as (_CommittedSpec, _Endpoints, _Bytes)
        let observer: _LedgerOps iso =
          if replies then
            recover iso _KillLedger(root, "worker-confirmed") end
          elseif round == 1 then
            recover iso _PublicationCrash(root, "publish-close", 2) end
          else
            recover iso _KillLedger(root, "publish-confirm") end
          end
        _Run.committed(
          env, app._label("Job"), config, worker, job, id, 2, consume observer)
      else
        let cfg = MakeCheckpointConfig(worker, "1", 2) as CheckpointConfig
        Fitzroy.build_committed_application(env, "Job", app, cfg, lineage, port)
      end
    | ("read", 3) =>
      let spec = app._spec("Job", "1") as _CommittedSpec
      let binding = spec.binding(w.id())?
      let check = _TestPublicationFiles
      try check(root, worker, ledger, round, replies, spec, binding)?
      else
        env.err.print("inspection failed / " + check.stage)
        error
      end
      _TestCommittedHelper._read(env, ledger, binding)?
    else error
    end

  fun _app(): CommittedApplication =>
    let src = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "s1")
    let counts = Fitzroy.replay_source[String]("Input", src)
      .to[String](_SplitWords, 16)
      .key_by(_StorageKey)
      .to[String, _Counter](_WordTag, 16, _CounterCodec)
    Fitzroy.to_committed_sink[String](
      counts, _TestOutputText, _TestDeclaration.id())

class \nodoc\ _PublicationCrash is _LedgerOps
  embed _kill: _KillLedger
  let _count: String
  var _remaining: USize

  new create(root: files.FilePath, point: String, occurrence: USize) =>
    _kill = _KillLedger(root, point)
    // An aborted publication can also close a file.
    _count = if point == "publish-close" then "publish-sync" else point end
    _remaining = occurrence

  fun ref fail_unlock(): Bool => false
  fun ref fail(point: String): Bool => false

  fun ref after(point: String) =>
    if (point == _count) and (_remaining > 0) then
      _remaining = _remaining - 1
    end
    if _remaining == 0 then _kill.after(point) end
