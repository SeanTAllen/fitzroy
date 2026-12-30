use files = "files"

primitive \nodoc\ _WindowTime
  fun decode(payload: _Bytes): String => String.from_array(payload)
  fun event_time_ns(input: String): U64 => 1

primitive \nodoc\ _TestWindowProcess
  fun apply(
    env: Env,
    root: files.FilePath,
    worker: files.FilePath,
    ledger: files.FilePath,
    args: Array[String] val)
    ?
  =>
    let crash = args(0)? == "window-crash"
    let round = args(2)?.u64()?
    let input = ReplaySourceConfig[String](_WindowTime, "127.0.0.1", 0, "s1")
    let src = Fitzroy.replay_source[String]("Input", input)
    let groups = Fitzroy.count_windows(4).over(_WindowCount)
    let sums = src.key_by(_OneGroup).to_window(groups, 1, _CounterCodec)
    let app =
      Fitzroy.to_committed_sink[String](
        sums, _TestOutputText, _TestDeclaration.id())
    let spec = app._spec("Job", "1") as _CommittedSpec
    let f = _ReceiverFixture
    let w = _TestWorkerFixture
    match (args(1)?, args.size())
    | ("serve", 3) =>
      if round == 1 then
        if not (ledger.mkdir() and worker.mkdir()) then error end
        _LedgerStorage.init(ledger, f.gen()) as _Bytes
        _CommittedStorage.init(worker, spec, w.gen()) as _Bytes
      end
      _RunReceiver(
        env,
        ledger,
        _ListenReceiver(f.id(), 0, 4096),
        _CommandStdout(env.root)?)
    | ("run", 4) =>
      let port = args(3)?.u16()?
      let lineage = _TestDeclaration.lineage()
      if (round == 1) or (crash and (round <= 3)) then
        (let job, let config, let id) =
          app._prepare("Job", "1", lineage, port)
            as (_CommittedSpec, _Endpoints, _Bytes)
        let hook: _LedgerOps iso =
          match round
          | 1 => recover iso _PublicationCrash(root, "worker-confirmed", 2) end
          | 2 => recover iso _PublicationCrash(root, "publish-close", 3) end
          else recover iso _KillLedger(root, "publish-confirm") end
          end
        _Run.committed(
          env, app._label("Job"), config, worker, job, id, 2, consume hook)
      else
        let cfg = MakeCheckpointConfig(worker, "1", 2) as CheckpointConfig
        Fitzroy.build_committed_application(env, "Job", app, cfg, lineage, port)
      end
    | ("read", 3) =>
      let markers: Array[String] val =
        ["at-worker-confirmed"; "at-publish-close"; "at-publish-confirm"]
      for (i, name) in markers.pairs() do
        let expected = (i == 0) or (crash and (i.u64() < round))
        if f.path(root, name)?.exists() != expected then error end
      end
      _TestCommittedHelper._read(env, ledger, spec.binding(w.id())?)?
    else error
    end
