use files = "files"

primitive \nodoc\ _TestCommittedHelper
  fun apply(env: Env, root: files.FilePath, mode: String) ? =>
    let f = _ReceiverFixture
    let w = _TestWorkerFixture
    let worker = f.path(root, "worker")?
    let ledger = f.path(root, "receiver")?
    let parts: Array[String] val = mode.split(":")
    let action = parts(0)?
    let stage = parts(1)?
    if action.at("paired-") then
      _TestPairRun(env, root, ledger, parts, action.substring(7).usize()?)?
      return
    end
    if (action == "window-crash") or (action == "window-live") then
      _TestWindowProcess(env, root, worker, ledger, parts)?
      return
    end
    if (action == "crash") or (action == "replies") then
      _TestPublicationRun(env, root, worker, ledger, parts)?
      return
    end
    let job = _WorkerFrames.job()?
    match action
    | "pair" if (stage == "cancel") or (stage == "announce") =>
      let dir = f.path(root, stage)?
      if not dir.mkdir() then error end
      let port = if stage == "announce" then U16(0) end
      (let spec, let status) =
        _PairContract.setup(_TestDeclaration(), _CoordListenerRole, None, port)?
      if stage == "cancel" then
        _PairStorage.init_listener(dir, spec.identity, w.id()) as _Bytes
      end
      let output =
        recover iso
          _ReceiverStdout(_OwnedFD._create(-1) where role = "worker")
        end
      _RunPair(env, "Job", dir, spec, w.id(), 0, consume output, status)
    | "pair" if (stage == "no-codec") or (stage == "no-stdout") =>
      let src = ReplaySourceConfig[U8](_CutByte, "127.0.0.1", 0, "s")
      let pipe = Fitzroy.replay_source[U8]("Input", src)
      let raw =
        Fitzroy.to_committed_sink[U8](pipe, _CutFinal, _TestDeclaration.id())
      let checkpoint = MakeCheckpointConfig(worker, "1", 1) as CheckpointConfig
      let app =
        if stage == "no-codec" then raw
        else
          if not _OwnedFD._create(1).close_checked() then error end
          raw.with_codec[U8](_CutWire)
        end
      Fitzroy.build_committed_pair(
        env,
        "Job",
        app,
        checkpoint,
        _TestDeclaration.lineage(),
        999,
        MakePeerConfig.listen(0))
    | "pair" if stage == "locked" =>
      let dir = f.path(root, "locked")?
      if not dir.mkdir() then error end
      let app = _TestDeclaration()
      let spec = _PairContract(app)?
      let id = _PairStorage.init_connector(dir, spec.identity) as _Bytes
      let store = _PairStorage.open(dir, spec, id) as _OpeningPair
      try Fitzroy.init_committed_connector(env, "Job", app, dir, "1")
      then store.dispose()
      end
    | "pair" if stage == "closed" =>
      let app = _TestDeclaration()
      if not _OwnedFD._create(1).close_checked() then error end
      Fitzroy.init_committed_connector(env, "Job", app, worker, "1")
    | "init" if stage == "closed" =>
      // Close only the test child's stdout, immediately before provisioning.
      let app = _TestDeclaration()
      if not _OwnedFD._create(1).close_checked() then error end
      Fitzroy.init_committed_application(env, "Job", app, worker, "1")
    | "serve" =>
      let wrong = stage == "mismatch"
      let id = if wrong then f.other() else f.id() end
      if (stage == "genesis") or (stage == "partial") or wrong or
        (stage == "bind")
      then
        if not (ledger.mkdir() and worker.mkdir()) then error end
        _LedgerStorage.init(ledger, _FixedClusterGen(id)) as _Bytes
        _CommittedStorage.init(worker, job, w.gen()) as _Bytes
      end
      _RunReceiver(
        env, ledger, _ListenReceiver(id, 0, 4096), _CommandStdout(env.root)?)
    | "run" =>
      let port = parts(2)?.u16()?
      if stage == "lineage" then
        if not worker.mkdir() then error end
        _CommittedStorage.init(worker, job, w.gen()) as _Bytes
      end
      let lineage = if stage == "lineage" then w.other() else w.id() end
      let input: U16 = if stage == "bind" then parts(3)?.u16()? else 0 end
      let config =
        _Endpoints("Input", "127.0.0.1", input, None, "127.0.0.1", port)
      _Run.committed(env, "worker", config, worker, job, lineage, 2)
    | "read" =>
      _read(env, ledger, job.binding(w.id())?)?
    else error
    end

  fun _read(env: Env, path: files.FilePath, binding: _LedgerBinding) ? =>
    let snapshot = _LedgerSnapshot(path)
    let text = String
    try
      var steps: USize = 0
      while steps < 512 do
        steps = steps + 1
        match \exhaustive\ snapshot.step()
        | _StepProgress => None
        | let h: _SnapshotHeader =>
          if not (h.binding as _LedgerBinding).matches(binding) then error end
          text.append("head " + h.position.string() + "\n")
        | let i: _SnapshotInterval =>
          text.append(
            "interval " + i.epoch.string() + " " + i.cp_id.string() + " " +
              i.position.string() + " " + i.count.string() + "\n")
        | let r: _ProvisionalRecord =>
          text.append(
            "record " + r.sequence.string() + " " + r.frame.string() + " " +
              r.ordinal.string() + "=" + String.from_array(r.payload) + "\n")
        | _SnapshotEnd =>
          env.out.print(text.clone() + "end")
          return
        | _LedgerClosed | let _: String => error
        end
      end
      error
    else error
    then snapshot.dispose()
    end
