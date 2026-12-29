use files = "files"

primitive \nodoc\ _TestPairRun
  fun apply(
    env: Env,
    root: files.FilePath,
    ledger: files.FilePath,
    args: Array[String] val,
    index: USize)
    ?
  =>
    let round = args(2)?.u64()?
    if (round < 1) or (round > 5) then error end
    let f = _ReceiverFixture
    let w = _TestWorkerFixture
    let left = f.path(root, "connector")?
    let right = f.path(root, "listener")?
    let app = _TestPublicationRun._app()
    let routes = app._routes(_Registrations) as _CommittedRoutes
    _check_routes(routes)?
    let cut: (USize | None) = if index != 1 then index end
    if (args(1)? == "serve") and (args.size() == 3) then
      if round == 1 then
        if not (ledger.mkdir() and left.mkdir() and right.mkdir()) then
          error
        end
        let origin = _PairContract.identity(app, _CoordConnectorRole, cut)?
        let destination = _PairContract.identity(app, _CoordListenerRole, cut)?
        _LedgerStorage.init(ledger, f.gen()) as _Bytes
        _PairStorage.init_connector(left, origin, w.gen()) as _Bytes
        _PairStorage.init_listener(right, destination, w.id()) as _Bytes
      end
      _RunReceiver(
        env,
        ledger,
        _ListenReceiver(f.id(), 0, 4096),
        _CommandStdout(env.root)?,
        _hook(root, round == 1, "head-publish"))
      return
    end
    let port = args(3)?.u16()?
    let c =
      _PairContract(app, _CoordConnectorRole, cut where every = 2, port = port)?
    let l =
      _PairContract(app, _CoordListenerRole, cut where every = 2, port = port)?
    if (c.cut_index != index) or (l.cut_index != index) then error end
    match (args(1)?, args.size())
    | ("listen", 4) =>
      _PairLaunch.listen(
        env.root,
        right,
        l,
        w.id(),
        0,
        _TestPairReport(env, l.role),
        _hook(root, round == 2, "prepare-confirm"))
    | ("connect", 5) =>
      let peer = args(4)?.u16()?
      if peer == 0 then error end
      _PairLaunch.connect(
        env.root,
        left,
        c,
        w.id(),
        peer,
        _TestPairReport(env, c.role),
        _hook(root, round == 3, "decide-confirm"))
    | ("read", 4) =>
      let binding = c.binding(w.id())?
      let check = _TestPairedFiles
      try check(root, ledger, round, binding, c, l)?
      else
        env.err.print("inspection failed / " + check.stage)
        error
      end
      _TestCommittedHelper._read(env, ledger, binding)?
    else error
    end

  fun _check_routes(routes: _CommittedRoutes) ? =>
    let edges = routes.edges
    if (edges.size() != 6) or (routes.preferred() != 1) then error end
    match
      (edges(0)?.kind, edges(1)?.kind, edges(2)?.kind,
        edges(3)?.kind, edges(4)?.kind, edges(5)?.kind)
    | (_Body, _Decoded, let split: _Computed, _Selected, let count: _Computed,
      _Encoded)
    =>
      if (split.name != "SplitWords") or (count.name != "WordTag") then
        error
      end
    else error
    end
    let positions: Array[USize] val = [0; 0; 1; 2; 2; 0]
    for (i, position) in positions.pairs() do
      if edges(i)?.position != position then error end
    end

  fun _hook(root: files.FilePath, active: Bool, point: String)
    : (_LedgerOps iso^ | None)
  =>
    if active then recover iso _KillLedger(root, point) end end

actor \nodoc\ _TestPairReport is _PairObserver
  let _env: Env
  let _role: _CoordRole
  var _bad: Bool = false

  new create(env: Env, role: _CoordRole) =>
    _env = env
    _role = role

  be peer_listening(port: U16) => _port(_CoordListenerRole, port)
  be sender_listening(port: U16) => _port(_CoordConnectorRole, port)

  fun ref _port(role: _CoordRole, port: U16) =>
    if (_role is role) and (port > 0) then
      _env.out.print("listening 127.0.0.1 " + port.string())
    else _invalid()
    end

  be sender_ready() =>
    if _role is _CoordConnectorRole then _env.out.print("ready")
    else _invalid()
    end

  fun ref _invalid() =>
    _bad = true
    _env.err.print("unexpected worker callback")
    _env.exitcode(2)

  be worker_finished(role: _CoordRole, result: _PairResult) =>
    if role isnt _role then
      _invalid()
      return
    end
    match \exhaustive\ result
    | let reason: String =>
      _env.err.print(reason)
      if not _bad then _env.exitcode(1) end
    | let count: U64 => _env.out.print("records " + count.string())
    end
