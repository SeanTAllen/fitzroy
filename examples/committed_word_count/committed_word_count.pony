"""
Commit per-word totals to a Fitzroy receiver as the replay input advances.
"""
use f = "fitzroy"
use files = "files"
use w = "../word_count"

actor Main
  new create(env: Env) =>
    try _start(env)?
    else
      env.err.print(
        "usage: committed_word_count init DIR RECEIVER_ID\n" +
          "       committed_word_count run DIR RECEIVER_ID LINEAGE " +
          "RECEIVER_PORT EVERY_FRAMES [status PORT]\n" +
          "       committed_word_count init-connector DIR RECEIVER_ID\n" +
          "       committed_word_count init-listener DIR RECEIVER_ID " +
          "CLUSTER\n" +
          "       committed_word_count (listen|connect) DIR RECEIVER_ID " +
          "CLUSTER RECEIVER_PORT EVERY_FRAMES PEER_PORT [status PORT]")
      env.exitcode(1)
    end

  fun _start(env: Env) ? =>
    let args = env.args
    let verb = args(1)?
    match (verb, args.size())
    | ("init", 4) | ("run", 7) | ("run", 9) | ("init-connector", 4)
    | ("init-listener", 5) | ("listen", 8) | ("connect", 8)
    | ("listen", 10) | ("connect", 10) => None
    else error
    end
    let path = args(2)?
    if (path.size() == 0) or path.contains("\x00") then error end
    for part in path.split("/").values() do
      if part == ".." then error end
    end
    let dir = files.FilePath(files.FileAuth(env.root), path)
    let app = _job(args(3)?)
    let name = "Word Count"
    let revision = "word-count/1"
    match verb
    | "init-connector" =>
      f.Fitzroy.init_committed_connector(env, name, app, dir, revision)
    | "init-listener" =>
      f.Fitzroy.init_committed_listener(env, name, app, dir, revision, args(4)?)
    | "init" =>
      f.Fitzroy.init_committed_application(env, name, app, dir, revision)
    else
      let port = args(5)?.u16(10)?
      let every = args(6)?.u64(10)?
      if (port == 0) or (port.string() != args(5)?) or
        (every.string() != args(6)?)
      then
        error
      end
      let checkpoint =
        match \exhaustive\ f.MakeCheckpointConfig(dir, revision, every)
        | let config: f.CheckpointConfig => config
        | let _: f.CheckpointConfigError => error
        end
      let status =
        if args.size() >= 9 then
          let i = args.size() - 1
          if args(i - 1)? != "status" then error end
          let n = args(i)?.u16(10)?
          if n.string() != args(i)? then error end
          n
        end
      if verb == "run" then
        match \exhaustive\ status
        | let n: U16 =>
          f.Fitzroy.build_committed_application_with_status(
            env, name, app, checkpoint, args(4)?, port, n)
        | None =>
          f.Fitzroy.build_committed_application(
            env, name, app, checkpoint, args(4)?, port)
        end
      else
        let service = args(7)?.u16(10)?
        if service.string() != args(7)? then error end
        let peer =
          if verb == "listen" then f.MakePeerConfig.listen(service)
          else f.MakePeerConfig.connect(service) as f.PeerConfig
          end
        match \exhaustive\ status
        | let n: U16 =>
          f.Fitzroy.build_committed_pair_with_status(
            env, name, app, checkpoint, args(4)?, port, peer, n)
        | None =>
          f.Fitzroy.build_committed_pair(
            env, name, app, checkpoint, args(4)?, port, peer)
        end
      end
    end

  fun _job(receiver_id: String): f.CommittedApplication =>
    let input = f.ReplaySourceConfig[String](_Decode, "127.0.0.1", 0, "lines")
    let lines = f.Fitzroy.replay_source[String]("Input", input)
    let words = lines.to(w.Split where max_outputs = 524_288)
    let totals =
      words.key_by(_ByWord).to(
        w.AddCount where max_keys = 1_000_000, state_codec = w.WordCounts)
    f.Fitzroy.to_committed_sink[w.WordTotal](
      totals, w.WordTotalWire, receiver_id)
      .with_codec[w.WordTotal](w.WordTotalWire)

primitive _Decode
  fun decode(body: Array[U8] val): String => String.from_array(body)

primitive _ByWord
  fun apply(word: String): String => word
