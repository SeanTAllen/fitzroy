use f = "../fitzroy"
use files = "files"
use pt = "pony_test"
use proc = "process"
use time = "time"
use w = "../examples/word_count"

actor \nodoc\ Main is pt.TestList
  new create(env: Env) =>
    try
      if env.args(1)? == "--fitzroy-merge" then
        _SharedCount(
          env, env.args(2)?.u16()?, env.args(3)?, env.args(4)?.u16()?)
        return
      end
      if (env.args(1)? == "--fitzroy-publication-sender") or
        (env.args(1)? == "--fitzroy-end-sender")
      then
        try
          let port = env.args(2)?.u16()?
          if (port == 0) or (env.args.size() != 3) then error end
          if env.args(1)? == "--fitzroy-end-sender" then
            _EndSender(env, port)
          else _PublicationSender(env, port)
          end
        else env.exitcode(2)
        end
        return
      end
      if (env.args.size() == 8) and (env.args(2)? == "checkpoint") then
        let dir = files.FilePath(files.FileAuth(env.root), env.args(3)?)
        w.Main(f.Main.make().observe_locks(env, dir))
        return
      end
      if (env.args(1)? == "--fitzroy-storage-helper") or
        (env.args(1)? == "--fitzroy-coord-helper")
      then
        f.Main(env)
        return
      end
    end
    pt.PonyTest(env, this)

  new make() => None

  fun tag tests(test: pt.PonyTest) =>
    f.Main.make().tests(test)
    _short_frames(test)
    _alerts(test)
    _totals(test)
    _pairs(test)
    _windows(test)
    _keyed(test)
    _WordTests(test)
    _ExternalTests(test)
    _LaunchUsage.tests(test)
    test(_TestCommittedLaunch)
    test(_TestWindowLaunch(false))
    test(_TestWindowLaunch(true))
    test(_TestWindowLaunch(false, true))
    test(_TestWindowLaunch(true, true))
    test(_TestPairLaunch)
    test(_TestCommittedLoadRows)
    test(_TestCommittedLoad)
    test(_TestSeededCommittedLoad)
    test(_TestSeededLoadRows)
    test(_TestCommittedCrash(false))
    test(_TestCommittedCrash(true))
    test(_TestWindowPublication(false))
    test(_TestWindowPublication(true))
    test(_TestPublicationLedger)
    for cut in [as USize: 0; 1; 2; 3; 4; 5].values() do
      test(_TestPairedCrash(cut))
    end
    for mode in ["genesis"; "partial"; "mismatch"; "lineage"; "bind"]
      .values()
    do
      test(_TestCommittedProcess(mode))
    end
    let pair = "\x00\x00\x00\x01a\x00\x00\x00\x02bc\x00\x00\x00\x01d"
    test(
      _TestPassthrough(
        "pair-typed",
        pair,
        "\x00\x00\x00\x01!\x00\x00\x00\x02!\x00\x00\x00\x02!",
        3 where program = "typed", paired = true))
    test(
      _TestPassthrough(
        "pair-interrupt",
        "\x00\x00\x00\x05start",
        "\x00\x00\x00\x05!",
        _LoseConnector where program = "typed", paired = true))
    test(_TestAlphabetOverflow)
    test(_TestWire)
    test(_TestWireFailures)
    let ballots: String val =
      "\x00\x00\x00\x05a\x00\x00\x00\x03" +
        "\x00\x00\x00\x05b\x00\x00\x00\x02" +
        "\x00\x00\x00\x05a\x00\x00\x00\x04"
    let binary: String val =
      "a\x00\x00\x00\x00\x00\x00\x00\x03" +
        "b\x00\x00\x00\x00\x00\x00\x00\x02" +
        "a\x00\x00\x00\x00\x00\x00\x00\x07"
    for paired_run in [false; true].values() do
      let label = if paired_run then "outputs/pair" else "outputs/local" end
      test(
        _TestPassthrough(
          label, ballots, "a 3\nb 2\na 7\n", 3
          where program = "two_sinks", paired = paired_run, extra = binary))
    end
    test(
      _TestPassthrough(
        "outputs/closed", "", "", _LoseSink
        where program = "two_sinks", extra = ""))
    let usage_two =
      "usage: two_sinks TEXT_PORT BINARY_PORT [listen|connect PORT]\n"
    test(_TestStartup.with_args("two_sinks", "missing", ["1"], usage_two))
    test(_TestStartup.with_args("two_sinks", "first", ["0"; "1"], usage_two))
    test(_TestStartup.with_args("two_sinks", "second", ["1"; "0"], usage_two))
    test(
      _TestStartup.with_args(
        "two_sinks", "extra", ["1"; "2"; "connect"], usage_two))
    test(
      _TestStartup.with_args(
        "two_sinks", "peer", ["1"; "2"; "connect"; "0"], usage_two))
    let usage_totals: String val =
      "usage: local_totals SINK_PORT (listen|connect) PEER_PORT " +
      "[LEFT_PORT RIGHT_PORT | units] [status PORT]\n"
    test(
      _TestStartup.with_args(
        "local_totals", "missing", ["1"; "listen"; "0"; "0"], usage_totals))
    test(
      _TestStartup.with_args(
        "local_totals",
        "left",
        ["1"; "listen"; "0"; "no"; "0"],
        usage_totals))
    test(
      _TestStartup.with_args(
        "local_totals",
        "right",
        ["1"; "listen"; "0"; "0"; "65536"],
        usage_totals))
    test(_TestMarket)
    test(_TestLocalTotals("bind-left"))
    test(_TestLocalTotals("bind-right"))
    test(_TestLocalTotals("bad-left"))
    test(_TestLocalTotals("bad-right"))
    test(_TestLocalTotals("mismatch"))
    test(_TestLocalTotals("units"))
    test(_TestLocalTotals("units-left"))
    test(_TestLocalTotals("units-right"))
    test(_TestLocalTotals("units-empty"))
    test(_TestLocalTotals("units-filtered"))
    test(_TestLocalTotals("units-limit"))
    test(_TestLocalTotals("status-drain"))
    test(_TestLocalTotals("status"))
    test(_TestLocalTotals("left"))
    test(_TestLocalTotals("right"))
    test(_TestLocalTotals("empty"))
    test(_TestLocalTotals("filtered"))
    test(_TestLocalTotals("distinct"))
    test(_TestMergeSockets("outputs"))
    test(_TestMergeSockets("bind"))
    test(_TestMergeSockets("sink"))
    test(_TestMergeSockets("filter"))
    test(_TestMergeSockets("status-left"))
    for role in ["local"; "listen"; "connect"].values() do
      test(_TestMergeConflict(role))
    end
    test(_TestMergeSockets("status"))
    test(_TestMergeSockets("left"))
    test(_TestMergeSockets("right"))
    test(_TestMergeSockets("overlap"))
    test(_TestMergeSockets("decode"))
    test(_TestMergeSockets("truncated"))
    test(_TestMergeSockets("partial"))
    test(_TestMergeSockets("missing"))
    let stream = "\x00\x00\x00\x02ab\x00\x00\x00\x00\x00\x00\x00\x01c"
    test(_TestPassthrough("deadline/listening", "", "", _AwaitClient))
    // Completing the header must not restart the partial-frame timer.
    test(
      _TestPassthrough(
        "deadline/partial", "\x00", "", _AwaitInput, (0, "\x00\x00\x01")
        where pause = 12))
    test(_TestPassthrough("deadline/drain", "", "", _AwaitDrain))
    test(_TestPassthrough("sink-loss", "", "", _LoseSink))
    let lengths = "\x00\x00\x00\x02!\x00\x00\x00\x00!\x00\x00\x00\x01!"
    test(_TestPassthrough("typed", stream, lengths, 3 where program = "typed"))
    test(
      _TestPassthrough(
        "rejected",
        String.from_array([0; 0; 0; 1; 255]),
        "",
        "input / decode failed"
        where program = "typed"))
    test(_TestPassthrough("eof", "", "", 0))
    test(_TestPassthrough("records", stream, "abc", 3))
    test(
      _TestPassthrough(
        "resume", "\x00\x00\x00\x02ab", "abc", 2, (2, "\x00\x00\x00\x01c")))
    test(_TestPassthrough("empty", "\x00\x00\x00\x00", "", 1))
    test(
      _TestPassthrough(
        "header", stream + "\x00", "abc", "input / truncated frame"))
    test(
      _TestPassthrough(
        "body", "\x00\x00\x00\x02a", "", "input / truncated frame"))
    test(
      _TestPassthrough(
        "max", "\x00\x10\x00\x01", "", "input / frame exceeds limit"))
    let large: String val =
      recover val
        let bytes = String(1_048_576)
        var block: USize = 0
        while block < 256 do
          bytes.append(Array[U8].init(block.u8(), 4096))
          block = block + 1
        end
        bytes
      end
    _ForwardTests(test, large)
    _DetectorTests(test)
    test(_TestPassthrough("maximum", "\x00\x10\x00\x00" + large, large, 1))
    // A frame larger than the read buffer starts the partial-frame timer.
    test(
      _TestPassthrough(
        "deadline/idle",
        "\x00\x10\x00\x00" + large,
        large + "b",
        2,
        (large.size(), "\x00\x00\x00\x01b")
        where pause = 31))
    let words =
      "usage: word_count SINK_PORT " +
        "[[listen|connect PORT] [status PORT] | checkpoint DIR " +
        "EVERY_FRAMES STREAM_ID [listen|connect PORT] [status PORT]]\n" +
        "       word_count verify DIR STREAM_ID\n" +
        "       word_count archive ARCHIVE LEAF STREAM_ID\n"
    test(
      _TestStartup.with_args(
        "word_count", "verify-dir", ["verify"; ""; "s"], words))
    test(
      _TestStartup.with_args(
        "word_count", "verify-stream", ["verify"; "."; ""], words))
    test(
      _TestStartup.with_args(
        "word_count", "verify-extra", ["verify"; "."; "s"; "x"], words))
    test(
      _TestStartup.with_args(
        "word_count", "archive-dir", ["archive"; ""; "leaf"; "s"], words))
    test(
      _TestStartup.with_args(
        "word_count", "archive-parent", ["archive"; ".."; "leaf"; "s"], words))
    test(
      _TestStartup.with_args(
        "word_count", "archive-leaf", ["archive"; "."; ""; "s"], words))
    test(
      _TestStartup.with_args(
        "word_count", "archive-stream", ["archive"; "."; "leaf"; ""], words))
    test(
      _TestStartup.with_args(
        "word_count", "archive-short", ["archive"; "."; "leaf"], words))
    let examples =
      [ "passthrough"; "alphabet"; "short_frames"; "word_count"
        "alerts_stateless"; "alerts_stateful"; "alerts_local_aggregations"
        "alerts_windowed"; "market_spread" ]
    for program in examples.values() do
      let usage: String val =
        if program == "word_count" then words
        elseif program == "alerts_windowed" then
          "usage: alerts_windowed SINK_PORT " +
            "[count|fire|oldest|ephemeral|sliding|" +
            "checkpoint DIR STREAM_ID [count|tumbling|ephemeral]] " +
            "[status PORT]\n" +
            "       alerts_windowed init DIR STREAM_ID MODE RECEIVER_ID\n" +
            "       alerts_windowed run DIR STREAM_ID MODE RECEIVER_ID " +
            "LINEAGE RECEIVER_PORT [EVERY_FRAMES] [status PORT]\n"
        elseif program == "alerts_local_aggregations" then
          "usage: alerts_local_aggregations SINK_PORT [all] " +
            "[listen|connect PORT]\n"
        elseif program == "market_spread" then
          "usage: market_spread SINK_PORT [status PORT]\n"
        else "usage: " + program + " SINK_PORT\n"
        end
      for arg in ["0"; "65536"; "080"; "http"].values() do
        test(_TestStartup(program, arg, usage))
      end
      if program == "market_spread" then
        for arg in ["01"; "65536"; "x"].values() do
          test(
            _TestStartup.with_args(
              program, "status-" + arg, ["1"; "status"; arg], usage))
          test(
            _TestStartup.with_args(
              "local_totals",
              "status-" + arg,
              ["1"; "listen"; "0"; "status"; arg],
              usage_totals))
        end
      end
      if program == "alerts_windowed" then
        for bad in ["01"; "65536"; "x"].values() do
          test(
            _TestStartup.with_args(
              program, "status-" + bad, ["1"; "status"; bad], usage))
          test(
            _TestStartup.with_args(
              program,
              "replay-status-" + bad,
              ["1"; "checkpoint"; "."; "demo"; "status"; bad],
              usage))
          test(
            _TestStartup.with_args(
              program,
              "committed-status-" + bad,
              [ "run"; "."; "demo"; "count"; "id"; "lineage"; "1"
                "status"; bad ],
              usage))
        end
        test(
          _TestStartup.with_args(
            program, "status-short", ["1"; "status"], usage))
        test(
          _TestStartup.with_args(
            program,
            "status-twice",
            ["1"; "status"; "0"; "status"; "0"],
            usage))
        test(
          _TestStartup.with_args(
            program,
            "init-status",
            ["init"; "."; "demo"; "count"; "id"; "status"; "0"],
            usage))
        test(
          _TestStartup.with_args(
            program, "long", ["9001"; "fire"; "extra"], usage))
        test(
          _TestStartup.with_args(
            program,
            "committed-mode",
            ["init"; "."; "demo"; "fire"; "id"],
            usage))
        test(
          _TestStartup.with_args(
            program,
            "committed-path",
            ["init"; "tmp/../dir"; "demo"; "count"; "id"],
            usage))
        test(
          _TestStartup.with_args(
            program,
            "committed-port",
            ["run"; "."; "demo"; "count"; "id"; "lineage"; "080"],
            usage))
        for valid in ["1"; "18446744073709551615"].values() do
          test(
            _TestStartup.with_args(
              program,
              "committed-interval-" + valid,
              ["run"; "."; "demo"; "count"; "id"; "lineage"; "1"; valid],
              "Alerts / Transactions / config / invalid worker lineage\n"))
        end
        for bad in ["0"; "03"; "abc"; "18446744073709551616"].values() do
          test(
            _TestStartup.with_args(
              program,
              "committed-interval-" + bad,
              ["run"; "."; "demo"; "count"; "id"; "lineage"; "1"; bad],
              usage))
        end
        test(
          _TestStartup.with_args(
            program,
            "committed-run-extra",
            ["run"; "."; "demo"; "count"; "id"; "lineage"; "1"; "3"; "4"],
            usage))
        test(
          _TestStartup.with_args(
            program,
            "committed-init-extra",
            ["init"; "."; "demo"; "count"; "id"; "3"],
            usage))
        test(
          _TestStartup.with_args(
            program,
            "checkpoint-explicit-sliding",
            ["9001"; "checkpoint"; "."; "demo"; "sliding"],
            usage))
        test(
          _TestStartup.with_args(
            program,
            "checkpoint-mode",
            ["9001"; "checkpoint"; "."; "demo"; "fire"],
            usage))
      end
      test(_TestStartup.with_args(program, "missing", [], usage))
      test(_TestStartup.with_args(program, "extra", ["9001"; "x"], usage))
    end
    test(
      _TestStartup.with_args(
        "word_count", "role", ["9001"; "other"; "1"], words))
    for arg in ["0"; "65536"; "http"; "080"].values() do
      test(
        _TestStartup.with_args(
          "word_count", "peer-" + arg, ["9001"; "connect"; arg], words))
    end
    test(
      _TestStartup.with_args(
        "word_count", "long", ["9001"; "listen"; "0"; "x"], words))
    for arg in ["0"; "010"; "abc"].values() do
      test(
        _TestStartup.with_args(
          "word_count",
          "ckpt-every-" + arg,
          ["9001"; "checkpoint"; "."; arg; "s1"],
          words))
    end
    test(
      _TestStartup.with_args(
        "word_count",
        "ckpt-short",
        ["9001"; "checkpoint"; "."; "10"],
        words))
    test(
      _TestStartup.with_args(
        "word_count",
        "ckpt-empty-id",
        ["9001"; "checkpoint"; "."; "10"; ""],
        words))
    test(
      _TestStartup.with_args(
        "word_count",
        "ckpt-extra",
        ["9001"; "checkpoint"; "."; "10"; "s1"; "x"],
        words))
    test(
      _TestStartup.with_args(
        "word_count",
        "ckpt-keyword",
        ["9001"; "other"; "."; "10"; "s1"],
        words))
    test(
      _TestStartup.with_args(
        "word_count",
        "ckpt-empty-dir",
        ["9001"; "checkpoint"; ""; "10"; "s1"],
        words))
    for port in ["01"; "65536"; "bad"].values() do
      test(
        _TestStartup.with_args(
          "word_count", "status-" + port, ["1"; "status"; port], words))
    end
    test(
      _TestStartup.with_args(
        "word_count",
        "checkpoint-status-missing",
        ["1"; "checkpoint"; "."; "1"; "s"; "status"],
        words))
    test(
      _TestStartup.with_args(
        "word_count",
        "status-role",
        ["1"; "other"; "0"; "status"; "0"],
        words))
    _peer_cli(test, words)
    test(
      _TestStartup.with_args(
        "typed",
        "coord-no-codec",
        ["coord-no-codec"; "1"; "."],
        "Typed / Input / config / input / missing codec\n"))
    let sender_usage =
      "usage: replay_sender HOST PORT FILE STREAM_ID [u32-be]\n"
    test(
      _TestStartup.with_args(
        "replay_sender",
        "unknown-mode",
        ["127.0.0.1"; "9001"; "input"; "s1"; "unknown"],
        sender_usage))
    test(
      _TestStartup.with_args("replay_sender", "missing", [], sender_usage))
    for arg in ["0"; "65536"; "080"; "http"].values() do
      test(
        _TestStartup.with_args(
          "replay_sender",
          "port-" + arg,
          ["127.0.0.1"; arg; "/tmp/x"; "s1"],
          sender_usage))
    end
    test(
      _TestStartup.with_args(
        "replay_sender",
        "empty-id",
        ["127.0.0.1"; "9001"; "/tmp/x"; ""],
        sender_usage))
    test(
      _TestStartup.with_args(
        "replay_sender",
        "missing-file",
        ["127.0.0.1"; "9001"; "/nonexistent/fitzroy-missing-file"; "s1"],
        "replay_sender: cannot open file\n"))
    let config = "Typed / Input / config / "
    test(
      _TestStartup(
        "typed", "peer-zero", config + "peer port must be nonzero\n"))
    test(
      _TestStartup(
        "typed", "revision", config + "empty application revision\n"))
    test(
      _TestStartup(
        "typed", "missing-codec", config + "input / missing codec\n"))
    let invalid = "Typed / Input / config / sink port must be nonzero\n"
    test(_TestStartup("typed", "0", invalid))
    for endpoint in ["source"; "sink"].values() do
      let reason = "Typed / Input / config / expected numeric " + endpoint
      test(_TestStartup("typed", endpoint, reason + " IP address\n"))
    end
    test(_TestTranscript)
    test(_TestCompletion)
    test(_TestExecFailure)
    test(_TestWorker("read-error", _BadExit))
    test(_TestWorker("watchdog", _EarlyExit))
    test(_TestWorker("short", _Mismatch))
    test(_TestWorker("short-err", _Mismatch))
    test(_TestWorker("echo", _Success))
    test(_TestWorker("missing", _Missing))
    test(_TestWorker("early", _EarlyExit))
    test(_TestWorker("signal", _BadExit))
    test(_TestWorker("fail", _BadExit))
    test(_TestWorker("stderr", _Mismatch))
    test(_TestWorker("extra", _Mismatch))
    test(_TestWorker("overflow", _Overflow))
    test(_TestWorker("stderr-overflow", _Overflow))
    test(_TestWorker("hang", _RunTimeout))
    test(_TestWorker("silent", _StartupTimeout))
    test(_TestStorageCrash("crash-after-write", "restored 100 w0=21\n"))
    test(_TestStorageCrash("crash-after-sync", "restored 100 w0=21\n"))
    test(_TestStorageCrash("crash-after-rename", "restored 101 w0=22\n"))
    test(_TestStorageCrash("crash-after-publish", "restored 101 w0=22\n"))
    test(_TestStorageConcurrentLock)
    for cut in
      [ "prepare-step"; "prepare-close"; "prepare-rename"; "prepare-confirm"
        "decide-step"; "decide-close"; "recover-discard"
        "recover-discarded" ].values()
    do
      test(_TestStorageCrash("worker-live-" + cut, "1 a=1=1\n"))
    end
    for cut in
      [ "decide-rename"; "decide-confirm"; "promote-rename"
        "promote-confirm"; "recover-promote"; "recover-promoted" ].values()
    do
      test(_TestStorageCrash("worker-live-" + cut, "4 a=3=4\n"))
    end
    test(_TestStorageCrash("worker-epoch-reserve-rename", "10\n"))
    test(_TestStorageCrash("worker-epoch-adopt-rename", "9\n"))
    test(_TestStorageCrash("worker-epoch-confirm-rename", "9\n"))
    for prefix in ["worker-pair-c-"; "worker-pair-l-"].values() do
      for point in
        [ "marker"; "created-lock"; "lock"; "init-create"; "init-write"
          "init-sync"; "init-close" ].values()
      do
        test(_TestStorageCrash(prefix + point, "lineage-87654321\n"))
      end
      for point in
        ["init-rename"; "init-publish"; "remove"; "confirm"].values()
      do
        test(_TestStorageCrash(prefix + point, "lineage-12345678\n"))
      end
    end
    test(_TestStorageCrash("worker-pair-c-generate", "lineage-87654321\n"))
    for point in
      [ "marker"; "created-lock"; "lock"; "generate"; "init-create"
        "init-write"; "init-sync"; "init-close" ].values()
    do
      test(_TestStorageCrash("worker-" + point, "lineage-87654321 1\n"))
    end
    for point in
      ["init-rename"; "init-publish"; "remove"; "confirm"].values()
    do
      test(_TestStorageCrash("worker-" + point, "lineage-12345678 1\n"))
    end
    for point in ["create"; "write"; "sync"; "close"].values() do
      test(_TestStorageCrash("worker-reserve-" + point, "lineage-12345678 2\n"))
    end
    test(_TestStorageCrash("worker-reserve-publish", "lineage-12345678 3\n"))
    test(_TestStorageCrash("worker-reserve-rename", "lineage-12345678 4\n"))
    for point in ["create"; "step"; "flush"; "sync"; "close"].values() do
      test(_TestStorageCrash("worker-publish-" + point, "a=20\n"))
    end
    for point in ["rename"; "confirm"].values() do
      test(_TestStorageCrash("worker-publish-" + point, "a=30\n"))
    end
    for point in ["step"; "close"; "clean"; "sync"].values() do
      test(_TestStorageCrash("worker-recover-" + point, "a=30 b:3=10 8\n"))
    end
    for point in ["rename"; "publish"].values() do
      test(_TestStorageCrash("worker-recover-" + point, "a=30 b:3=10 9\n"))
    end
    for point in
      ["marker"; "lock"; "create"; "write"; "sync"; "close"].values()
    do
      test(_TestStorageCrash("receiver-" + point, "receiver-7654321\n"))
    end
    for point in ["rename"; "publish"; "remove"; "confirm"].values() do
      test(_TestStorageCrash("receiver-" + point, "receiver-1234567\n"))
    end
    for point in ["record"; "prepared-record"; "verified"].values() do
      test(_TestStorageCrash("receiver-writer-" + point, "attempt.9.2\n"))
    end
    for point in ["prepared-header"; "prepared-close"].values() do
      test(_TestStorageCrash("receiver-writer-" + point, "committed.2\n"))
    end
    for phase in ["fence-"; "head-"; "abort-"].values() do
      for op in
        ["create"; "write"; "sync"; "close"; "rename"; "publish"].values()
      do
        let mode: String = "receiver-resolve-" + phase + op
        test(_TestStorageCrash(mode, "resolved\n"))
      end
    end
    for point in
      [ "reclaim-aborted"; "reclaim-scratch"; "reclaimed"; "promote"
        "promoted"; "drop-attempt"; "dropped"; "bind-close"; "bind-rename" ]
        .values()
    do
      test(_TestStorageCrash("receiver-resolve-" + point, "resolved\n"))
    end
    for phase in ["prepare-"; "head-"].values() do
      for op in
        ["create"; "write"; "sync"; "close"; "rename"; "publish"].values()
      do
        let mode: String = "receiver-live-" + phase + op
        test(_TestStorageCrash(mode, "committed\n"))
      end
    end
    for point in
      [ "attempt-create"; "attempt-header"; "attempt-record-1"
        "attempt-record-2"; "attempt-trailer"; "attempt-flush"; "attempt-sync"
        "attempt-close"; "attempt-publish"; "decision"; "promote"; "promoted" ]
        .values()
    do
      test(_TestStorageCrash("receiver-live-" + point, "committed\n"))
    end
    for mode in
      [ "wrong"; "bind"; "stop"; "input"; "early"; "partial"; "stale"
        "cancel"; "live"; "vote"; "client"; "save"; "unsaved"; "mismatch" ]
        .values()
    do
      test(_TestReceiverPair(mode))
    end
    test(_TestPairCapture)
    for mode in ["init"; "live"; "restart"; "quota"].values() do
      test(_TestReceiverCommand(mode))
    end
    _RecoveryTests(test)
    _CoordLaunchTests(test)
    _CoordCrashTests(test)

  fun tag _peer_cli(test: pt.PonyTest, usage: String) =>
    for role in ["listen"; "connect"; "status"].values() do
      for port in ["080"; "65536"; "http"].values() do
        test(
          _TestStartup.with_args(
            "word_count",
            "ckpt-" + role + "-" + port,
            ["1"; "checkpoint"; "."; "1"; "s"; role; port],
            usage))
      end
    end
    let bad: Array[(String, Array[String] val)] val =
      [
        ( "duplicate"
        , ["1"; "checkpoint"; "."; "1"; "s"; "status"; "1"; "status"; "0"] )
        ( "order"
        , ["1"; "checkpoint"; "."; "1"; "s"; "status"; "0"; "listen"; "0"] )
        ( "status-port"
        , ["1"; "checkpoint"; "."; "1"; "s"; "connect"; "1"; "status"; "08"] )
        ( "status-missing"
        , ["1"; "checkpoint"; "."; "1"; "s"; "connect"; "1"; "status"] )
        ( "connect-zero"
        , ["1"; "checkpoint"; "."; "1"; "s"; "connect"; "0"; "status"; "0"] )
        ("zero", ["1"; "checkpoint"; "."; "1"; "s"; "connect"; "0"])
        ("role", ["1"; "checkpoint"; "."; "1"; "s"; "other"; "1"])
        ("missing", ["1"; "checkpoint"; "."; "1"; "s"; "listen"])
        ("extra", ["1"; "checkpoint"; "."; "1"; "s"; "listen"; "0"; "x"])
        ("dir", ["1"; "checkpoint"; ""; "1"; "s"; "listen"; "0"])
        ("interval", ["1"; "checkpoint"; "."; "0"; "s"; "connect"; "1"])
        ("stream", ["1"; "checkpoint"; "."; "1"; ""; "listen"; "0"])
        ("mode", ["1"; "bad"; "."; "1"; "s"; "listen"; "0"])
      ]
    for (name', args) in bad.values() do
      let label: String = "ckpt-peer-" + name'
      test(_TestStartup.with_args("word_count", label, args, usage))
    end

  fun tag _alerts(test: pt.PonyTest) =>
    let program = "alerts_stateless"
    let header = "\x00\x00\x00\x08"
    let zeros = "\x00\x00\x00\x00\x00"
    let upper: String = header + String.from_array([0x40; 0x8f; 0x40]) + zeros
    let lower: String = header + String.from_array([0xc0; 0x8f; 0x40]) + zeros
    let zero: String = header + "\x00\x00\x00" + zeros
    let deposit: String = header + String.from_array([0x40; 0x8f; 0x44]) + zeros
    let debit: String = header + String.from_array([0xc0; 0x8f; 0x44]) + zeros
    let line = "DepositAlert: 1000.5\n"
    test(
      _TestPassthrough(
        "alerts/filter",
        upper + deposit + lower + deposit + debit + zero,
        line + line + "WithdrawalAlert: -1000.5\n",
        6 where program = program))
    test(
      _TestPassthrough(
        "alerts/quiet", lower + zero + upper, "", 3 where program = program))
    let bad = "input / decode failed"
    let positive: String = header + String.from_array([0x7f; 0xf0; 0]) + zeros
    let negative: String = header + String.from_array([0xff; 0xf0; 0]) + zeros
    for (label, frame) in
      [ as (String, String): ("short", "\x00\x00\x00\x071234567")
        ("long", "\x00\x00\x00\x09123456789")
        ("nan", header + String.from_array([0x7f; 0xf8; 0x00]) + zeros)
        ("positive-infinity", positive)
        ("negative-infinity", negative) ].values()
    do
      test(
        _TestPassthrough(
          "alerts/" + label, frame, "", bad where program = program))
    end

  fun tag _windows(test: pt.PonyTest) =>
    let program = "alerts_windowed"
    let prefix = "windows/"
    let deposits: String val = _payment('a', 0, 600).repeat_str(5)
    test(
      _TestPassthrough(
        prefix + "status",
        deposits,
        "DepositAlert for a: 3000\n",
        5 where program = program, mode = "status"))
    test(
      _TestPassthrough(
        prefix + "status-count",
        deposits,
        "DepositAlert for a: 2400\n",
        5 where program = program, mode = "count-status"))
    let start = _payment('a', 0, 1000)
    let last = _payment('a', 4_999_999_999, 1001)
    let next = _payment('a', 5_000_000_000, -2001)
    let first = "DepositAlert for a: 2001\n"
    let second = "WithdrawalAlert for a: -2001\n"
    test(
      _TestPassthrough(
        prefix + "boundary",
        start + last + next,
        first + second,
        4,
        (first.size(), last) where program = program))
    test(
      _TestPassthrough(
        prefix + "quiet",
        _payment('a', 0, 2000) + _payment('z', 0, -2000),
        "",
        2 where program = program))
    test(
      _TestPassthrough(
        prefix + "independent",
        start + _payment('b', 0, -1999) + last + _payment('b', 0, 1),
        first,
        4 where program = program))
    let high = _payment('a', 0, 2001)
    let initial: String val = start + _payment('a', 5_000_000_000, 1000)
    let crossed = _payment('a', 5_000_000_001, 1)
    let removed = _payment('a', 7_000_000_000, -2001)
    let fresh = _payment('a', 7_000_000_000, 3000)
    test(
      _TestPassthrough(
        prefix + "ephemeral",
        initial + crossed + removed + fresh,
        first + second + "DepositAlert for a: 3000\n",
        5 where program = program, mode = "ephemeral"))
    test(
      _TestPassthrough(
        prefix + "sliding",
        _payment('a', 2_000_000_000, 2001),
        "DepositAlert for a: 2001 ending 4999999999\n" +
          "DepositAlert for a: 2001 ending 6999999999\n",
        1 where program = program, mode = "sliding"))
    let late: String val = start + last + next + high
    test(
      _TestPassthrough(
        prefix + "drop", late, first + second, 4 where program = program))
    test(
      _TestPassthrough(
        prefix + "fire",
        late,
        first + first + second,
        4 where program = program, mode = "fire"))
    test(
      _TestPassthrough(
        prefix + "oldest",
        late,
        first,
        4 where program = program, mode = "oldest"))
    let zero = _payment('a', 0, 0)
    test(
      _TestPassthrough(
        prefix + "count",
        high + zero + zero + zero + next,
        first + second,
        5 where program = program, mode = "count"))
    test(
      _TestPassthrough(
        prefix + "count-timer",
        high,
        first + second,
        2,
        (first.size(), next) where program = program, mode = "count"))
    test(
      _TestPassthrough(
        prefix + "truncated",
        high + "\x00",
        "",
        "input / truncated frame" where program = program))
    test(
      _TestPassthrough(
        prefix + "idle",
        high,
        first + second,
        2,
        (first.size(), next) where program = program, pause = 1))
    test(
      _TestPassthrough(
        prefix + "timestamp",
        _payment('a', U64.max_value(), 0),
        "",
        "stage 1 / Total / timestamp out of range" where program = program))
    // A partial frame spans multiple sweeps. Each sweep must preserve
    // the remaining deadline even when the header becomes complete.
    test(
      _TestPassthrough(
        prefix + "partial",
        high + _payment('b', 5_000_000_000, 0) + "\x00",
        first,
        _AwaitInput,
        (first.size(), "\x00\x00\x11") where program = program, pause = 2))
    let oversized: String val = "\x00\x00\x00\x12" + high.trim(4) + "x"
    for (label, input) in
      [ as (String, String): ("user", _payment('A', 0, 1))
        ("short", "\x00\x00\x00\x01a")
        ("upper", _payment('{', 0, 1))
        ("long", oversized)
        ("pos-inf", _payment('z', 0, F64.from_bits(0x7ff0000000000000)))
        ("neg-inf", _payment('z', 0, F64.from_bits(0xfff0000000000000)))
        ("nan", _payment('z', 0, F64.from_bits(0x7ff8000000000000))) ].values()
    do
      test(
        _TestPassthrough(
          prefix + label, input, "", "input / decode failed"
          where program = program))
    end

  fun tag _payment(user: U8, timestamp: U64, amount: F64): String =>
    "\x00\x00\x00\x11" + _PaymentBody(user, timestamp, amount)

  fun tag _pairs(test: pt.PonyTest) =>
    let program = "alerts_local_aggregations"
    let a = "\x00\x00\x00\x01a"
    let b = "\x00\x00\x00\x01b"
    let inputs: String = a + b + a + a + b + a + b
    let lines = "a 2\nb 2\na 4\n"
    let all = "b 2\na 4\na 6\n"
    test(
      _TestPassthrough(
        "pairs/all", inputs, all, 7 where program = program, mode = "all"))
    test(
      _TestPassthrough(
        "pairs/collect", inputs, all, 7
        where program = program, mode = "all", paired = true))
    test(
      _TestPassthrough("pairs/local", inputs, lines, 7 where program = program))
    test(
      _TestPassthrough(
        "pairs/peer", inputs, lines, 7 where program = program, paired = true))
    test(
      _TestPassthrough(
        "pairs/quiet", a + b, "", 2 where program = program, paired = true))
    let z = "\x00\x00\x00\x01z"
    test(
      _TestPassthrough("pairs/last", z + z, "z 2\n", 2 where program = program))
    for (label, frame) in
      [ as (String, String): ("invalid", "\x00\x00\x00\x01A")
        ("empty", "\x00\x00\x00\x00")
        ("long", "\x00\x00\x00\x02ab")
        ("above", "\x00\x00\x00\x01{") ].values()
    do
      test(
        _TestPassthrough(
          "pairs/" + label, frame, "", "input / decode failed"
          where program = program))
    end
    let usage =
      "usage: alerts_local_aggregations SINK_PORT [all] [listen|connect PORT]\n"
    test(_TestStartup.with_args(program, "role", ["1"; "other"; "2"], usage))
    test(_TestStartup.with_args(program, "peer", ["1"; "connect"; "0"], usage))

  fun tag _totals(test: pt.PonyTest) =>
    let program = "alerts_stateful"
    let header = "\x00\x00\x00\x0a"
    let high = "\x00\x00\x00\x00\x00\x00"
    let a0: String = header + "a\x00"
    let a1: String = header + "a\x01"
    let z0: String = header + "z\x00"
    let one: String = high + "\x00\x01"
    let first: String = a0 + high + "\x01\x02"
    let second: String = a1 + high + "\x00\x05"
    let third: String = z0 + high + "\x00\x07"
    test(
      _TestPassthrough(
        "totals/rekey",
        first + second + third + a0 + one + a1 + high + "\x00\x00",
        "a 0 258 258\na 1 5 263\nz 0 7 7\na 0 259 264\na 1 5 264\n",
        5 where program = program))

    let frames = recover trn String end
    let lines = recover trn String end
    for user in "abcdefghijklmnopqrstuvwxyz".values() do
      frames.append(header)
      frames.push(user)
      frames.push(0)
      frames.append(one)
      frames.append(header)
      frames.push(user)
      frames.push(1)
      frames.append(one)
      lines.push(user)
      lines.append(" 0 1 1\n")
      lines.push(user)
      lines.append(" 1 1 2\n")
    end
    test(
      _TestPassthrough(
        "totals/all-accounts",
        consume frames,
        consume lines,
        52 where program = program))

    let max = String.from_array([255; 255; 255; 255; 255; 255; 255; 255])
    let line = "a 0 18446744073709551615 18446744073709551615\n"
    test(
      _TestPassthrough(
        "totals/account-overflow",
        a0 + max,
        line,
        "stage 1 / Account / computation failed",
        (line.size(), a0 + one) where program = program))
    test(
      _TestPassthrough(
        "totals/user-overflow",
        a0 + max,
        line,
        "stage 2 / User / computation failed",
        (line.size(), a1 + one) where program = program))

    for (label, frame) in
      [ as (String, String): ("short", "\x00\x00\x00\x09a" + one)
        ("long", "\x00\x00\x00\x0ba\x00" + one + "\x00")
        ("below", header + "\x60\x00" + one)
        ("above", header + "{\x00" + one)
        ("account", header + "a\x02" + one) ].values()
    do
      test(
        _TestPassthrough(
          "totals/" + label, frame, "", "input / decode failed"
          where program = program))
    end

  fun tag _keyed(test: pt.PonyTest) =>
    let invalid = "Typed / Input / config / stage 1 / Sum / max_keys"
    test(_TestStartup("typed", "zero-keys", invalid + " must be positive\n"))
    let one = "\x00\x00\x00\x01x"
    let first = "\x00\x00\x00\x01!"
    let more = "\x00\x00\x00\x00\x00\x00\x00\x02ab"
    let output: String val = first + "\x00\x00\x00\x00!\x00\x00\x00\x02!"
    let extra = "\x00\x00\x00\x03abc"
    test(
      _TestPassthrough(
        "key-limit",
        one + more + one + extra + one,
        output + "\x00\x00\x00\x02!",
        "stage 1 / Sum / key limit 3"
        where program = "typed"))
    test(
      _TestPassthrough(
        "stage-failure",
        one + "\x00\x00\x00\x04abcd" + one,
        first,
        "stage 1 / Sum / computation failed" where program = "typed"))

    let header = "\x00\x00\x00\x05"
    let a: String val = header + "a\x00\x00\x00\x02"
    let b: String val = header + "b\x00\x00\x00\x03"
    let again: String val = header + "a\x00\x00\x00\x05"
    let total = "\x00\x00\x00\x09"
    let high = "\x00\x00\x00\x00"
    let prefix: String val = total + "a" + high
    let two: String val = prefix + "\x00\x00\x00\x02"
    let three: String val = total + "b" + high + "\x00\x00\x00\x03"
    let seven: String val = prefix + "\x00\x00\x00\x07"
    test(
      _TestPassthrough(
        "alphabet", a + b + again, two + three + seven, 3
        where program = "alphabet"))
    let z: String val = header + "z"
    let last: String val = total + "z"
    let max = String.from_array([255; 255; 255; 255])
    test(
      _TestPassthrough(
        "wide",
        z + high + z + max + z + "\x00\x00\x00\x01",
        (last + high + high) + (last + high + max) +
          (last + "\x00\x00\x00\x01" + high),
        3 where program = "alphabet"))
    test(_TestPassthrough("no-votes", "", "", 0 where program = "alphabet"))
    let letters = "abcdefghijklmnopqrstuvwxyza"
    let votes = recover trn String end
    let results = recover trn String end
    var i: USize = 0
    for letter in letters.values() do
      votes.append(header)
      votes.push(letter)
      votes.append("\x00\x00\x00\x01")
      results.append(total)
      results.push(letter)
      results.append("\x00\x00\x00\x00\x00\x00\x00")
      results.push(if i == 26 then 2 else 1 end)
      i = i + 1
    end
    test(
      _TestPassthrough(
        "all-letters", consume votes, consume results, 27
        where program = "alphabet"))
    let bad = "input / decode failed"
    test(
      _TestPassthrough(
        "below-a", header + "\x60" + high, "", bad where program = "alphabet"))
    test(
      _TestPassthrough(
        "uppercase", a + header + "A" + high + b, two, bad
        where program = "alphabet"))
    test(
      _TestPassthrough(
        "above-z", header + "{" + high, "", bad where program = "alphabet"))
    test(
      _TestPassthrough(
        "short-vote", "\x00\x00\x00\x04a123", "", bad
        where program = "alphabet"))
    test(
      _TestPassthrough(
        "long-vote", "\x00\x00\x00\x06a12345", "", bad
        where program = "alphabet"))

  fun tag _short_frames(test: pt.PonyTest) =>
    let program = "short_frames"
    let truncated = "input / truncated frame"
    test(
      _TestPassthrough(
        "custom", "F\x02abF\x00F\x01c", "ab\n\nc\n", 3 where program = program))
    test(
      _TestPassthrough(
        "bad-marker", "F\x01aX\x00", "a\n", "input / invalid header"
        where program = program))
    test(
      _TestPassthrough(
        "short-header", "F", "", truncated where program = program))
    test(
      _TestPassthrough(
        "absent-body", "F\x01", "", truncated where program = program))
    let size = "Typed / Input / config / header size must be 1 to 1048576\n"
    test(_TestStartup("typed", "zero-header", size))
    test(_TestStartup("typed", "large-header", size))

primitive \nodoc\ _PaymentBody
  fun apply(user: U8, timestamp: U64, amount: F64): String =>
    let frame = recover trn String(17) end
    frame.push(user)
    for value in [timestamp; amount.bits()].values() do
      var shift: U64 = 64
      while shift > 0 do
        shift = shift - 8
        frame.push((value >> shift).u8())
      end
    end
    consume frame

class \nodoc\ iso _TestTranscript is pt.UnitTest
  fun name(): String => "transcript/fragmented-ready-and-limit"

  fun apply(h: pt.TestHelper) =>
    let split = _Transcript(6)
    h.assert_true(split.startup("rea") is None)
    match split.startup("dy\nextra")
    | let prefix: String => h.assert_eq[String]("ready\n", prefix)
    else h.fail("lost readiness at the limit")
    end
    h.assert_true(split.overflow())
    h.assert_true(split.startup("\n") is None)

    let lines = _Transcript
    h.assert_true(lines.startup("address\nready\n") isnt None)
    h.assert_true(lines.startup("third\n") is None)
    h.assert_eq[String]("address\nready\nthird\n", lines.string())

    let out = _Transcript(6)
    out.append("rea")
    h.assert_false(out.starts_with("ready\n"))
    out.append("dy\n")
    h.assert_true(out.starts_with("ready\n"))
    h.assert_false(out.overflow())
    out.append("x")
    h.assert_true(out.overflow())
    h.assert_eq[String]("ready\n", out.string())

class \nodoc\ iso _TestWorker is pt.UnitTest
  let _mode: String
  let _expected: _Outcome

  new iso create(mode: String, expected: _Outcome) =>
    _mode = mode
    _expected = expected

  fun name(): String => "integration/worker/" + _mode

  fun apply(h: pt.TestHelper) ? =>
    let runner = h.env.args(0)?
    let file =
      if _mode == "missing" then files.Path.join(runner, "absent")
      else files.Path.join(files.Path.dir(runner), "fixture")
      end
    let path = files.FilePath(files.FileAuth(h.env.root), file)
    let expected = _expected
    let mode = _mode
    let startup =
      if mode == "silent" then time.Nanos.from_millis(200)
      elseif mode == "hang" then time.Nanos.from_seconds(30)
      else time.Nanos.from_seconds(10)
      end
    let timeout =
      if _mode == "hang" then time.Nanos.from_millis(200)
      else time.Nanos.from_seconds(5)
      end
    h.long_test(time.Nanos.from_seconds(25))
    let report: _Report =
      {(actual, out, err, status) =>
        h.assert_true(
          expected is actual,
          mode + " expected " + _Label(expected) + ", got " +
            _Label(actual) + " " + status.string() + " stdout bytes " +
            out.size().string() + " stderr bytes " + err.size().string())
        _CheckFixture(h, mode, status, out, err)
        h.complete(true)
      }
    let worker =
      _Worker(h.env, path, [mode], startup, timeout, report, mode == "signal")
    h.dispose_when_done(worker)

primitive \nodoc\ _Label
  fun apply(result: _Outcome): String =>
    match \exhaustive\ result
    | _Success => "success"
    | _Missing => "missing executable"
    | _EarlyExit => "exit before readiness"
    | _BadExit => "failure after readiness"
    | _Mismatch => "unexpected output"
    | _Overflow => "output limit exceeded"
    | _StartupTimeout => "startup timeout"
    | _RunTimeout => "timeout after readiness"
    | let err: proc.ProcessError =>
      if err.error_type is proc.WaitpidError then "child cleanup unverified"
      else err.string()
      end
    end

primitive \nodoc\ _CheckFixture
  fun apply(
    h: pt.TestHelper,
    mode: String,
    status: _Status,
    out: String,
    err: String)
  =>
    match mode
    | "signal" | "hang" | "silent" =>
      match status
      | let signal: proc.Signaled => h.assert_true(signal.signal() > 0)
      else h.fail(status.string())
      end
    | "missing" =>
      match status
      | let e: proc.ProcessError =>
        h.assert_true(e.error_type is proc.ExecutableNotFound)
      else h.fail(status.string())
      end
    else
      match status
      | let exit: proc.Exited =>
        let code: I32 =
          match mode
          | "watchdog" => 3
          | "read-error" => 4
          | "fail" => 7
          else 0
          end
        h.assert_eq[I32](code, exit.exit_code())
      else h.fail(status.string())
      end
    end

    let echo = "ready\nhello\n"
    let drained = "drained\n"
    (let stdout, let stderr) =
      match mode
      | "early" | "silent" | "missing" | "watchdog" => ("", "")
      | "hang" => ("ready\n", "")
      | "read-error" => (echo, "")
      | "short" => ("ready\nhello", drained)
      | "short-err" => (echo, "drained")
      | "extra" => (echo + "extra\n", drained)
      | "stderr" => (echo, drained + "extra\n")
      | "overflow" => (echo + "A".repeat_str(4096 - echo.size()), drained)
      | "stderr-overflow" =>
        (echo, drained + "A".repeat_str(4096 - drained.size()))
      else (echo, drained)
      end
    _CheckStream(h, "stdout", stdout, out)
    _CheckStream(h, "stderr", stderr, err)

primitive \nodoc\ _CheckStream
  fun apply(
    h: pt.TestHelper,
    name: String,
    expected: String,
    actual: String)
  =>
    if expected == actual then return end
    var offset: USize = 0
    try
      while expected(offset)? == actual(offset)? do offset = offset + 1 end
    end
    h.fail(
      name + " differs at byte " + offset.string() + ", expected " +
        expected.size().string() + " bytes, got " + actual.size().string())
