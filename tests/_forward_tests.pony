use pt = "pony_test"

primitive \nodoc\ _ForwardTests
  fun apply(test: pt.PonyTest, large: String) =>
    let program = "multi_worker_forwarding"
    let input =
      String.from_array([0; 0; 0; 2; 255; 0; 0; 0; 0; 0; 0; 0; 0; 1; 'z'])
    let expected =
      String.from_array([255; 0; 0; 0; 0; 0; 0; 0; 0; 0; 'z'; 0; 0; 0; 0])
    let body = large.trim(0, 1_048_572)
    for paired in [false; true].values() do
      let mode = if paired then "pair" else "local" end
      test(
        _TestPassthrough(
          "forward/status/" + mode, input, expected, 3
          where program = program, paired = paired, mode = "status"))
      test(
        _TestPassthrough(
          "forward/bytes/" + mode, input, expected, 3
          where program = program, paired = paired))
      test(
        _TestPassthrough(
          "forward/maximum/" + mode,
          String.from_array([0; 15; 255; 252]) + body,
          body + "\x00\x00\x00\x00",
          1 where program = program, paired = paired))
      let overflow: String val =
        String.from_array([0; 15; 255; 253]) + large.trim(0, 1_048_573)
      test(
        _TestPassthrough(
          "forward/status/overflow/" + mode,
          overflow,
          "",
          "output / record too large"
          where program = program, paired = paired, mode = "status"))
      test(
        _TestPassthrough(
          "forward/overflow/" + mode,
          overflow,
          "",
          "output / record too large" where program = program, paired = paired))
    end
    test(
      _TestPassthrough(
        "forward/truncated",
        "\x00\x00\x00\x02a",
        "",
        "input / truncated frame" where program = program))

    let usage: String val =
      "usage: multi_worker_forwarding SINK_PORT " +
      "[listen|connect PEER_PORT] [status PORT]\n"
    test(_TestStartup.with_args(program, "missing", [], usage))
    test(_TestStartup.with_args(program, "zero", ["0"], usage))
    test(_TestStartup.with_args(program, "leading", ["01"], usage))
    test(_TestStartup.with_args(program, "arity", ["1"; "listen"], usage))
    test(_TestStartup.with_args(program, "role", ["1"; "other"; "1"], usage))
    test(_TestStartup.with_args(program, "peer", ["1"; "connect"; "0"], usage))
    test(
      _TestStartup.with_args(program, "port", ["1"; "listen"; "65536"], usage))
    test(_TestStartup.with_args(program, "status", ["1"; "status"], usage))
    test(
      _TestStartup.with_args(
        program, "status-port", ["1"; "status"; "65536"], usage))
    test(
      _TestStartup.with_args(
        program, "status-pair", ["1"; "connect"; "0"; "status"; "0"], usage))
