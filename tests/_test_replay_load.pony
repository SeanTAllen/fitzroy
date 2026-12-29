use pt = "pony_test"

class \nodoc\ iso _TestReplayLoad is pt.UnitTest
  fun name(): String => "integration/coord/load"

  fun apply(h: pt.TestHelper) ? =>
    let intervals =
      match \exhaustive\ _LoadIntervals.read(h)
      | let count: USize => count
      | None => return
      end
    let seconds: U64 = if intervals > 2 then 600 else 45 end
    _TestPair("load", _LoadRounds(intervals), seconds).apply(h)?

primitive \nodoc\ _LoadIntervals
  fun read(h: pt.TestHelper): (USize | None) =>
    let intervals =
      try _LoadIntervals(h.env.vars)?
      else
        h.fail(
          "FITZROY_LOAD_INTERVALS must be 1 to 1024 in decimal digits " +
            "without leading zeros")
        return None
      end
    h.log("FITZROY_LOAD_INTERVALS=" + intervals.string())
    intervals

  fun apply(vars: Array[String] val): USize ? =>
    let prefix = "FITZROY_LOAD_INTERVALS="
    for entry in vars.values() do
      if entry.at(prefix) then
        let text = entry.trim(prefix.size())
        let n = text.usize()?
        if (n.string() != text) or (n == 0) or (n > 1024) then error end
        return n
      end
    end
    2

primitive \nodoc\ _LoadRounds
  fun apply(intervals: USize): Array[_Round] val =>
    let groups = intervals * 32
    let end_frame = ((groups * 4) + 3).u64()
    let frames = recover iso Array[String]((groups * 4) + 3) end
    let rows = recover iso String end
    let acks = recover iso Array[U64](intervals + 1) end
    var group: USize = 0
    while group <= groups do
      // Omit the fourth frame of the last group. END must publish a
      // partial checkpoint and the next run must recover both counts.
      frames.push("hot cold hot")
      frames.push("")
      frames.push("hot")
      let base = group * 4
      rows.append("hot, " + (base + 1).string() + "\n")
      rows.append("cold, " + (group + 1).string() + "\n")
      rows.append("hot, " + (base + 2).string() + "\n")
      rows.append("hot, " + (base + 3).string() + "\n")
      if group < groups then
        frames.push("hot")
        rows.append("hot, " + (base + 4).string() + "\n")
        if ((base + 4) % 128) == 0 then acks.push((base + 4).u64()) end
      end
      group = group + 1
    end
    acks.push(end_frame)
    let first =
      _Round(
        0,
        128,
        consume frames,
        consume acks,
        consume rows
        where pause' = 128)
    let probe: String val =
      "cold, " + (groups + 2).string() + "\nhot, " + (end_frame + 1).string() +
        "\n"
    let last = end_frame + 1
    [ first
      _Round(end_frame, 128, ["cold hot"], [last], probe)
      _Round(last, 128, [], [], "") ]

class \nodoc\ iso _TestLoadRounds is pt.UnitTest
  fun name(): String => "coord/load/rounds"

  fun apply(h: pt.TestHelper) ? =>
    h.assert_eq[USize](2, _LoadIntervals([])?)
    h.assert_eq[USize](1, _LoadIntervals(["FITZROY_LOAD_INTERVALS=1"])?)
    h.assert_eq[USize](1024, _LoadIntervals(["FITZROY_LOAD_INTERVALS=1024"])?)
    for bad in [""; "0"; "01"; "1025"; "18446744073709551616"].values() do
      try
        _LoadIntervals(["FITZROY_LOAD_INTERVALS=" + bad])?
        h.fail("accepted invalid interval count " + bad)
      end
    end
    let rounds = _LoadRounds(2)
    let first = rounds(0)?
    h.assert_eq[USize](259, first.frames.size())
    h.assert_array_eq[String](
      ["hot cold hot"; ""; "hot"; "hot"], first.frames.trim(0, 4))
    h.assert_array_eq[String](
      ["hot cold hot"; ""; "hot"], first.frames.trim(256))
    h.assert_array_eq[U64]([128; 256; 259], first.acks)
    h.assert_eq[U64](128, first.pause)
    h.assert_true(first.output.at("hot, 1\ncold, 1\nhot, 2\nhot, 3\nhot, 4\n"))
    let suffix = "hot, 257\ncold, 65\nhot, 258\nhot, 259\n"
    h.assert_true(first.output.at(suffix, -suffix.size().isize()))
    h.assert_eq[USize](324, first.output.count("\n"))
    h.assert_eq[U64](259, rounds(1)?.base)
    h.assert_eq[String]("cold, 66\nhot, 260\n", rounds(1)?.output)
    h.assert_eq[U64](260, rounds(2)?.base)
    h.assert_eq[USize](0, rounds(2)?.acks.size())
