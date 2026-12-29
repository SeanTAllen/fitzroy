use pt = "pony_test"
use random = "random"

class \nodoc\ iso _TestSeededRecovery is pt.UnitTest
  let _fault: String

  new iso create(fault: String) => _fault = fault

  fun name(): String => "integration/coord/seeded/" + _fault

  fun apply(h: pt.TestHelper) ? =>
    let seed =
      try _RecoverySeed(h.env.vars)?
      else
        h.fail("FITZROY_TEST_SEED must be a decimal U64 without leading zeros")
        return
      end
    h.log("FITZROY_TEST_SEED=" + seed.string())
    let frames = _RecoveryWords(seed)
    let rounds = _RecoveryRounds(frames, _fault)?
    _TestPair(name(), rounds).apply(h)?

primitive \nodoc\ _RecoverySeed
  fun apply(vars: Array[String] val): U64 ? =>
    let prefix = "FITZROY_TEST_SEED="
    for entry in vars.values() do
      if entry.at(prefix) then
        let text = entry.trim(prefix.size())
        let seed = text.u64()?
        if seed.string() != text then error end
        return seed
      end
    end
    42

primitive \nodoc\ _RecoveryWords
  fun apply(seed: U64): Array[String] val =>
    let rng = random.Rand.from_u64(seed)
    let n = rng.int[USize](6) + 3
    let frames = recover iso Array[String](n) end
    frames.push("A b a")
    frames.push("")
    while frames.size() < n do
      let words = recover iso String end
      var count = rng.int[USize](8) + 1
      while count > 0 do
        if words.size() > 0 then words.push(' ') end
        words.push(if rng.int(4) == 0 then 'b' else 'a' end)
        count = count - 1
      end
      frames.push(consume words)
    end
    consume frames

primitive \nodoc\ _RecoveryRounds
  fun apply(frames: Array[String] val, fault: String): Array[_Round] val ? =>
    let n = frames.size().u64()
    var a: U64 = 0
    var b: U64 = 0
    let rows = recover iso String end
    for frame in frames.values() do
      for byte in frame.values() do
        match byte
        | 'A' | 'a' =>
          a = a + 1
          rows.append("a, " + a.string() + "\n")
        | 'b' =>
          b = b + 1
          rows.append("b, " + b.string() + "\n")
        | ' ' => None
        else error
        end
      end
    end
    let output: String val = consume rows
    let probe: String val =
      "a, " + (a + 1).string() + "\nb, " + (b + 1).string() + "\n"
    let blocked = _Round(0, n, frames, [], output where fault' = fault)
    // A failed promotion leaves a durable decision, even without an ACK.
    let retry =
      match fault
      | "sink-current" => _Round(n, n, ["a b"], [n + 1], probe)
      | "source-pending" | "sink-pending" =>
        let replay = recover iso Array[String](frames.size() + 1) end
        replay.append(frames)
        replay.push("a b")
        _Round(
          0,
          n,
          consume replay,
          [n; n + 1],
          output + probe
          where pause' = n)
      else error
      end
    [blocked; retry; _Round(n + 1, n, [], [], "")]

class \nodoc\ iso _TestRecoveryRounds is pt.UnitTest
  fun name(): String => "coord/seeded/rounds"

  fun apply(h: pt.TestHelper) ? =>
    h.assert_eq[U64](42, _RecoverySeed([])?)
    h.assert_eq[U64](0, _RecoverySeed(["FITZROY_TEST_SEED=0"])?)
    for bad in [""; "00"; "-1"; "18446744073709551616"].values() do
      try
        _RecoverySeed(["FITZROY_TEST_SEED=" + bad])?
        h.fail("accepted invalid seed " + bad)
      end
    end
    let frames: Array[String] val = ["A b a"; ""; "b"]
    let writes = "a, 1\nb, 1\na, 2\nb, 2\n"
    let probe = "a, 3\nb, 3\n"
    let early = _RecoveryRounds(frames, "sink-pending")?
    let late = _RecoveryRounds(frames, "sink-current")?
    for rounds in [early; late].values() do
      h.assert_eq[String](writes, rounds(0)?.output)
      h.assert_eq[U64](3, rounds(0)?.every)
      h.assert_eq[U64](4, rounds(2)?.base)
      h.assert_eq[USize](0, rounds(2)?.frames.size())
    end
    h.assert_eq[U64](0, early(1)?.base)
    h.assert_eq[String](writes + probe, early(1)?.output)
    h.assert_array_eq[U64]([3; 4], early(1)?.acks)
    h.assert_eq[U64](3, late(1)?.base)
    h.assert_eq[String](probe, late(1)?.output)
    h.assert_array_eq[U64]([4], late(1)?.acks)
    let sample = _RecoveryWords(42)
    h.assert_array_eq[String](sample, _RecoveryWords(42))
    var length_changed = false
    var words_changed = false
    var seed: U64 = 0
    while seed < 16 do
      let other = _RecoveryWords(seed)
      h.assert_true((other.size() >= 3) and (other.size() <= 8))
      if other.size() != sample.size() then length_changed = true end
      if other(2)? != sample(2)? then words_changed = true end
      seed = seed + 1
    end
    h.assert_true(length_changed)
    h.assert_true(words_changed)
    h.assert_eq[String]("", sample(1)?)
    h.assert_true(sample(sample.size() - 1)?.size() > 0)
