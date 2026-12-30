use f = "../fitzroy"
use files = "files"
use fmt = "format"
use pt = "pony_test"
use random = "random"
use time = "time"

class \nodoc\ iso _TestCommittedLoad is pt.UnitTest
  fun name(): String => "integration/committed-launch/load"

  fun apply(h: pt.TestHelper) ? =>
    let intervals =
      match \exhaustive\ _LoadIntervals.read(h)
      | let count: USize => count
      | None => return
      end
    _CommittedLoad(intervals).launch(h)?

class \nodoc\ iso _TestSeededCommittedLoad is pt.UnitTest
  fun name(): String => "integration/committed-launch/seeded"

  fun apply(h: pt.TestHelper) ? =>
    let seed =
      try f.Main.make().test_seed(h.env.vars)?
      else
        h.fail("FITZROY_TEST_SEED must be a decimal U64 without leading zeros")
        return
      end
    h.log("FITZROY_TEST_SEED=" + seed.string())
    _CommittedLoad.words(_LoadWords(seed))?.launch(h)?

// Each letter represents one word. The first pair forces the interval
// sequence and the output number within a frame to differ.
primitive \nodoc\ _LoadWords
  fun apply(seed: U64): Array[String] val =>
    let rng = random.Rand.from_u64(seed)
    let frames = recover iso [as String: "Aba"; "bA"; ""; ""] end
    let pairs = rng.int[USize](6) + 1
    while frames.size() < (4 + (pairs * 2)) do
      let words = recover iso String end
      var left = rng.int[USize](7)
      while left > 0 do
        words.push(
          match rng.int[USize](8)
          | 0 => 'b'
          | 1 => 'B'
          | 2 | 3 | 4 => 'a'
          else 'A'
          end)
        left = left - 1
      end
      frames.push(consume words)
    end
    frames.push("")
    frames.push("Bb")
    consume frames

class \nodoc\ val _CommittedLoad
  """
  The first run checkpoints each pair of frames. The fixed load produces
  three results from the first frame only. The seeded load varies both
  frames. On restart the worker checkpoints each new frame separately.
  The first produces two results. The second produces none.
  """
  let intervals: USize
  let input: String
  let _rows: String
  let _extra: String

  new val create(n: USize) =>
    intervals = n
    let lines = recover trn String end
    let rows = recover trn String end
    var k: USize = 1
    while k <= n do
      lines.append("a b a\n!\n")
      let frame = (k * 2) - 1
      rows
        .> append("interval 1 " + k.string() + " " + (k * 2).string() + " 3\n")
        .> append(_record(1, frame, 1, frame, "61"))
        .> append(_record(2, frame, 2, k, "62"))
        .> append(_record(3, frame, 3, frame + 1, "61"))
      k = k + 1
    end
    input = consume lines
    _rows = consume rows
    _extra = _restart(n, n * 2, n)

  new val words(frames: Array[String] val) ? =>
    if (frames.size() == 0) or ((frames.size() % 2) != 0) then error end
    intervals = frames.size() / 2
    let lines = recover trn String end
    let rows = recover trn String end
    var a: USize = 0
    var b: USize = 0
    var sequence: USize = 0
    for (i, letters) in frames.pairs() do
      let frame = i + 1
      if (i % 2) == 0 then
        sequence = 0
        let count = letters.size() + frames(i + 1)?.size()
        rows.append(
          "interval 1 " + ((i / 2) + 1).string() + " " + (frame + 1).string() +
            " " + count.string() + "\n")
      end
      for (j, key) in letters.array().pairs() do
        if j > 0 then lines.push(' ') end
        lines.push(key)
        sequence = sequence + 1
        match key
        | 'a' | 'A' =>
          a = a + 1
          rows.append(_record(sequence, frame, j + 1, a, "61"))
        | 'b' | 'B' =>
          b = b + 1
          rows.append(_record(sequence, frame, j + 1, b, "62"))
        else error
        end
      end
      lines.push('\n')
    end
    input = consume lines
    _rows = consume rows
    _extra = _restart(intervals, a, b)

  fun tag _restart(n: USize, a: USize, b: USize): String =>
    let next = (n * 2) + 1
    "interval 2 " + (n + 1).string() + " " + next.string() + " 2\n" +
      _record(1, next, 1, b + 1, "62") + _record(2, next, 2, a + 1, "61") +
      "interval 2 " + (n + 2).string() + " " + (next + 1).string() + " 0\n"

  fun tag _record(
    i: USize,
    frame: USize,
    output: USize,
    count: USize,
    key: String)
    : String
  =>
    let hex: String val =
      fmt.Format.int[USize](count, fmt.FormatHexSmallBare where prec = 16)
    "record " + i.string() + " " + frame.string() + " " + output.string() +
      " " + hex + key + "\n"

  fun val launch(h: pt.TestHelper) ? =>
    let root =
      files.FilePath.mkdtemp(files.FileAuth(h.env.root), "/tmp/fitz-load-")?
    h.long_test(time.Nanos.from_seconds(if intervals > 2 then 600 else 55 end))
    h.dispose_when_done(_LaunchExample(h, root, this))

  fun position(first: Bool): String =>
    if first then (intervals * 2).string()
    else ((intervals * 2) + 2).string()
    end

  fun snapshot(id: String, lineage: String, first: Bool): String =>
    let n = position(first)
    "snapshot 1 " + id + " " + n + "\nbinding " + lineage +
      " 6c696e6573 776f72642d746f74616c2f31\n" + _rows +
      (if first then "" else _extra end) + "end " + n + "\n"

class \nodoc\ iso _TestCommittedLoadRows is pt.UnitTest
  fun name(): String => "committed-load/rows"

  fun apply(h: pt.TestHelper) =>
    let load = _CommittedLoad(1)
    h.assert_eq[String]("a b a\n!\n", load.input)
    let rows: String val =
      "binding cluster 6c696e6573 776f72642d746f74616c2f31\n" +
      "interval 1 1 2 3\nrecord 1 1 1 000000000000000161\n" +
      "record 2 1 2 000000000000000162\nrecord 3 1 3 000000000000000261\n"
    h.assert_eq[String](
      "snapshot 1 id 2\n" + rows + "end 2\n",
      load.snapshot("id", "cluster", true))
    h.assert_eq[String](
      "snapshot 1 id 4\n" + rows +
        "interval 2 2 3 2\nrecord 1 3 1 000000000000000262\n" +
        "record 2 3 2 000000000000000361\ninterval 2 3 4 0\nend 4\n",
      load.snapshot("id", "cluster", false))
    let id = "0123456789abcdef0123456789abcdef"
    let full = _CommittedLoad(1024).snapshot(id, id, false)
    h.assert_true(full.contains("record 3 255 3 000000000000010061\n"))
    h.assert_true(full.contains("interval 2 1026 2050 0\nend 2050\n"))
    h.assert_true(full.size() <= 262144)

class \nodoc\ iso _TestSeededLoadRows is pt.UnitTest
  fun name(): String => "committed-load/seeded-rows"

  fun apply(h: pt.TestHelper) ? =>
    let load = _CommittedLoad.words(["Ab"; "aaB"; ""; ""])?
    h.assert_eq[String]("A b\na a B\n\n\n", load.input)
    let rows: String val =
      "binding cluster 6c696e6573 776f72642d746f74616c2f31\n" +
      "interval 1 1 2 5\nrecord 1 1 1 000000000000000161\n" +
      "record 2 1 2 000000000000000162\nrecord 3 2 1 000000000000000261\n" +
      "record 4 2 2 000000000000000361\nrecord 5 2 3 000000000000000262\n" +
      "interval 1 2 4 0\n"
    h.assert_eq[String](
      "snapshot 1 id 4\n" + rows + "end 4\n",
      load.snapshot("id", "cluster", true))
    h.assert_eq[String](
      "snapshot 1 id 6\n" + rows +
        "interval 2 3 5 2\nrecord 1 5 1 000000000000000362\n" +
        "record 2 5 2 000000000000000461\ninterval 2 4 6 0\nend 6\n",
      load.snapshot("id", "cluster", false))
    h.assert_error({()? => _CommittedLoad.words([])? })
    h.assert_error({()? => _CommittedLoad.words(["a"])? })
    h.assert_error({()? => _CommittedLoad.words(["a"; "x"])? })
    let sample = _LoadWords(42)
    h.assert_array_eq[String](sample, _LoadWords(42))
    h.assert_ne[String](
      "|".join(sample.values()), "|".join(_LoadWords(0).values()))
    for seed in [as U64: 0; 42; U64.max_value()].values() do
      let frames = _LoadWords(seed)
      h.assert_true((frames.size() >= 8) and (frames.size() <= 18))
      h.assert_true(frames(0)?.size() > 1)
      h.assert_true(frames(1)?.size() > 1)
      h.assert_eq[String]("", frames(2)?)
      h.assert_eq[String]("", frames(3)?)
      h.assert_eq[String]("", frames(frames.size() - 2)?)
      h.assert_true(frames(frames.size() - 1)?.size() > 0)
      for frame in frames.values() do h.assert_true(frame.size() <= 6) end
      _CommittedLoad.words(frames)?
    end
