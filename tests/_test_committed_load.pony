use files = "files"
use fmt = "format"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestCommittedLoad is pt.UnitTest
  fun name(): String => "integration/committed-launch/load"

  fun apply(h: pt.TestHelper) ? =>
    let intervals =
      match \exhaustive\ _LoadIntervals.read(h)
      | let count: USize => count
      | None => return
      end
    let load = _CommittedLoad(intervals)
    let root =
      files.FilePath.mkdtemp(files.FileAuth(h.env.root), "/tmp/fitz-load-")?
    h.long_test(time.Nanos.from_seconds(if intervals > 2 then 600 else 55 end))
    h.dispose_when_done(_LaunchExample(h, root, load))

class \nodoc\ val _CommittedLoad
  """
  On the first run each interval has one frame with three results and one
  with none. On restart the worker checkpoints each new frame separately.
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
        .> append(_record(1, frame, frame, "61"))
        .> append(_record(2, frame, k, "62"))
        .> append(_record(3, frame, frame + 1, "61"))
      k = k + 1
    end
    input = consume lines
    _rows = consume rows
    let next = (n * 2) + 1
    _extra =
      "interval 2 " + (n + 1).string() + " " + next.string() + " 2\n" +
      _record(1, next, n + 1, "62") + _record(2, next, next, "61") +
      "interval 2 " + (n + 2).string() + " " + (next + 1).string() + " 0\n"

  fun tag _record(i: USize, frame: USize, count: USize, key: String): String =>
    let hex: String val =
      fmt.Format.int[USize](count, fmt.FormatHexSmallBare where prec = 16)
    "record " + i.string() + " " + frame.string() + " " + i.string() +
      " " + hex + key + "\n"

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
