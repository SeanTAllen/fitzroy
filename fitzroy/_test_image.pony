use crypto = "crypto"
use files = "files"
use pt = "pony_test"

class \nodoc\ _CaptureImage is _ImageOutput
  embed bytes: Array[U8] = Array[U8]
  let _fail: USize
  var writes: USize = 0
  var chunks: Array[ByteSeq] val = []

  new create(fail: USize = 0) => _fail = fail

  fun ref writev(parts: Array[ByteSeq] val): Bool =>
    writes = writes + 1
    if writes == _fail then return false end
    chunks = parts
    for part in parts.values() do
      let data' =
        match \exhaustive\ part
        | let s: String => s.array()
        | let a: _Bytes => a
        end
      bytes.copy_from(data', 0, bytes.size(), data'.size())
    end
    true

  fun data(): _Bytes => bytes.clone()

class \nodoc\ _ReadImage is _ImageInput
  let _bytes: _Bytes
  let _width: USize
  let _fail: USize
  var _offset: USize = 0
  var _errno: files.FileErrNo = files.FileOK
  var reads: USize = 0
  var requested: USize = 0
  var eof: files.FileErrNo = files.FileEOF
  var extra: Bool = false
  var largest: USize = 0

  new create(bytes: _Bytes, width: USize = -1, fail: USize = -1) =>
    _bytes = bytes
    _width = width
    _fail = fail

  fun errno(): files.FileErrNo => _errno

  fun ref read(len: USize): Array[U8] iso^ =>
    reads = reads + 1
    requested = requested + len
    largest = largest.max(len)
    if (_offset == _fail) or (len == 0) then
      _errno = files.FileError
      return recover Array[U8].init(0, len) end
    end
    if _offset == _bytes.size() then
      _errno = eof
      if extra then return recover Array[U8].init(0, 1) end end
      return recover Array[U8] end
    end
    if extra and (eof is files.FileOK) then
      return recover Array[U8].init(0, len + 1) end
    end
    let n = len.min(_width).min(_bytes.size() - _offset)
    let data = _bytes.trim(_offset, _offset + n)
    _offset = _offset + n
    data.clone()

primitive \nodoc\ _ImageFixture
  fun apply(): _Bytes =>
    // Compute the expected digest independently of the Pony writer.
    [ 'F'; 'Z'; 'C'; 'P'; 1; 0; 0; 0; 2; 'v'; '1'
      0; 0; 0; 0; 0; 0; 0; 101
      0; 0; 0; 0; 0; 0; 0; 1
      0; 0; 0; 2; 0; 0; 0; 3; 0; 'k'; 'a'; 'b'; 'c'
      0; 0; 0; 0; 0; 0; 0; 1
      0; 0; 0; 0; 0; 0; 0; 0
      123; 210; 40; 253; 134; 248; 36; 197; 26; 170; 113; 181; 30; 157
      123; 52; 8; 130; 255; 21; 194; 193; 120; 31; 14; 134; 217; 103
      99; 233; 195; 44 ]

  fun changed(offset: USize, byte: U8): _Bytes ? =>
    let data = apply().trim(0, 56).clone()
    data(offset)? = byte
    let body: _Bytes = consume data
    let digest = crypto.Digest.sha256()?
    digest.append(body)?
    _Join([body; digest.final()?])

  fun save(output: _CaptureImage): (_ImageError | None) =>
    match \exhaustive\ _Image.writer(output, "v1", [1; 1], 101)
    | let writer: _ImageWriter =>
      writer.section(1)
      writer.entry("\x00k", ["a"; "bc"])
      writer.section(1)
      writer.entry("", [])
      writer.finish()
    | let problem: _ImageError => problem
    end

  fun load(input: _ReadImage): (_ImageError | None) =>
    let reader =
      match \exhaustive\ _Image.reader(input, "v1", [1; 1])
      | let stream: _ImageReader => stream
      | let problem: _ImageError => return problem
      end
    for _ in [as USize: 1; 2].values() do
      match reader.section()
      | let problem: _ImageError => return problem
      end
      (_, _, let err) = reader.entry()
      match err
      | let problem: _ImageError => return problem
      end
    end
    reader.finish()

class \nodoc\ iso _TestImage is pt.UnitTest
  fun name(): String => "image/format"

  fun apply(h: pt.TestHelper) ? =>
    let sink = _CaptureImage
    let expected = _ImageFixture()
    h.assert_true(_ImageFixture.save(sink) is None)
    h.assert_array_eq[U8](expected, sink.data())
    for width in [as USize: 1; 2; 3; 7; 8; 31; 32; 1024].values() do
      let input = _ReadImage(expected, width)
      let r = _Image.reader(input, "v1", [1; 1]) as _ImageReader
      h.assert_eq[U64](101, r.position())
      h.assert_eq[U64](1, r.section() as U64)
      (let key, let data, let e1) = r.entry()
      h.assert_true(e1 is None)
      h.assert_eq[String]("\x00k", key)
      h.assert_array_eq[U8]("abc".array(), data)
      h.assert_eq[U64](1, r.section() as U64)
      (let key2, let data2, let e2) = r.entry()
      h.assert_true(e2 is None)
      h.assert_eq[String]("", key2)
      h.assert_eq[USize](0, data2.size())
      h.assert_true(r.finish() is None)
      h.assert_true(r.finish() is _ImageOrderError)
    end
    h.for_all[U64](recover pt.Generators.u64() end)(
      {(n, check) ? =>
        let out = _CaptureImage
        let pos = n.max(1)
        let key = n.string()
        let value = (not n).string()
        let left = value.trim(0, n.usize() % value.size())
        let right = value.trim(left.size()).array()
        let w = _Image.writer(out, "x", [2; 1], pos) as _ImageWriter
        check.assert_true(w.section(2) is None)
        (let n1, let w1) = w.entry(key, [left; ""; right])
        check.assert_true(w1 is None)
        check.assert_eq[USize](8 + key.size() + value.size(), n1)
        check.assert_is[ByteSeq](key, out.chunks(1)?)
        check.assert_is[ByteSeq](right, out.chunks(out.chunks.size() - 1)?)
        (_, let w2) = w.entry("b", [key])
        check.assert_true(w2 is None)
        check.assert_true(w.section(1) is None)
        (_, let w3) = w.entry(key, [value])
        check.assert_true(w3 is None)
        check.assert_true(w.finish() is None)
        let input = _ReadImage(out.data(), 1 + (n.usize() % 24))
        let r = _Image.reader(input, "x", [2; 1]) as _ImageReader
        check.assert_eq[U64](pos, r.position())
        check.assert_eq[U64](2, r.section() as U64)
        (let k, let v, let r1) = r.entry()
        check.assert_true(r1 is None)
        check.assert_eq[String](key, k)
        check.assert_array_eq[U8](value.array(), v)
        (let k2, let v2, let r2) = r.entry()
        check.assert_true(r2 is None)
        check.assert_eq[String]("b", k2)
        check.assert_array_eq[U8](key.array(), v2)
        check.assert_eq[U64](1, r.section() as U64)
        (let k3, let v3, let r3) = r.entry()
        check.assert_true(r3 is None)
        check.assert_eq[String](key, k3)
        check.assert_array_eq[U8](value.array(), v3)
        check.assert_true(r.finish() is None)
      })?

class \nodoc\ iso _TestImageLimits is pt.UnitTest
  fun name(): String => "image/limits"

  fun apply(h: pt.TestHelper) ? =>
    let max = _Limits.bytes()
    let key: String val = "k".repeat_str(max)
    let value: String val = "v".repeat_str(max)
    let many: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 65) end
    let output = _CaptureImage
    let w = _Image.writer(output, "x", [1], U64.max_value()) as _ImageWriter
    h.assert_true(w.section(1) is None)
    (let max_n, let max_e) = w.entry(key, [value])
    h.assert_true(max_e is None)
    h.assert_eq[USize](8 + max + max, max_n)
    h.assert_is[ByteSeq](key, output.chunks(1)?)
    h.assert_is[ByteSeq](value, output.chunks(2)?)
    h.assert_true(w.finish() is None)
    let input = _ReadImage(output.data(), 1024)
    let r = _Image.reader(input, "x", [1]) as _ImageReader
    h.assert_eq[U64](U64.max_value(), r.position())
    h.assert_eq[U64](1, r.section() as U64)
    (let k, let v, let re) = r.entry()
    h.assert_true(re is None)
    h.assert_eq[String](key, k)
    h.assert_array_eq[U8](value.array(), v)
    h.assert_true(r.finish() is None)
    h.assert_true(input.requested <= (3 * output.bytes.size()))
    _descriptions(h)?
    _reject(h, key + "x", [])?
    _reject(h, "", [value; "x"])?
    _reject(h, "", many)?
    for offset in [as USize: 5; 27; 31].values() do
      let large = _ReadImage(_ImageFixture.changed(offset, 1)?)
      h.assert_true(_ImageFixture.load(large) is _ImageInvalid)
      h.assert_true(large.largest <= 8)
    end

  fun _descriptions(h: pt.TestHelper) ? =>
    let exact: String val = "x".repeat_str(_Limits.description())
    let chunks: Array[ByteSeq] val =
      recover val Array[ByteSeq].init("v", 64) end
    let capture = _CaptureImage
    let w = _Image.writer(capture, exact, [1], 1) as _ImageWriter
    h.assert_true(w.section(1) is None)
    (_, let we) = w.entry("", chunks)
    h.assert_true(we is None)
    h.assert_true(w.finish() is None)
    let input = _ReadImage(capture.data())
    let r = _Image.reader(input, exact, [1]) as _ImageReader
    h.assert_eq[U64](1, r.section() as U64)
    (_, let value, let re) = r.entry()
    h.assert_true(re is None)
    h.assert_eq[String]("v".repeat_str(64), String.from_array(value))
    h.assert_true(r.finish() is None)
    for description in [""; exact + "x"].values() do
      let unused = _ReadImage([])
      let output = _CaptureImage
      h.assert_true(_Image.reader(unused, description, []) is _ImageInvalid)
      h.assert_true(_Image.writer(output, description, [], 0) is _ImageInvalid)
      h.assert_eq[USize](0, output.writes)
      h.assert_eq[USize](0, unused.reads)
    end

  fun _reject(h: pt.TestHelper, key: String, data: Array[ByteSeq] val) ? =>
    let output = _CaptureImage
    let w = _Image.writer(output, "x", [1], 1) as _ImageWriter
    h.assert_true(w.section(1) is None)
    (_, let err) = w.entry(key, data)
    h.assert_true(err is _ImageInvalid)
    h.assert_true(w.finish() is _ImageInvalid)
    h.assert_eq[USize](2, output.writes)

class \nodoc\ iso _TestImageFailures is pt.UnitTest
  fun name(): String => "image/failures"

  fun apply(h: pt.TestHelper) ? =>
    let data = _ImageFixture()
    var i: USize = 0
    while i < data.size() do
      let cut = _ReadImage(data.trim(0, i))
      h.assert_true(_ImageFixture.load(cut) is _ImageInvalid)
      i = i + 1
    end
    i = 0
    while i <= data.size() do
      h.assert_true(_ImageFixture.load(_ReadImage(data, 1, i)) is _ImageIOError)
      i = i + 1
    end
    h.assert_true(_ImageFixture.load(_ReadImage(data, 0)) is _ImageIOError)
    let excess_read = _ReadImage(data)
    excess_read.extra = true
    excess_read.eof = files.FileOK
    h.assert_true(_ImageFixture.load(excess_read) is _ImageIOError)
    h.assert_eq[USize](1, excess_read.reads)
    let false_eof = _ReadImage(data)
    false_eof.extra = true
    h.assert_true(_ImageFixture.load(false_eof) is _ImageIOError)
    let no_eof = _ReadImage(data)
    no_eof.eof = files.FileOK
    h.assert_true(_ImageFixture.load(no_eof) is _ImageIOError)
    let digest = crypto.Digest.sha256()?
    digest.final()?
    let output = _CaptureImage
    let w = _ImageWriter(output, [], digest)
    h.assert_true(w.header("s", 0) is _ImageDigestError)
    h.assert_true(w.finish() is _ImageDigestError)
    h.assert_eq[USize](0, output.writes)
    let extra = _ReadImage(_Join([data; "!"]))
    h.assert_true(_ImageFixture.load(extra) is _ImageInvalid)
    for offset in [as USize: 0; 4; 8; 18].values() do
      let invalid = _ReadImage(_ImageFixture.changed(offset, 0)?)
      h.assert_true(_ImageFixture.load(invalid) is _ImageInvalid)
    end
    let excess = _ReadImage(_ImageFixture.changed(26, 2)?)
    h.assert_true(_ImageFixture.load(excess) is _ImageInvalid)
    for offset in [as USize: 12; 36; 87].values() do
      let bad = data.clone()
      bad(offset)? = 7
      let broken = _ReadImage(consume bad)
      h.assert_true(_ImageFixture.load(broken) is _ImageInvalid)
    end
    let mismatch = _Image.reader(_ReadImage(data), "v2", [1; 1])
    h.assert_true(mismatch is _ImageMismatch)
    i = 1
    while i <= 6 do
      let broken_output = _CaptureImage(i)
      h.assert_true(_ImageFixture.save(broken_output) is _ImageIOError)
      h.assert_eq[USize](i, broken_output.writes)
      i = i + 1
    end

class \nodoc\ iso _TestImageOrder is pt.UnitTest
  fun name(): String => "image/order"

  fun apply(h: pt.TestHelper) ? =>
    _headers(h)?
    let out = _CaptureImage
    let w = _Image.writer(out, "s", [], 0) as _ImageWriter
    h.assert_true(w.finish() is None)
    h.assert_true(w.section(0) is _ImageOrderError)
    let empty = _Image.reader(_ReadImage(out.data()), "s", []) as _ImageReader
    h.assert_true(empty.finish() is None)
    let second = _CaptureImage
    let nil = _Image.writer(second, "s", [1], 0) as _ImageWriter
    h.assert_true(nil.section(0) is None)
    h.assert_true(nil.finish() is None)
    let input = _ReadImage(second.data())
    let fresh = _Image.reader(input, "s", [1]) as _ImageReader
    h.assert_eq[U64](0, fresh.section() as U64)
    h.assert_true(fresh.finish() is None)
    let zero = _Image.writer(_CaptureImage, "s", [1], 0) as _ImageWriter
    h.assert_true(zero.section(1) is _ImageInvalid)
    let extra = _Image.writer(_CaptureImage, "s", [1], 1) as _ImageWriter
    h.assert_true(extra.section(2) is _ImageInvalid)
    let stages = _CaptureImage
    let unequal = _Image.writer(stages, "s", [2; 1], 1) as _ImageWriter
    h.assert_true(unequal.section(0) is None)
    h.assert_true(unequal.section(2) is _ImageInvalid)
    h.assert_true(unequal.finish() is _ImageInvalid)
    h.assert_eq[USize](2, stages.writes)
    let missing = _CaptureImage
    let incomplete = _Image.writer(missing, "s", [1], 1) as _ImageWriter
    h.assert_true(incomplete.finish() is _ImageOrderError)
    h.assert_eq[USize](1, missing.writes)
    let too_many = _CaptureImage
    let done = _Image.writer(too_many, "s", [], 0) as _ImageWriter
    h.assert_true(done.section(0) is _ImageOrderError)
    h.assert_eq[USize](1, too_many.writes)
    let early = _Image.writer(_CaptureImage, "s", [1], 1) as _ImageWriter
    (_, let early_err) = early.entry("", [])
    h.assert_true(early_err is _ImageOrderError)
    h.assert_true(early.section(0) is _ImageOrderError)
    let short = _Image.writer(_CaptureImage, "s", [1], 1) as _ImageWriter
    h.assert_true(short.section(1) is None)
    h.assert_true(short.finish() is _ImageOrderError)
    let partial = _ReadImage(_ImageFixture())
    let r = _Image.reader(partial, "v1", [1; 1]) as _ImageReader
    h.assert_eq[U64](1, r.section() as U64)
    let reads = partial.reads
    h.assert_true(r.section() is _ImageOrderError)
    (_, _, let r_err) = r.entry()
    h.assert_true(r_err is _ImageOrderError)
    h.assert_true(r.finish() is _ImageOrderError)
    h.assert_eq[USize](reads, partial.reads)

  fun _headers(h: pt.TestHelper) ? =>
    let unopened = _CaptureImage
    let raw = _ImageWriter(unopened, [], crypto.Digest.sha256()?)
    h.assert_true(raw.finish() is _ImageOrderError)
    h.assert_true(raw.header("s", 0) is _ImageOrderError)
    h.assert_eq[USize](0, unopened.writes)

    let used = _ReadImage(_ImageFixture())
    let twice = _Image.reader(used, "v1", [1; 1]) as _ImageReader
    let before = used.reads
    h.assert_true(twice.header("v1") is _ImageOrderError)
    h.assert_true(twice.section() is _ImageOrderError)
    h.assert_eq[USize](before, used.reads)
