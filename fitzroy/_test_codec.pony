use buffered = "buffered"
use pt = "pony_test"

class \nodoc\ iso _TestCodec is pt.UnitTest
  fun name(): String => "tcp/codec-limits"

  fun apply(h: pt.TestHelper) =>
    let input = TCPSourceConfig[USize].u32_be(_Size, "127.0.0.1", 0)
    let codec = _Start[USize](input).bind(_Write[USize](_Buffers))
    _check(h, codec([], 1), ["a"; "b"])
    _check(h, codec([0], 1), ["clean"])
    _check(h, codec([0; 0], 1), [])
    _error(h, codec([0; 0; 0], 1), "output / too many buffers")
    _error(h, codec([0; 0; 0; 0], 1), "output / record too large")
    h.assert_true(_Address("127.0.0.1"))
    h.assert_true(_Address("::1"))
    h.assert_false(_Address("127.0.0.1\x00suffix"))
    h.assert_false(_Address("localhost"))
    h.assert_false(_Address(""))

  fun _check(
    h: pt.TestHelper,
    result: _Result,
    expected: Array[String] val)
  =>
    match \exhaustive\ result
    | _SkipWindow => h.fail("missing window result")
    | let _: _Batch => h.fail("unexpected sink group")
    | let buffers: Array[ByteSeq] val =>
      let actual = Array[String]
      for chunk in buffers.values() do
        match \exhaustive\ chunk
        | let s: String => actual.push(s)
        | let a: Array[U8] val => actual.push(String.from_array(a))
        end
      end
      h.assert_array_eq[String](expected, actual)
    | let reason: String => h.fail(reason)
    | let pending: _Pending => h.fail("unexpected pending work")
    end

  fun _error(
    h: pt.TestHelper,
    result: _Result,
    expected: String)
  =>
    match result
    | let reason: String => h.assert_eq[String](expected, reason)
    | let pending: _Pending => h.fail("unexpected pending work")
    else h.fail("accepted excessive output")
    end

primitive \nodoc\ _Size
  fun decode(payload: Array[U8] val): USize => payload.size()

primitive \nodoc\ _Buffers
  fun apply(size: USize, writer: buffered.Writer): Array[ByteSeq] val =>
    match size
    | 0 =>
      writer.write("residue")
      ["a"; ""; "b"]
    | 1 =>
      writer.write("clean")
      writer.done()
    | 2 => recover val Array[ByteSeq].init("", 64) end
    | 3 => recover val Array[ByteSeq].init("", 65) end
    else
      let large: String val = "x".repeat_str(1_048_576)
      [large; "x"]
    end
