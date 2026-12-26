use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestPrintBytes is pt.UnitTest
  fun name(): String => "ledger/command/bytes"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    _large(h, root)?
    let gen = recover pt.Generators.byte_string(pt.Generators.u8(), 0, 257) end
    h.for_all[String](consume gen)(
      {(payload, check)(root) ? =>
        let d = files.FilePath.mkdtemp(root, "hex")?
        let s = _History(d)?
        s.add(3, 1, 1, [payload.array()])?
        s.publish(1)?
        let actual = _Printed.read(check, d, root)?
        let start: String =
          _Printed.header("1") + "interval 3 1 1 1\nrecord 1 1 1 "
        let digits = "0123456789abcdef"
        let text = recover String end
        if payload.size() == 0 then text.push('-') end
        for byte in payload.values() do
          let n = byte.usize()
          text .> push(digits(n / 16)?) .> push(digits(n % 16)?)
        end
        check.assert_eq[String](start + consume text + "\nend 1\n", actual)
      })?

  fun _large(h: pt.TestHelper, root: files.FilePath) ? =>
    let d = _ReceiverFixture.root(h)?
    let n = _Limits.bytes()
    let b = _SegmentFixture.binding()?
    let stream: String = "\x00" * n
    let schema = String.from_array(recover val Array[U8].init(0xab, n) end)
    let binding = _LedgerBinding(b.receiver, b.lineage, stream, schema)?
    let s = _History(d, binding)?
    let payload: _Bytes = recover val Array[U8].init(0x89, n) end
    s.add(3, 1, 1, [payload])?
    s.publish(1)?
    let got = _Printed.read(h, d, root)?
    let expected = String((6 * n) + 128)
    expected
      .> append("snapshot 1 72656365697665722d31323334353637 1\n")
      .> append("binding 6c696e656167652d4142434445464748 ")
      .> append("00" * n)
      .> append(" ")
      .> append("ab" * n)
      .> append("\ninterval 3 1 1 1\nrecord 1 1 1 ")
      .> append("89" * n)
      .> append("\nend 1\n")
    h.assert_eq[USize](expected.size(), got.size())
    h.assert_true(expected == got)
