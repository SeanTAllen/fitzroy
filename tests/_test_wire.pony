use a = "../examples/alphabet"
use w = "../examples/word_count"
use buffered = "buffered"
use pt = "pony_test"

class \nodoc\ iso _TestWire is pt.UnitTest
  fun name(): String => "codecs/examples"

  fun apply(h: pt.TestHelper) ? =>
    h.assert_eq[String]("votes/1", a.VotesWire.schema())
    h.assert_eq[String]("letter-total/1", a.LetterTotalWire.schema())
    h.assert_eq[String]("word-total/1", w.WordTotalWire.schema())
    let vote: Array[U8] val = ['a'; 1; 2; 3; 4]
    let first = a.VotesWire.decode(vote)?
    h.assert_eq[U8]('a', first.letter)
    h.assert_eq[U32](0x01020304, first.count)
    h.assert_array_eq[U8](
      vote, _WireBytes(a.VotesWire.encode(first, buffered.Writer)?))

    let total: Array[U8] val = ['z'; 1; 2; 3; 4; 5; 6; 7; 8]
    let last = a.LetterTotalWire.decode(total)?
    h.assert_eq[U8]('z', last.letter)
    h.assert_eq[U64](0x0102030405060708, last.count)
    h.assert_array_eq[U8](
      total, _WireBytes(a.LetterTotalWire.encode(last, buffered.Writer)?))

    let data: Array[U8] val = [1; 2; 3; 4; 5; 6; 7; 8; 255; 0]
    let word = w.WordTotalWire.decode(data)?
    h.assert_eq[String](String.from_array([255; 0]), word.word)
    h.assert_eq[U64](0x0102030405060708, word.count)
    let buffers = w.WordTotalWire.encode(word, buffered.Writer)
    h.assert_eq[USize](2, buffers.size())
    h.assert_true(buffers(1)? is word.word)
    h.assert_array_eq[U8](data, _WireBytes(buffers))

    let high: Array[U8] val = [255; 255; 255; 255; 255; 255; 255; 255]
    let empty = w.WordTotalWire.decode(high)?
    h.assert_eq[String]("", empty.word)
    h.assert_eq[U64](U64.max_value(), empty.count)
    h.assert_array_eq[U8](
      high, _WireBytes(w.WordTotalWire.encode(empty, buffered.Writer)))
    let max: Array[U8] val = ['a'; 255; 255; 255; 255; 255; 255; 255; 255]
    h.assert_eq[U32](U32.max_value(), a.VotesWire.decode(max.trim(0, 5))?.count)
    h.assert_eq[U64](U64.max_value(), a.LetterTotalWire.decode(max)?.count)

    let longest: String val = "ab".repeat_str(128)
    let original = w.WordTotal(longest, 37)
    let encoded = w.WordTotalWire.encode(original, buffered.Writer)
    let restored = w.WordTotalWire.decode(_WireBytes(encoded))?
    h.assert_eq[String](longest, restored.word)
    h.assert_eq[U64](37, restored.count)
    let words =
      recover val
        pt.Generators.usize(0, 256).flat_map[String](
          {(n) => pt.Generators.byte_string(pt.Generators.u8(), n, n) })
      end
    h.for_all2[String, U64](words, recover pt.Generators.u64() end)(
      {(raw, bits, check) =>
        let input = w.WordTotal(raw, bits)
        try
          let wire = w.WordTotalWire.encode(input, buffered.Writer)
          let result = w.WordTotalWire.decode(_WireBytes(wire))?
          check.assert_eq[String](raw, result.word)
          check.assert_eq[U64](bits, result.count)
        else
          check.fail("rejected word total")
        end
      })?

primitive \nodoc\ _WireBytes
  fun apply(chunks: Array[ByteSeq] val): Array[U8] val =>
    let joined: String val =
      recover val
        let buffer = String
        for chunk in chunks.values() do buffer.append(chunk) end
        buffer
      end
    joined.array()

class \nodoc\ iso _TestWireFailures is pt.UnitTest
  fun name(): String => "codecs/malformed"

  fun apply(h: pt.TestHelper) =>
    let bytes: Array[U8] val = ['a'; 1; 2; 3; 4; 5; 6; 7; 8; 9]
    try
      a.VotesWire.decode(bytes.trim(0, 4))?
      h.fail("short vote")
    end
    try
      a.VotesWire.decode(bytes.trim(0, 6))?
      h.fail("long vote")
    end
    try
      a.LetterTotalWire.decode(bytes.trim(0, 8))?
      h.fail("short total")
    end
    try
      a.LetterTotalWire.decode(bytes)?
      h.fail("long total")
    end
    try
      w.WordTotalWire.decode(bytes.trim(0, 7))?
      h.fail("short word count")
    end
    try
      a.VotesWire.decode(['A'; 0; 0; 0; 1])?
      h.fail("uppercase input letter")
    end
    try
      a.LetterTotalWire.decode(['{'; 0; 0; 0; 0; 0; 0; 0; 1])?
      h.fail("invalid total letter")
    end
    try
      a.VotesWire.encode(a.Votes('A', 1), buffered.Writer)?
      h.fail("encoded uppercase input letter")
    end
    try
      a.LetterTotalWire.encode(a.LetterTotal('{', 1), buffered.Writer)?
      h.fail("encoded invalid total letter")
    end
