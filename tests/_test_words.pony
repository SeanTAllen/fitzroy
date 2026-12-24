use pt = "pony_test"
use w = "../examples/word_count"

primitive \nodoc\ _WordTests
  fun apply(test: pt.PonyTest) =>
    test(_TestWords)
    let program = "word_count"
    test(_TestPassthrough("words-eof", "", "", 0 where program = program))
    let invalid = "Typed / Input / config / stage 2 / Once / max_outputs"
    test(_TestStartup("typed", "zero-outputs", invalid + " must be positive\n"))
    let first = "\x00\x00\x00\x0eBlue,,blue\nRED"
    let prefix: String val = "blue, 1\nblue, 2\nred, 1\n"
    let empty = "\x00\x00\x00\x00\x00\x00\x00\x03 ,\n"
    let more = "\x00\x00\x00\x08Red blue"
    test(
      _TestPassthrough(
        "words",
        first + empty + more,
        prefix + "red, 2\nblue, 3\n",
        4 where program = program))
    test(
      _TestPassthrough(
        "words-resume",
        first,
        prefix + "red, 2\nblue, 3\n",
        2,
        (prefix.size(), more)
        where program = program))
    test(
      _TestPassthrough(
        "deadline/pair-idle",
        first,
        prefix + "red, 2\nblue, 3\n",
        2,
        (prefix.size(), more)
        where program = program, pause = 31, paired = true))
    test(
      _TestPassthrough(
        "pair-words",
        first + empty + more,
        prefix + "red, 2\nblue, 3\n",
        4 where program = program, paired = true))
    test(
      _TestPassthrough(
        "pair-eof", "", "", 0 where program = program, paired = true))
    test(
      _TestPassthrough(
        "pair-empty", empty, "", 2 where program = program, paired = true))
    test(
      _TestPassthrough(
        "pair-occupied", "", "", _OccupiedPort where program = program))
    test(
      _TestPassthrough(
        "pair-mismatch", "", "", _WrongJob
        where program = program, paired = true))
    test(
      _TestPassthrough(
        "pair-loss", "", "", _LosePeer where program = program, paired = true))
    test(
      _TestPassthrough(
        "pair-sink", "", "", _LoseSink where program = program, paired = true))
    test(
      _TestPassthrough(
        "pair-truncated",
        "\x00\x00\x00\x02a",
        "",
        _InputFailure("input / truncated frame")
        where program = program, paired = true))
    test(
      _TestPassthrough(
        "pair-typed-failure",
        "\x00\x00\x00\x04oops",
        "",
        "stage 1 / Sum / computation failed"
        where program = "typed", paired = true))
    test(_TestPassthrough("no-words", empty, "", 2 where program = program))
    let binary = String.from_array([255; 0; 195; 169])
    test(
      _TestPassthrough(
        "raw-words",
        "\x00\x00\x00\x0bA" + binary + " a" + binary,
        "a" + binary + ", 1\na" + binary + ", 2\n",
        1 where program = program))
    let word: String val = "x".repeat_str(256)
    test(
      _TestPassthrough(
        "word-limit", "\x00\x00\x01\x00" + word, word + ", 1\n", 1
        where program = program))
    test(
      _TestPassthrough(
        "word-limit-space",
        "\x00\x00\x01\x02" + word + " a",
        word + ", 1\na, 1\n",
        1 where program = program))
    test(
      _TestPassthrough(
        "pair-iterator",
        "\x00\x00\x01\x05a " + word + "x b" + more,
        "a, 1\n",
        "stage 1 / Split (256 bytes per word) / iterator failed"
        where program = program, paired = true))
    test(
      _TestPassthrough(
        "long-word",
        "\x00\x00\x01\x05a " + word + "x b" + more,
        "a, 1\n",
        "stage 1 / Split (256 bytes per word) / iterator failed"
        where program = program))

class \nodoc\ iso _TestWords is pt.UnitTest
  fun name(): String => "word-count/tokens"

  fun apply(h: pt.TestHelper) ? =>
    let spaces = " \t\n\x0b\x0c\r"
    let marks = "!\"#$%&'()*+,-./:;<=>?@[\\]^_\x60{|}~"
    let delimiters: String val = spaces + marks
    let all = w.Split(delimiters)
    h.assert_false(all.has_next())
    let below: String val = "x".repeat_str(255)
    h.assert_eq[String](below, w.Split(below).next()?)
    var i: USize = 0
    while i < 256 do
      let b = i.u8()
      let token = String.from_array([b])
      let input: String val = "X" + token + "Y ,"
      let it = w.Split(input)
      h.assert_true(it.has_next())
      h.assert_true(it.has_next())
      if delimiters.contains(token) then
        h.assert_eq[String]("x", it.next()?)
        h.assert_eq[String]("y", it.next()?)
      else
        let middle = if (b >= 'A') and (b <= 'Z') then b + 32 else b end
        h.assert_eq[String](String.from_array(['x'; middle; 'y']), it.next()?)
      end
      h.assert_false(it.has_next())
      i = i + 1
    end
    h.for_all[U64](recover pt.Generators.u64() end)(
      {(bits, check) =>
        let input: String val =
          recover val
            let bytes = String(8)
            var remaining = bits
            while bytes.size() < 8 do
              bytes.push(remaining.u8())
              remaining = remaining >> 8
            end
            bytes
          end
        let expected = Array[String]
        for word in input.split(delimiters).values() do
          if word.size() > 0 then expected.push(word.lower()) end
        end
        let actual = Array[String]
        let it = w.Split(input)
        try
          while it.has_next() do
            if actual.size() >= 8 then error end
            actual.push(it.next()?)
          end
        else
          check.fail("could not finish short input")
        end
        check.assert_array_eq[String](expected, actual)
      })?

    let state = w.AddCount.initial_state()
    state.count = U64.max_value() - 1
    h.assert_eq[U64](U64.max_value(), w.AddCount("x", state)?.count)
    try
      w.AddCount("x", state)?
      h.fail("count wrapped")
    end
