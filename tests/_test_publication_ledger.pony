use pt = "pony_test"

// Use the epoch of the durable decision, even if the worker crashes before
// the sender receives an ACK. The fixture uses single-letter words.
class \nodoc\ val _PublicationLedger
  let _seed: String
  let _full: String

  new val create(input: Array[String] val) ? =>
    if input.size() != 7 then error end
    let ledger = String
    let rows = String
    var a: USize = 0
    var b: USize = 0
    var ordinal: USize = 0
    var interval: USize = 0
    var prefix: String = ""
    for (i, body) in input.pairs() do
      let frame = i + 1
      var output: USize = 0
      for byte in body.values() do
        let value: String =
          match byte
          | 'a' =>
            a = a + 1
            "a=" + a.string()
          | 'b' =>
            b = b + 1
            "b=" + b.string()
          | ' ' => continue
          else error
          end
        ordinal = ordinal + 1
        output = output + 1
        rows.append(
          "record " + ordinal.string() + " " + frame.string() + " " +
            output.string() + "=" + value + "\n")
      end
      if ((frame % 2) == 0) or (frame == input.size()) then
        interval = interval + 1
        let epoch =
          match frame
          | 2 => "1"
          | 4 => "3"
          else "4"
          end
        ledger.append(
          "interval " + epoch + " " + interval.string() + " " +
            frame.string() + " " + ordinal.string() + "\n")
        ledger.append(rows)
        if frame == 2 then prefix = "head 2\n" + ledger + "end\n" end
        rows.clear()
        ordinal = 0
      end
    end
    _seed = prefix
    _full = "head 7\n" + ledger + "end\n"

  fun snapshot(round: USize): String =>
    if round <= 3 then _seed else _full end

class \nodoc\ iso _TestPublicationLedger is pt.UnitTest
  fun name(): String => "pair/publication/ledger"

  fun apply(h: pt.TestHelper) ? =>
    let model = _PublicationLedger(_PublicationInput())?
    for round in [as USize: 1; 2; 3; 4; 5].values() do
      h.assert_eq[String](_snapshot(round), model.snapshot(round))
    end

  fun _snapshot(round: USize): String =>
    let seed = "interval 1 1 2 2\nrecord 1 1 1=a=1\nrecord 2 2 1=b=1\n"
    if round <= 3 then return "head 2\n" + seed + "end\n" end
    "head 7\n" + seed + "interval 3 2 4 3\n" +
      "record 1 3 1=b=2\nrecord 2 3 2=a=2\nrecord 3 3 3=a=3\n" +
      "interval 4 3 6 0\ninterval 4 4 7 2\n" +
      "record 1 7 1=b=3\nrecord 2 7 2=a=4\nend\n"
