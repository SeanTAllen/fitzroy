use pt = "pony_test"

class \nodoc\ iso _TestReceiverArgs is pt.UnitTest
  fun name(): String => "ledger/command/args"

  fun apply(h: pt.TestHelper) ? =>
    let id = _CommandArgs.id()
    (let path, let action) =
      _ReceiverArgs(["r"; "init"; "a..b/./c"]) as (String, _ReceiverCommand)
    h.assert_eq[String]("a..b/./c", path)
    h.assert_true(action is _InitReceiver)
    (let dir, let read) =
      _ReceiverArgs(["r"; "read"; "d"; id]) as (String, _ReceiverCommand)
    h.assert_eq[String]("d", dir)
    let bytes: _Bytes =
      [0; 1; 2; 3; 4; 5; 6; 7; 8; 9; 0xab; 0xcd; 0xef; 0x10; 0x20; 0xff]
    h.assert_array_eq[U8](bytes, (read as _ReadReceiver).id)
    h.assert_eq[String](id, _ReceiverHex(bytes))
    _CommandArgs.check(h, 0, U64.max_value())?
    _CommandArgs.check(h, U16.max_value(), 0)?
    for arg in [""; "\x00"; "a\x00b"; ".."; "../d"; "d/.."; "d/../e"].values()
    do
      _CommandArgs.reject(h, ["r"; "init"; arg])
    end
    for arg in
      [ ""; id.trim(1); id + "0"; id.upper(); "g" + id.trim(1)
        id.trim(0, 31) + "x"; "00000000000000000000000000000000" ].values()
    do
      _CommandArgs.reject(h, ["r"; "read"; "d"; arg])
      _CommandArgs.reject(h, _CommandArgs.serve("0", "0", arg))
    end
    _CommandArgs.reject(h, [])
    _CommandArgs.reject(h, ["r"; "show"; "d"])
    _CommandArgs.reject(h, ["r"; "read"; "d"])
    _CommandArgs.reject(h, ["r"; "read"; "d"; id; "x"])
    _CommandArgs.reject(h, ["r"; "init"; "d"; id])
    let valid = _CommandArgs.serve("1", "2", id)
    _CommandArgs.reject(h, valid.trim(0, 7))
    _CommandArgs.reject(h, recover val valid.clone() .> push("0") end)
    _CommandArgs.reject(h, _CommandArgs.serve("65536", "0", id))
    _CommandArgs.reject(h, _CommandArgs.serve("1", "18446744073709551616", id))
    _CommandArgs.reject(
      h, ["r"; "serve"; "d"; id; "--quota"; "2"; "--port"; "1"])
    _CommandArgs.reject(
      h, ["r"; "serve"; "d"; id; "--port"; "2"; "--port"; "1"])
    _CommandArgs.reject(
      h, ["r"; "serve"; "d"; id; "--quota"; "2"; "--quota"; "1"])
    for bad in [""; "00"; "1_0"; "+1"; "-1"; " 1"; "1 "; "0x10"].values() do
      _CommandArgs.reject(h, _CommandArgs.serve(bad, "0", id))
      _CommandArgs.reject(h, _CommandArgs.serve("1", bad, id))
    end
    let gen =
      recover val
        pt.Generators.zip2[U16, U64](pt.Generators.u16(), pt.Generators.u64())
      end
    h.for_all[(U16, U64)](gen)(
      {(sample, check) =>
        try _CommandArgs.check(check, sample._1, sample._2)?
        else check.fail("rejected canonical arguments")
        end
      })?

primitive \nodoc\ _CommandArgs
  fun id(): String => "00010203040506070809abcdef1020ff"

  fun serve(port: String, quota: String, key: String): Array[String] val =>
    ["r"; "serve"; "d"; key; "--port"; port; "--quota"; quota]

  fun check(h: _SnapCheck, port: U16, quota: U64) ? =>
    let p: String = port.string()
    let q: String = quota.string()
    (let dir, let op) =
      _ReceiverArgs(serve(p, q, id())) as (String, _ReceiverCommand)
    let listen = op as _ListenReceiver
    h.assert_eq[String]("d", dir)
    h.assert_eq[String](id(), _ReceiverHex(listen.id))
    h.assert_eq[U16](port, listen.port)
    h.assert_eq[U64](quota, listen.quota)
    reject(h, serve("0" + p, q, id()))
    reject(h, serve(p, "0" + q, id()))

  fun reject(h: _SnapCheck, args: Array[String] val) =>
    match _ReceiverArgs(args)
    | let _: String => None
    else h.fail("accepted " + " ".join(args.values()))
    end
