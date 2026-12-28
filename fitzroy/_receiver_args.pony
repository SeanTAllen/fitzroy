primitive _InitReceiver

class val _ReadReceiver
  let id: _Bytes

  new val create(id': _Bytes) => id = id'

class val _ListenReceiver
  let id: _Bytes
  let port: U16
  let quota: U64

  new val create(id': _Bytes, port': U16, quota': U64) =>
    id = id'
    port = port'
    quota = quota'

type _ReceiverCommand is (_InitReceiver | _ReadReceiver | _ListenReceiver)

primitive _ReceiverArgs
  fun apply(args: Array[String] val): ((String, _ReceiverCommand) | String) =>
    try _parse(args)? else usage() end

  fun usage(): String =>
    "usage: receiver init DIR\n" +
      "       receiver serve DIR ID --port PORT --quota BYTES\n" +
      "       receiver read DIR ID"

  fun _parse(args: Array[String] val)
    : ((String, _ReceiverCommand) | String) ?
  =>
    let verb = args(1)?
    match (verb, args.size())
    | ("init", 3) | ("read", 4) => None
    | ("serve", 8) =>
      if (args(4)? != "--port") or (args(6)? != "--quota") then error end
    else error
    end
    let path = args(2)?
    let bad = "receiver / invalid directory path"
    if (path.size() == 0) or path.contains("\x00") then return bad end
    // Path.abs removes parent components before the OS follows symlinks.
    for part in path.split("/").values() do
      if part == ".." then return bad end
    end
    if verb == "init" then return (path, _InitReceiver) end
    let id = try _ParseId(args(3)?)? else return "receiver / invalid ID" end
    if verb == "read" then return (path, _ReadReceiver(id)) end
    let p = args(5)?
    let q = args(7)?
    let port = try p.u16(10)? else return "receiver / invalid port" end
    if p != port.string() then return "receiver / invalid port" end
    let quota = try q.u64(10)? else return "receiver / invalid quota" end
    if q != quota.string() then return "receiver / invalid quota" end
    (path, _ListenReceiver(id, port, quota))

primitive _ParseId
  fun apply(text: String): _Bytes ? =>
    if text.size() != 32 then error end
    let bytes: _Bytes =
      recover val
        let a = Array[U8](16)
        var i: USize = 0
        while i < 32 do
          a.push((_digit(text(i)?)? << 4) or _digit(text(i + 1)?)?)
          i = i + 2
        end
        a
      end
    if not _ClusterIdBytes.valid(bytes) then error end
    bytes

  fun _digit(c: U8): U8 ? =>
    if (c >= '0') and (c <= '9') then c - '0'
    elseif (c >= 'a') and (c <= 'f') then (c - 'a') + 10
    else error
    end

primitive _ReceiverHex
  fun apply(bytes: _Bytes): String iso^ =>
    let out = recover String(bytes.size() * 2) end
    for b in bytes.values() do
      out .> push(_digit(b >> 4)) .> push(_digit(b and 15))
    end
    consume out

  fun _digit(n: U8): U8 =>
    if n < 10 then '0' + n else 'a' + (n - 10) end
