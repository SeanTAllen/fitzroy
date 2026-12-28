use proc = "process"

class \nodoc\ _ReceiverPair
  let mode: String
  let _previous: String
  var server: (_PairProcess | None) = None
  var peer: (_PairProcess | None) = None
  var problem: (String | None) = None
  var uncertain: Bool = false
  var _line: (String | None) = None

  new create(mode': String, previous: String = "") =>
    mode = mode'
    _previous = previous

  fun active(): Bool => (server isnt None) or (peer isnt None)

  fun _silent(): Bool => (mode == "wrong") or (mode == "bind")

  fun ref output(prefix: String): (U16 | None) =>
    // _Capture reports cumulative prefixes for the first two lines.
    if (_line isnt None) or (problem isnt None) then return None end
    try
      let pos = prefix.find("\n")?
      let line: String = prefix.substring(0, pos + 1)
      let start = "listening 127.0.0.1 "
      let port = prefix.substring(start.size().isize(), pos).u16()?
      if _silent() or (port == 0) or
        (line != (start + port.string() + "\n"))
      then error
      end
      _line = line
      if (mode != "stop") and (mode != "input") then port end
    else fail("invalid receiver readiness")
    end

  fun ref fail(reason: String) =>
    if problem isnt None then return end
    problem = reason
    match server
    | let p: _PairProcess => p.dispose()
    end
    match peer
    | let p: _PairProcess => p.dispose()
    end

  fun ref finished(
    receiver: Bool,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    if receiver then server = None else peer = None end
    let role = if receiver then "receiver" else "peer" end
    match status
    | let e: proc.ProcessError if e.error_type is proc.WaitpidError =>
      uncertain = true
      fail(role + " wait failed")
      return
    end
    if problem isnt None then return end
    let expected_err = if receiver then _error() else "" end
    let code: I32 = if expected_err == "" then 0 else 1 end
    // For save and unsaved, check the position against the first peer's
    // decision. The restart mode also selects the fixture for recovery.
    let expected_out =
      if receiver then
        if _silent() then ""
        else
          match _line
          | let line: String =>
            if code == 0 then line + "confirmed\n" else line end
          else
            fail("receiver stopped before readiness " + err)
            return
          end
        end
      elseif _previous == "save" then "position 4\nchecked\n"
      elseif _previous == "unsaved" then "position 0\nchecked\n"
      elseif mode == "save" then "saved\nchecked\n"
      elseif mode == "unsaved" then "genesis\nchecked\n"
      elseif mode == "cancel" then "state\nchecked\n"
      else "checked\n"
      end
    match status
    | let ex: proc.Exited if (ex.exit_code() == code) and
      (out == expected_out) and (err == expected_err) and (not overflow) =>
      None
    else
      fail(role + " " + status.string() + " stdout=" + out + " stderr=" + err)
    end

  fun _error(): String =>
    match mode
    | "early" | "partial" | "vote" | "save" | "unsaved" =>
      "receiver / connection lost\n"
    | "mismatch" => "receiver / fence / mismatch\n"
    | "stop" | "cancel" => "receiver / cancelled\n"
    | "bind" => "receiver / listen failed\n"
    | "input" => "stdin failed\nreceiver / cancelled\n"
    | "wrong" => "receiver / storage / identity mismatch\n"
    | "quota" =>
      "receiver / data / checkpoint 1 / frame 2 / quota 0 / quota exceeded\n"
    | "stale" => "receiver / fence / stale epoch\n"
    else ""
    end
