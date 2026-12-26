use files = "files"

primitive \nodoc\ _CommandScript
  fun apply(mode: String): Array[String] val ? =>
    match mode
    | "init" =>
      [ "missing"; "usage"; "bad-dir"; "bad-id"; "bad-port"; "bad-quota"
        "first"; "repeat"; "unbound"; "wrong-read"
        "wrong-serve"; "early"; "unbound"; "busy"; "busy-init"
        "other"; "occupied"; "peer"; "foreign"; "unbound" ]
    | "live" =>
      [ "kill"; "retry"; "repeat"; "live"; "unbound"; "peer"; "committed"
        "bound-init"; "stale"; "peer"; "committed"; "damage"; "broken" ]
    | "restart" =>
      [ "kill"; "retry"; "repeat"; "vote"; "peer"; "pending"; "reduced"
        "pending"; "peer"; "committed" ]
    | "quota" => ["kill"; "retry"; "quota"; "peer"; "pending"]
    else error
    end

  fun fixed(): String => "72656365697665722d31323334353637"

  fun id(text: String): String ? =>
    if (text.size() != 33) or (text(32)? != '\n') then error end
    let key = text.trim(0, 32)
    for c in key.values() do
      if not (((c >= '0') and (c <= '9')) or ((c >= 'a') and (c <= 'f'))) then
        error
      end
    end
    if key == "00000000000000000000000000000000" then error end
    key

  fun transcript(step: String, key: String): String ? =>
    let start: String = "snapshot 1 " + key + " "
    let binding = "binding 6c696e656167652d4142434445464748 696e00 646f6e65\n"
    match step
    | "retry" => fixed() + "\n"
    | "repeat" => key + "\n"
    | "unbound" => start + "0\nunbound\nend 0\n"
    | "pending" => start + "0\n" + binding + "end 0\n"
    | "committed" =>
      start + "4\n" + binding + "interval 3 1 4 2\nrecord 1 2 1 -\n" +
        "record 2 2 2 00ff0100\nend 4\n"
    else error
    end

  fun failure(step: String): (String | None) =>
    match step
    | "usage" =>
      "usage: receiver init DIR\n" +
        "       receiver serve DIR ID --port PORT --quota BYTES\n" +
        "       receiver read DIR ID\n"
    | "bad-dir" => "receiver / invalid directory path\n"
    | "bad-id" => "receiver / invalid ID\n"
    | "bad-port" => "receiver / invalid port\n"
    | "bad-quota" => "receiver / invalid quota\n"
    | "missing" => "receiver / storage / directory reservation failed\n"
    | "wrong-read" => "receiver / snapshot / identity mismatch\n"
    | "wrong-serve" => "receiver / storage / identity mismatch\n"
    | "occupied" => "receiver / listen failed\n"
    | "busy" | "busy-init" => "receiver / storage / locked\n"
    | "bound-init" | "foreign" =>
      "receiver / storage / incompatible directory\n"
    | "damage" | "broken" => "receiver / verify / 1 / read invalid data\n"
    end

  fun damage(dir: files.FilePath) ? =>
    let path = files.FilePath.from(dir, "committed.1", dir.caps)?
    let file = files.CreateFile(path) as files.File
    try
      file.seek_end(0)
      if not file.write("x") then error end
    else error
    then file.dispose()
    end
