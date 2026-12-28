use files = "files"

primitive \nodoc\ _TestPairHelper
  fun apply(env: Env, root: files.FilePath, d: files.FilePath, mode: String) ?
  =>
    let f = _TestWorkerFixture
    let role =
      if mode.at("c-") then _CoordConnectorRole
      elseif mode.at("l-") then _CoordListenerRole
      else error
      end
    let p = _TestPairFiles(role)?
    let action: String = mode.substring(2)
    if (action != "retry") and (not action.at("check-")) then
      p.init(d, f.id(), _KillLedger(root, action)) as _Bytes
      error
    end
    let point =
      if action == "retry" then "init-rename" else action.substring(6) end
    let saved = p.bytes(f.id())?
    let published =
      match point
      | "marker" =>
        p.verify(d, [], 1)?
        false
      | "created-lock" | "lock" | "generate" =>
        p.verify(d, [], 3)?
        false
      | "init-create" =>
        p.verify(d, [], 7, [])?
        false
      | "init-write" | "init-sync" | "init-close" =>
        p.verify(d, [], 7, saved)?
        false
      | "init-rename" | "init-publish" =>
        p.verify(d, saved, 11)?
        true
      | "remove" | "confirm" =>
        p.verify(d, saved)?
        true
      else error
      end
    let changed = _PairContract(_TestDeclaration(), role where revision = "2")?
    let actual =
      if published then
        p.init(d, f.id() where job = changed) as String
        if role is _CoordListenerRole then p.init(d, f.other()) as String end
        let mask: USize =
          if (point == "remove") or (point == "confirm") then 10 else 11 end
        p.verify(d, saved, mask)?
        if action == "retry" then
          p.init(d, f.id(), _KillLedger(root, "remove")) as _Bytes
          error
        end
        let id = if role is _CoordConnectorRole then f.other() else f.id() end
        let result = p.init(d, id) as _Bytes
        p.verify(d, saved)?
        result
      else
        let wrong = _TestPairFiles(p.other)?
        wrong.init(d, f.other()) as String
        let result = p.init(d, f.other() where job = changed) as _Bytes
        p.verify(d, p.bytes(f.other() where job = changed)?)?
        result
      end
    env.out.print(String.from_array(actual))
