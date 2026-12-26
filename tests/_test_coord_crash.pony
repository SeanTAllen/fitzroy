use files = "files"
use proc = "process"
use pt = "pony_test"

// The same checkpoint ID can name different positions and epochs.
class \nodoc\ val _Saved
  let id: U64
  let pos: U64
  let epoch: U64

  new val create(id': U64, pos': U64, epoch': U64) =>
    id = id'
    pos = pos'
    epoch = epoch'

  fun matches(stamp: (U64, U64, U64)): Bool =>
    (id == stamp._1) and (pos == stamp._2) and (epoch == stamp._3)

class \nodoc\ val _ExpectedStores
  let epoch: U64
  let minimum: U64
  let listener: U64
  let source: (_Saved | None)
  let sink: (_Saved | None)
  let prepared: (_Saved | None)

  new val create(
    epoch': U64,
    minimum': U64,
    listener': U64,
    source': (_Saved | None),
    sink': (_Saved | None),
    prepared': (_Saved | None) = None)
  =>
    epoch = epoch'
    minimum = minimum'
    listener = listener'
    source = source'
    sink = sink'
    prepared = prepared'

  new val agreed(run: U64, current: (_Saved | None)) =>
    epoch = run
    minimum = run
    listener = run
    source = current
    sink = current
    prepared = None

class \nodoc\ val _Kill
  let listener: Bool
  let point: String
  let occurrence: USize

  new val create(listener': Bool, point': String, occurrence': USize = 1) =>
    listener = listener'
    point = point'
    occurrence = occurrence'

  fun startup(): Bool =>
    match point
    | "epoch" | "before-roll" | "after-roll" | "discard" => true
    else false
    end

  fun opens_sink(): Bool =>
    (not startup()) or ((point == "epoch") and (listener or (occurrence == 2)))

class \nodoc\ val _CrashStep
  let cut: USize
  let stores: (_ExpectedStores | None)
  let kill: (_Kill | None)
  let ending: Bool
  let edit: String
  let reject: String
  let solo: USize

  new val create(cut': USize, stores': _ExpectedStores, edit': String = "") =>
    cut = cut'
    stores = stores'
    kill = None
    ending = false
    edit = edit'
    reject = ""
    solo = 0

  new val crash(
    cut': USize,
    stores': _ExpectedStores,
    kill': _Kill,
    ending': Bool = false,
    edit': String = "")
  =>
    cut = cut'
    stores = stores'
    kill = kill'
    ending = ending'
    edit = edit'
    reject = ""
    solo = 0

  new val rejected(edit': String, reason: String, solo': USize) =>
    cut = 3
    stores = None
    kill = None
    ending = false
    edit = edit'
    reject = reason
    solo = solo'

  new val local_seed(id: USize) =>
    cut = 3
    stores = None
    kill = None
    ending = false
    edit = ""
    reject = ""
    solo = id

  fun clean(): Bool => (stores isnt None) and (kill is None)

  fun seeds_local(): Bool => (stores is None) and (reject == "")

  fun startup(): Bool =>
    match kill
    | let hit: _Kill => hit.startup()
    else not clean()
    end

  fun opens_sink(): Bool =>
    match kill
    | let hit: _Kill => hit.opens_sink()
    else clean()
    end

  fun first(): USize => if solo == 0 then 1 else solo end

  fun args(
    dir: files.FilePath,
    role: String,
    port: U16,
    sink_port: U16,
    interval: String)
    : Array[String] val
  =>
    if seeds_local() then
      return ["--fitzroy-storage-helper"; "seed"; dir.path]
    end
    if edit == "try-lock" then
      return ["--fitzroy-storage-helper"; edit; dir.path]
    end
    let peer = if (solo == 2) then "1" else port.string() end
    (let point, let nth) =
      match kill
      | let hit: _Kill if hit.listener == (role == "listen") =>
        (hit.point, hit.occurrence.string())
      else ("none", "1")
      end
    [ "--fitzroy-coord-helper"; "run"; dir.path; role; peer; sink_port.string()
      interval; cut.string(); point; nth ]

  fun expected(
    id: USize,
    status: _Status,
    out: String,
    err: String,
    prefix: String)
    : Bool
  =>
    let exit =
      match status
      | let normal: proc.Exited => normal.exit_code()
      else I32(-1)
      end
    match kill
    | let hit: _Kill =>
      if out != prefix then return false end
      if hit.listener == (id == 1) then
        match status
        | let sig: proc.Signaled => (sig.signal() == 9) and (err == "")
        else false
        end
      else
        (exit == 1) and err.contains("peer / connection lost")
      end
    else
      if seeds_local() then
        return (exit == 0) and (out == "seeded 100\n") and (err == "")
      end
      let code: I32 = if edit == "try-lock" then 2 else 1 end
      (exit == code) and (out == prefix) and
        (reject != "") and err.contains(reject)
    end

primitive \nodoc\ _CoordCrashTests
  fun apply(test: pt.PonyTest) =>
    _rejections(test)
    for cut in [as USize: 0; 3; 6; 7].values() do
      for listener in [true; false].values() do
        for point in ["write"; "sync"; "rename"].values() do
          _live(test, cut, _Kill(listener, point), 2)
          if point != "rename" then
            _live(test, cut, _Kill(listener, point, 2), 4)
          end
        end
      end
      for n in [as U64: 1; 2; 3; 4].values() do
        let nth: USize = if n > 2 then 2 else 1 end
        _live(test, cut, _Kill(true, "publish", nth), n)
        _live(test, cut, _Kill(false, "publish", nth), n)
        _live(test, cut, _Kill(true, "commit", nth), n)
        _live(test, cut, _Kill(false, "ack", nth), n)
      end
      for seeded in [false; true].values() do
        _setup(test, cut, _Kill(false, "epoch"), seeded)
        _setup(test, cut, _Kill(true, "epoch"), seeded)
        _setup(test, cut, _Kill(false, "epoch", 2), seeded)
      end
      for point in ["before-roll"; "after-roll"; "discard"].values() do
        _recover(test, cut, point)
      end
    end

  // The first keyed stage appends its count before the split. The second
  // keyed stage counts the repeated first key. Losing either table changes
  // the first output after a restart.
  fun _run(
    step: _CrashStep,
    base: U64,
    through: U64,
    acks: Array[U64] val,
    every: U64 = 10,
    pause: U64 = 0,
    other: Bool = false)
    : _Round
  =>
    let frames = recover iso Array[String] end
    let out = recover iso String end
    let key = if other then "y" else "x" end
    var n = base
    while n < through do
      n = n + 1
      frames.push(if other then "y,y" else "x,x" end)
      out.append(key + "=" + (n * 10).string() + key + ":" + n.string() + "=10")
    end
    _Round(
      base,
      every,
      consume frames,
      acks,
      consume out,
      pause
      where trial' = step)

  fun _seed(cut: USize): _Round =>
    let step = _CrashStep(cut, _ExpectedStores.agreed(1, _Saved(1, 1, 1)))
    _run(step, 0, 1, [1])

  fun _retry(
    cut: USize,
    epoch: U64,
    current: (_Saved | None),
    through: U64)
    : _Round
  =>
    (let id, let pos) =
      match current
      | let s: _Saved => (s.id + 1, s.pos)
      else (U64(1), U64(0))
      end
    let next = _Saved(id, through, epoch)
    let step = _CrashStep(cut, _ExpectedStores.agreed(epoch, next))
    _run(step, pos, through, [through])

  fun _live(test: pt.PonyTest, cut: USize, kill: _Kill, n: U64) =>
    let later = n > 2
    let ending = (n % 2) == 1
    let old = if later then _Saved(1, 2, 1) end
    let next = _Saved(kill.occurrence.u64(), n, 1)
    let transient = (kill.point == "write") or (kill.point == "sync")
    let committed =
      ((not kill.listener) and (not transient)) or (kill.point == "commit")
    let promoted = (kill.point == "commit") or (kill.point == "ack")
    let source = if committed then next else old end
    let sink = if promoted then next else old end
    let prep =
      if (not promoted) and not (transient and kill.listener) then next end
    let disk = _ExpectedStores(1, 1, 1, source, sink, prep)
    let step = _CrashStep.crash(cut, disk, kill, ending)
    let acks: Array[U64] val = if later then [2] else [] end
    let pause: U64 = if later then 2 else 0 end
    let crash = _run(step, 0, n, acks, 2, pause)
    let role = if kill.listener then "sink-" else "source-" end
    let name: String =
      "crash/" + cut.string() + "/" + role + kill.point + "-" + n.string()
    // An empty restart would discard the recovered driver before it
    // processes a frame.
    match (kill.point, kill.listener, ending)
    | ("publish", true, true) | ("publish", false, false) =>
      test(_TestPair(name, [crash; _retry(cut, 2, source, n + 1)]))
      return
    end
    let pos =
      match source
      | let s: _Saved => s.pos
      else U64(0)
      end
    let empty = _CrashStep(cut, _ExpectedStores.agreed(2, source))
    test(
      _TestPair(
        name,
        [crash; _run(empty, pos, pos, []); _retry(cut, 3, source, n + 1)]))

  fun _setup(test: pt.PonyTest, cut: USize, kill: _Kill, seeded: Bool) =>
    let old: U64 = if seeded then 1 else 0 end
    let run = old + 1
    let current = if seeded then _Saved(1, 1, 1) end
    let minimum = if kill.occurrence == 2 then run else old end
    let listener = if kill.opens_sink() then run else old end
    let disk = _ExpectedStores(run, minimum, listener, current, current)
    let crash = _run(_CrashStep.crash(cut, disk, kill), old, old, [])
    let retry = _retry(cut, run + 1, current, old + 1)
    let phase =
      if kill.listener then "listener"
      elseif kill.occurrence == 2 then "confirmed"
      else "source"
      end
    let name: String =
      "crash/" + cut.string() + "/epoch-" + phase + "-" + old.string()
    if seeded then test(_TestPair(name, [_seed(cut); crash; retry]))
    else test(_TestPair(name, [crash; retry]))
    end

  fun _prepared(
    cut: USize,
    commit: Bool,
    edit: String = "",
    other: Bool = false)
    : _Round
  =>
    let old = _Saved(1, 2, 1)
    let next = _Saved(2, 3, 1)
    let current = if commit then next else old end
    let disk = _ExpectedStores(1, 1, 1, current, old, next)
    let step =
      _CrashStep.crash(cut, disk, _Kill(not commit, "publish", 2), true, edit)
    _run(step, 0, 3, [2], 2, 2, other)

  fun _recover(test: pt.PonyTest, cut: USize, point: String) =>
    let commit = point != "discard"
    let old = _Saved(1, 2, 1)
    let current = if commit then _Saved(2, 3, 1) else old end
    let sink = if point == "after-roll" then current else old end
    let prep = if point == "before-roll" then current end
    let disk = _ExpectedStores(2, 1, 1, current, sink, prep)
    let step = _CrashStep.crash(cut, disk, _Kill(true, point))
    let name: String = "crash/" + cut.string() + "/" + point
    test(
      _TestPair(
        name,
        [ _prepared(cut, commit)
          _run(step, 0, 0, [])
          _retry(cut, 3, current, 4) ]))

  fun _reject(edit: String, error_text: String, solo: USize = 0): _Round =>
    let step = _CrashStep.rejected(edit, error_text, solo)
    _run(step, 0, 0, [])

  fun _rejections(test: pt.PonyTest) =>
    let seed = _seed(3)
    let old = _ExpectedStores.agreed(2, _Saved(1, 1, 1))
    let extra = _ExpectedStores.agreed(2, _Saved(2, 2, 2))
    let empty = _run(_CrashStep(3, old where edit' = "save"), 1, 1, [])
    let more = _run(_CrashStep(3, extra where edit' = "save"), 1, 2, [2])
    for role in ["old-source"; "old-sink"].values() do
      let stale = _reject(role, "checkpoint / stale epoch")
      test(_TestPair("crash/" + role + "-empty", [seed; empty; stale]))
      test(_TestPair("crash/" + role + "-advanced", [seed; more; stale]))
    end
    let fresh = _ExpectedStores.agreed(1, _Saved(1, 1, 1))
    let independent =
      _run(_CrashStep(3, fresh where edit' = "independent"), 0, 1, [1])
    let foreign = _reject("old-sink", "checkpoint / cluster mismatch")
    test(_TestPair("crash/clusters", [seed; independent; foreign]))

    let role_error = "checkpoint / storage / incompatible epoch file"
    let format_error = "checkpoint / storage / incompatible checkpoint format"
    for id in [as USize: 1; 2].values() do
      let role = if id == 1 then "sink" else "source" end
      let swap = _reject("swap", role_error, id)
      test(_TestPair("crash/swapped-" + role, [seed; swap]))
      let single = _run(_CrashStep.local_seed(id), 0, 0, [])
      let pair_open = _reject("", format_error, id)
      test(_TestPair("crash/local-as-" + role, [single; pair_open]))
      let local_open = _reject("try-lock", format_error, id)
      test(_TestPair("crash/" + role + "-as-local", [seed; local_open]))
    end

    let prepared = _prepared(3, true)
    let invalid = "checkpoint / read / invalid checkpoint image"
    let short_image = _reject("short", invalid, 1)
    test(_TestPair("crash/short-header", [prepared; short_image]))
    let tail = _reject("damaged", invalid)
    test(_TestPair("crash/damaged-tail", [prepared; tail]))
    let swapped = _prepared(3, true, "independent", true)
    let digest =
      _reject("other-prepared", "checkpoint / read / digest mismatch")
    test(_TestPair("crash/other-prepared", [prepared; swapped; digest]))
