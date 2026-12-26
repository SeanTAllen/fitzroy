use f = "../fitzroy"
use files = "files"

primitive \nodoc\ _FixtureFile
  fun read(dir: files.FilePath, name: String): String ? =>
    let path = files.FilePath.from(dir, name, dir.caps)?
    if not path.exists() then return "" end
    let file = files.File.open(path)
    try
      let n = file.size()
      if (file.errno() isnt files.FileOK) or (n == 0) then error end
      let bytes = file.read(n)
      if (file.errno() isnt files.FileOK) or (bytes.size() != n) then
        error
      end
      String.from_array(consume bytes)
    else error
    then file.dispose()
    end

  fun replace(dir: files.FilePath, name: String, data: String) ? =>
    let path = files.FilePath.from(dir, name, dir.caps)?
    if path.exists() and (not path.remove()) then error end
    if data.size() == 0 then return end
    let file = files.File(path)
    let ok = file.write(data)
    file.dispose()
    if (not ok) or (read(dir, name)? != data) then error end

  fun marker(dir: files.FilePath, name: String): Bool ? =>
    let path = files.FilePath.from(dir, name, dir.caps)?
    if not path.exists() then return false end
    if not path.remove() then error end
    true

class \nodoc\ val _WorkerFiles
  let epoch: String
  let current: String
  let prepared: String
  let pending: String

  new val create(dir: files.FilePath) ? =>
    epoch = _FixtureFile.read(dir, "epoch")?
    current = _FixtureFile.read(dir, "current")?
    prepared = _FixtureFile.read(dir, "prepared")?
    pending = _FixtureFile.read(dir, "pending")?
    if _FixtureFile.read(dir, "epoch.pending")? != "" then error end

  fun install(dir: files.FilePath) ? =>
    _FixtureFile.replace(dir, "epoch", epoch)?
    _FixtureFile.replace(dir, "current", current)?
    _FixtureFile.replace(dir, "prepared", prepared)?
    _FixtureFile.replace(dir, "pending", pending)?

  fun same_images(other: _WorkerFiles): Bool =>
    (current == other.current) and (prepared == other.prepared) and
      (pending == other.pending)

class \nodoc\ val _PairFiles
  let source: _WorkerFiles
  let sink: _WorkerFiles

  new val create(c: files.FilePath, l: files.FilePath) ? =>
    source = _WorkerFiles(c)?
    sink = _WorkerFiles(l)?

  fun unchanged(other: _PairFiles, allow_source_epoch: Bool): Bool =>
    (allow_source_epoch or (source.epoch == other.source.epoch)) and
      (sink.epoch == other.sink.epoch) and source.same_images(other.source) and
      sink.same_images(other.sink)

class \nodoc\ _CrashHistory
  var _saved: (_PairFiles | None) = None
  var _before: (_PairFiles | None) = None
  var _cluster: String = ""

  fun ref prepare(step: _CrashStep, c: files.FilePath, l: files.FilePath) ? =>
    match step.edit
    | "" | "try-lock" => None
    | "save" => _saved = _PairFiles(c, l)?
    | "old-source" => (_saved as _PairFiles).source.install(c)?
    | "old-sink" => (_saved as _PairFiles).sink.install(l)?
    | "swap" =>
      let pair = _PairFiles(c, l)?
      pair.sink.install(c)?
      pair.source.install(l)?
    | "independent" =>
      _saved = _PairFiles(c, l)?
      _cluster = ""
      for dir in [c; l].values() do
        for file in ["epoch"; "current"; "prepared"].values() do
          _FixtureFile.replace(dir, file, "")?
        end
      end
    | "other-prepared" =>
      let replacement = (_saved as _PairFiles).sink.prepared
      if (replacement == "") or
        (replacement == _FixtureFile.read(l, "prepared")?)
      then
        error
      end
      _FixtureFile.replace(l, "prepared", replacement)?
    | "short" =>
      let image = _FixtureFile.read(l, "prepared")?
      if image.size() < 2 then error end
      _FixtureFile.replace(l, "prepared", image.trim(0, 1))?
    | "damaged" =>
      if not _CorruptDigest(l, "prepared") then error end
    else error
    end
    _before = _PairFiles(c, l)?

  fun ref check_pair(
    step: _CrashStep,
    c: files.FilePath,
    l: files.FilePath,
    empty: Bool)
    : (String | None) ?
  =>
    if _FixtureFile.marker(l, "opening-sink")? != step.opens_sink() then
      return "unexpected sink opening state"
    end
    var pending_source = false
    var pending_sink = false
    match step.kill
    | let hit: _Kill =>
      let dir = if hit.listener then l else c end
      let name: String = hit.point + "-" + hit.occurrence.string()
      if not _FixtureFile.marker(dir, name)? then
        return "did not reach " + name
      end
      if (hit.point == "write") or (hit.point == "sync") then
        pending_source = not hit.listener
        pending_sink = hit.listener
      end
    end
    let disk = _PairFiles(c, l)?
    let before = _before as _PairFiles
    if step.seeds_local() then
      let seeded = if step.solo == 1 then disk.sink else disk.source end
      if seeded.current == "" then return "missing single-worker seed" end
      return None
    end
    if ((disk.source.pending != "") != pending_source) or
      ((disk.sink.pending != "") != pending_sink)
    then
      return "unexpected pending image"
    end
    if step.reject != "" then
      let advanced = (step.edit == "damaged") or (step.edit == "other-prepared")
      if not disk.unchanged(before, advanced) then
        return "rejected worker files changed"
      end
      if advanced then
        let reader = f.Main.make()
        (let cid, let ep, let floor) =
          reader.coord_epoch(step.cut, false, disk.source.epoch)?
        (let old_id, let old_ep, let old_floor) =
          reader.coord_epoch(step.cut, false, before.source.epoch)?
        if (cid != old_id) or (ep != (old_ep + 1)) or (floor != old_floor) then
          return "unexpected epoch after failed restore"
        end
      end
      return None
    end
    let expected = step.stores as _ExpectedStores
    let probe = _InspectPair(step.cut)
    match probe.check_epochs(disk, expected, _cluster)
    | let reason: String => return reason
    end
    _cluster = probe.cluster
    match step.kill
    | let hit: _Kill if hit.startup() =>
      if not disk.source.same_images(before.source) then
        return "startup changed connector images"
      end
      if (hit.point != "epoch") and (disk.sink.epoch != before.sink.epoch) then
        return "interrupted recovery changed listener epoch"
      end
      match hit.point
      | "after-roll" =>
        if disk.sink.current != before.sink.prepared then
          return "promotion changed prepared image"
        end
      | "discard" =>
        if disk.sink.current != before.sink.current then
          return "discard changed listener current"
        end
      else
        if not disk.sink.same_images(before.sink) then
          return "startup changed listener images"
        end
      end
    end
    if step.clean() and empty then
      if disk.source.current != before.source.current then
        return "empty restart rewrote connector state"
      end
      let promoted =
        if before.sink.prepared == "" then false
        elseif before.source.current == "" then false
        else
          let reader = f.Main.make()
          let source =
            reader.coord_image(step.cut, false, before.source.current)?
          let prep = reader.coord_image(step.cut, true, before.sink.prepared)?
          source._3 == prep._2
        end
      let image =
        if promoted then before.sink.prepared else before.sink.current end
      if disk.sink.current != image then
        return "empty restart rewrote listener state"
      end
    end
    probe.check_images(disk, expected)

class \nodoc\ _InspectPair
  let _reader: f.Main = f.Main.make()
  let _cut: USize
  var cluster: String = ""

  new create(cut: USize) => _cut = cut

  fun ref check_epochs(disk: _PairFiles, expected: _ExpectedStores, old: String)
    : (String | None)
  =>
    (let cid, let epoch, let minimum) =
      try _reader.coord_epoch(_cut, false, disk.source.epoch)?
      else return "invalid connector epoch for cut " + _cut.string()
      end
    if (old != "") and (cid != old) then return "cluster changed" end
    cluster = cid
    if (epoch != expected.epoch) or (minimum != expected.minimum) then
      return "unexpected source epoch " + epoch.string() + " minimum " +
        minimum.string()
    end
    if expected.listener == 0 then
      if disk.sink.epoch != "" then return "early listener epoch" end
    else
      (let lid, let listener, let floor) =
        try _reader.coord_epoch(_cut, true, disk.sink.epoch)?
        else return "invalid listener epoch for cut " + _cut.string()
        end
      if (lid != cid) or (listener != expected.listener) or (floor != 0) then
        return "unexpected listener epoch " + listener.string()
      end
    end
    None

  fun _image(bytes: String, listener: Bool, expected: (_Saved | None))
    : (String, String) ?
  =>
    match expected
    | let stamp: _Saved =>
      (let meta, let digest, let peer) =
        _reader.coord_image(_cut, listener, bytes)?
      if not stamp.matches(meta) then error end
      (digest, peer)
    else
      if bytes != "" then error end
      ("", "")
    end

  fun check_images(disk: _PairFiles, expected: _ExpectedStores)
    : (String | None)
  =>
    let peer =
      try _image(disk.source.current, false, expected.source)?._2
      else return "unexpected connector current"
      end
    let current =
      try _image(disk.sink.current, true, expected.sink)?._1
      else return "unexpected listener current"
      end
    let prepared =
      try _image(disk.sink.prepared, true, expected.prepared)?._1
      else return "unexpected listener preparation"
      end
    if disk.source.prepared != "" then return "connector prepared" end
    match expected.source
    | let saved: _Saved =>
      let committed =
        match expected.prepared
        | let prep: _Saved if saved.id == prep.id => prepared
        else current
        end
      if peer != committed then return "incorrect peer digest" end
    end
    None
