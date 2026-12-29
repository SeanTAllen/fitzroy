use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestArchive is pt.UnitTest
  fun name(): String => "storage/archive"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let archive = _SubDir(h, root, "archive")?
    let source = _SubDir(h, root, "source")?
    let spec = _PaneFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    let driver: _Driver = spec.bind()
    let current = _path(source, "current")?
    let worker = _Storage.open(source) as _CheckpointStore
    let earlier = _CaptureImage
    let before =
      try
        for value in ["1"; "3"; "5"; "7"].values() do
          _CollectOutputs(h, driver, value)?
          if value == "3" then
            let shot = _Checkpoint.snapshot(driver, earlier, 1, 1) as _Snapshot
            _FinishSnap(h, shot)?
          end
        end
        _FinishStoreSnap(h, worker.snapshot(driver) as _StoreSnapshot)?
        let data = _ReadAllBytes(current)?
        h.assert_eq[String](
          "a/8/3,a/10/2,a/12/1,", _PaneFixture.flush(h, driver)?)
        let ops =
          _ScriptedStoreOps(
            worker, driver, _path(source, "pending")?, "after_rename")
        let snap = worker.snapshot(driver where ops = ops) as _StoreSnapshot
        repeat
          match snap.step()
          | _StepProgress => None
          | let reason: String =>
            h.assert_eq[String]("injected after_rename", reason)
            break
          else error
          end
        until false end
        data
      else error
      then worker.dispose()
      end
    let final_image = _ReadAllBytes(current)?
    h.assert_false(_DigestBytes.equal(before, final_image))
    let leaf = ".incoming.012345ab"
    let initial = _stage(h, archive, leaf, earlier.data())?
    h.assert_eq[String](
      "archive / invalid inventory", _run(archive, leaf, spec)? as String)
    h.assert_true(initial.exists())
    _WriteAllBytes(_path(archive, "archive.id")?, [])?
    for bad in [""; "../source"; "source"; ".incoming.1234567/"].values() do
      h.assert_eq[String](
        "archive / invalid leaf",
        _OpenArchive(archive, bad, spec) as String)
    end
    var index: USize = 10000000
    while index < 10000065 do
      _SubDir(h, archive, ".incoming." + index.string())?
      index = index + 1
    end
    let fault = _LedgerTrace("entry", 64)
    let scan = _OpenArchive(archive, leaf, spec, fault) as _Archive
    h.assert_true(scan.step() is _StepProgress)
    h.assert_eq[USize](64, fault.entries)
    h.assert_eq[String](
      "archive / busy", _OpenArchive(archive, leaf, spec) as String)
    h.assert_eq[String]("archive / scan failed", scan.step() as String)
    h.assert_true(fault.hit)
    h.assert_true(initial.exists())
    let saved_trace = _LedgerTrace
    let start = _run(archive, leaf, spec, saved_trace)? as _Archived
    h.assert_eq[U64](2, start.image.position)
    h.assert_array_eq[String](
      [ "incoming-lock-sync"; "incoming-current-sync"; "incoming-dir-sync"
        "rename"; "parent-sync" ],
      saved_trace.calls)
    _stage(h, archive, leaf, before)?
    let first = _OpenArchive(archive, leaf, spec) as _Archive
    h.assert_eq[String](
      "archive / busy",
      _OpenArchive(archive, leaf, spec) as String)
    let saved = _finish(first)? as _Archived
    h.assert_true(saved.saved)
    h.assert_false(saved.image.finalized)
    h.assert_eq[U64](4, saved.image.position)
    let prior = _path(archive, _Generation(saved.image).name)?
    let old = _path(prior, "current")?
    h.assert_array_eq[U8](before, _ReadAllBytes(old)?)
    h.assert_false(_path(archive, leaf)?.exists())
    let stage = _stage(h, archive, leaf, earlier.data())?
    h.assert_eq[String](
      "archive / conflicting checkpoint",
      _run(archive, leaf, spec)? as String)
    let input = _path(stage, "current")?
    let alternate: _Driver = spec.bind()
    for value in ["1"; "3"; "5"; "9"].values() do
      _CollectOutputs(h, alternate, value)?
    end
    let branch = _CaptureImage
    _FinishSnap(h, _Checkpoint.snapshot(alternate, branch, 1, 1) as _Snapshot)?
    h.assert_false(_DigestBytes.equal(before, branch.data()))
    _WriteAllBytes(input, branch.data())?
    h.assert_eq[String](
      "archive / conflicting checkpoint",
      _run(archive, leaf, spec)? as String)
    h.assert_array_eq[U8](branch.data(), _ReadAllBytes(input)?)
    h.assert_array_eq[U8](before, _ReadAllBytes(old)?)
    _WriteAllBytes(input, final_image)?
    _invalid_layout(h, archive, leaf, spec, prior, stage)?
    let extra = _path(stage, "pending")?
    _WriteAllBytes(extra, [])?
    h.assert_eq[String](
      "incoming / archive / invalid image directory",
      _run(archive, leaf, spec)? as String)
    h.assert_true(extra.remove())
    let wrong = _PaneFixture.app()._checkpoint_spec("B", "1") as _CheckpointSpec
    h.assert_eq[String](
      "latest / checkpoint / read / incompatible checkpoint description",
      _run(archive, leaf, wrong)? as String)
    for point in
      [ "list"; "entry"; "list-close"; "latest-entry"; "latest-list-close"
        "incoming-entry"; "incoming-list-close"; "incoming-lock-close"
        "incoming-lock-sync"; "incoming-current-close"; "incoming-current-sync"
        "incoming-dir-sync"; "incoming-dir-close"; "rename" ].values()
    do
      let skip: USize = if point.contains("entry") then 1 else 0 end
      let trace = _LedgerTrace(point, skip)
      _run(archive, leaf, spec, trace)? as String
      h.assert_true(trace.hit, point)
      h.assert_array_eq[U8](before, _ReadAllBytes(old)?)
      h.assert_true(stage.exists())
    end

    let failure = _LedgerTrace("parent-sync")
    h.assert_eq[String](
      "archive / directory sync failed, check publication",
      _run(archive, leaf, spec, failure)? as String)
    h.assert_array_eq[String](
      [ "latest-lock-sync"; "latest-current-sync"; "latest-dir-sync"
        "incoming-lock-sync"; "incoming-current-sync"; "incoming-dir-sync"
        "rename"; "fail" ],
      failure.calls)
    h.assert_true(failure.hit)
    h.assert_false(stage.exists())
    h.assert_true(source.remove())
    _stage(h, archive, leaf, final_image)?
    for point in
      [ "latest-lock-sync"; "latest-current-sync"; "latest-dir-sync"
        "parent-sync"; "archive-close" ].values()
    do
      let trace = _LedgerTrace(point)
      _run(archive, leaf, spec, trace)? as String
      h.assert_true(trace.hit)
    end
    let retry = _LedgerTrace
    let again = _run(archive, leaf, spec, retry)? as _Archived
    h.assert_array_eq[String](
      [ "latest-lock-sync"; "latest-current-sync"; "latest-dir-sync"
        "incoming-lock-sync"; "incoming-current-sync"; "incoming-dir-sync"
        "parent-sync" ],
      retry.calls)
    h.assert_false(again.saved)
    h.assert_true(again.image.finalized)
    h.assert_eq[U64](4, again.image.position)
    let latest = _path(archive, _Generation(again.image).name)?
    let file = _path(latest, "current")?
    h.assert_array_eq[U8](final_image, _ReadAllBytes(file)?)
    _WriteAllBytes(_path(stage, "current")?, before)?
    h.assert_eq[String](
      "archive / conflicting checkpoint",
      _run(archive, leaf, spec)? as String)
    h.assert_array_eq[U8](before, _ReadAllBytes(old)?)
    h.assert_array_eq[U8](final_image, _ReadAllBytes(file)?)
    _WriteAllBytes(file, before)?
    h.assert_eq[String](
      "archive / generation mismatch",
      _run(archive, leaf, spec)? as String)

  fun _invalid_layout(
    h: pt.TestHelper,
    archive: files.FilePath,
    leaf: String,
    spec: _CheckpointSpec,
    prior: files.FilePath,
    stage: files.FilePath)
    ?
  =>
    let old = _path(prior, "current")?
    let before = _ReadAllBytes(old)?
    let input = _path(stage, "current")?
    let data = _ReadAllBytes(input)?
    for name' in ["archive.id"; "unexpected"].values() do
      let entry = _path(archive, name')?
      _WriteAllBytes(entry, [1])?
      h.assert_eq[String](
        "archive / invalid inventory", _run(archive, leaf, spec)? as String)
      h.assert_true(entry.remove())
      if name' == "archive.id" then _WriteAllBytes(entry, [])? end
    end
    let digest: String = _ReceiverHex(_DigestBytes.zero())
    let malformed: String = "checkpoint-04-n-" + digest
    let bad = _SubDir(h, archive, malformed)?
    h.assert_eq[String](
      "archive / invalid inventory", _run(archive, leaf, spec)? as String)
    h.assert_array_eq[U8](before, _ReadAllBytes(old)?)
    h.assert_array_eq[U8](data, _ReadAllBytes(input)?)
    h.assert_true(bad.remove())
    for dir in [prior; stage].values() do
      let phase = if dir is prior then "latest" else "incoming" end
      let invalid: String = phase + " / archive / invalid image directory"
      let lock = _path(dir, "lock")?
      _WriteAllBytes(lock, [1])?
      h.assert_eq[String](invalid, _run(archive, leaf, spec)? as String)
      h.assert_true(lock.remove())
      h.assert_eq[String](invalid, _run(archive, leaf, spec)? as String)
      _WriteAllBytes(lock, [])?
    end
    h.assert_array_eq[U8](data, _ReadAllBytes(input)?)
    h.assert_true(input.remove())
    h.assert_eq[String](
      "incoming / archive / invalid image directory",
      _run(archive, leaf, spec)? as String)
    _WriteAllBytes(input, data)?
    h.assert_array_eq[U8](before, _ReadAllBytes(old)?)

  fun _path(dir: files.FilePath, name': String): files.FilePath ? =>
    files.FilePath.from(dir, name', dir.caps)?

  fun _stage(h: pt.TestHelper, dir: files.FilePath, leaf: String, data: _Bytes)
    : files.FilePath ?
  =>
    let stage = _SubDir(h, dir, leaf)?
    _WriteAllBytes(_path(stage, "lock")?, [])?
    _WriteAllBytes(_path(stage, "current")?, data)?
    stage

  fun _run(
    dir: files.FilePath,
    leaf: String,
    spec: _CheckpointSpec,
    ops: (_LedgerOps | None) = None)
    : (_Archived | String) ?
  =>
    match \exhaustive\ _OpenArchive(dir, leaf, spec, ops)
    | let op: _Archive => _finish(op)?
    | let reason: String => reason
    end

  fun _finish(op: _Archive): (_Archived | String) ? =>
    var count: USize = 0
    while count < 1000 do
      match \exhaustive\ op.step()
      | _StepProgress => count = count + 1
      | let result: (_Archived | String) => return result
      end
    end
    error

class \nodoc\ iso _TestArchiveOrder is pt.UnitTest
  fun name(): String => "storage/archive-order"

  fun apply(h: pt.TestHelper) ? =>
    let digest: String = _ReceiverHex(_DigestBytes.zero())
    let early = _Generation.parse("checkpoint-9-n-" + digest)?
    let later = _Generation.parse("checkpoint-10-n-" + digest)?
    let final = _Generation.parse("checkpoint-10-f-" + digest)?
    let past = _Generation.parse("checkpoint-11-n-" + digest)?
    let last = _Generation.parse("checkpoint-18446744073709551615-n-" + digest)?
    h.assert_eq[U64](U64.max_value(), last.position)
    let different = _Generation.parse("checkpoint-10-n-a" + digest.trim(1))?
    h.assert_false(different.follows(later))
    h.assert_false(later.follows(different))
    h.assert_true(later.follows(early))
    h.assert_false(early.follows(later))
    h.assert_true(final.follows(later))
    h.assert_false(later.follows(final))
    h.assert_false(past.follows(final))
    for order in
      [ [early; later; final]; [final; early; later]; [later; final; early] ]
        .values()
    do
      let history = _ArchiveHistory
      for item in order.values() do history.add(item)? end
      h.assert_eq[String](final.name, (history.latest() as _Generation).name)
      for invalid in [early; different; final; past].values() do
        try
          history.add(invalid)?
          h.fail("accepted inconsistent history")
        end
      end
    end
    let reverse = _ArchiveHistory
    reverse.add(past)?
    reverse.add(later)?
    try
      reverse.add(final)?
      h.fail("accepted a final marker before a later generation")
    end
    try
      reverse.add(different)?
      h.fail("accepted conflicting earlier generations")
    end
    for bad in
      [ "checkpoint-01-n-"; "checkpoint-18446744073709551616-n-"
        "checkpoint-2-z-"; "checkpoint-0-n-f"; "checkpoint-0-n--"
        "other-0-n-" ].values()
    do
      h.assert_error({()? => _Generation.parse(bad + digest)? })
    end
    let upper: String = "checkpoint-3-f-B" + digest.trim(1)
    h.assert_error({()? => _Generation.parse(upper)? })
