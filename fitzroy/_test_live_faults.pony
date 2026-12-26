use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestLiveFaults is pt.UnitTest
  fun name(): String => "ledger/live/faults"

  fun apply(h: pt.TestHelper) ? =>
    let order: Array[String] =
      [ "attempt-destination"; "attempt-create"; "attempt-header"
        "attempt-record"; "attempt-record"; "attempt-trailer"; "attempt-flush"
        "attempt-sync"; "attempt-close"; "attempt-publish" ]
    for phase in ["prepare-"; "head-"].values() do
      if phase == "head-" then
        order.append(["promotion-stat"; "promote"; "promoted"])
      end
      for op in
        [ "clean"; "create"; "write"; "flush"; "sync"; "close"; "rename"
          "publish" ].values()
      do
        order.push(phase + op)
      end
    end
    let expected = Array[String]
    for op in order.values() do
      let second = expected.contains(op, {(l, r) => l == r })
      expected.push(op)
      _fault(h, op, second, expected)?
    end
    _visibility(h, order)?

  fun _fault(
    h: pt.TestHelper,
    op: String,
    second: Bool,
    expected: Array[String] box)
    ?
  =>
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let io = f.io
    io.arm(op)
    if second then io.skip = 1 end
    let result = _drive(h, f)
    let context =
      if op.at("prepare-") then "(prepare checkpoint 1)"
      elseif op.at("head-") then "(publish head for checkpoint 1)"
      elseif op.at("promot") then "receiver / promote / 1 / "
      elseif (op == "attempt-destination") or (op == "attempt-create") then
        "receiver / begin / 1 / "
      else "receiver / attempt / 1 / "
      end
    h.assert_true(result.contains(context), op + " returned " + result)
    if op.at("prepare-") or op.at("head-") then
      let step: String = op.substring(if op.at("head-") then 5 else 8 end)
      _manifest(h, f, step, result, op.at("head-"))?
    else
      let operation =
        match op
        | "attempt-destination" | "promotion-stat" => "stat"
        | "attempt-publish" | "promoted" => "directory sync"
        | "promote" => "rename"
        else op.substring(8)
        end
      h.assert_true(result.contains(operation + " failed"), result)
    end
    h.assert_true(io.hit, op)
    h.assert_array_eq[String](expected, io.attempted, op)
    h.assert_true(io.closed and io.locked, op)
    let created = (op != "attempt-create") and (op != "attempt-destination")
    h.assert_eq[USize](if created then 1 else 0 end, io.closes, op)
    let visible = op == "head-publish"
    let moved = (op == "promoted") or op.at("head-")
    let decided = moved or (op == "promote") or (op == "promotion-stat")
    let pending = (op == "prepare-publish") or decided
    let file = _ReceiverFixture.path(f.d, "attempt.3.1")?
    h.assert_eq[Bool](created and (not moved), file.exists(), op)
    h.assert_eq[Bool](moved, f.s.file(1)?.exists(), op)
    if created then
      let target = if moved then f.s.file(1)? else file end
      if op.at("attempt-") and (op != "attempt-sync") and
        (op != "attempt-close") and (op != "attempt-publish")
      then
        h.assert_eq[USize](0, files.FileInfo(target)?.size, op)
      else
        let bytes = _LiveImage(f.r, 2, ["".array(); "abc".array()])
        h.assert_array_eq[U8](bytes, _ReadAllBytes(target)?, op)
      end
    end
    if visible then _Resolution.check(h, f.s, 3, 1, None)?
    elseif pending then
      let at = if moved then _Promoted else _AtAttempt end
      _Resolution.check(h, f.s, 3, 0, _LedgerPrepared(f.r), at)?
    else _Resolution.check(h, f.s, 3, 0, None)?
    end
    let cut: USize = if decided then 1 else 0 end
    _Resolution.recover_at(f.s, 4, cut)?.dispose()
    h.assert_false(file.exists())
    h.assert_false(_ReceiverFixture.path(f.d, "receiver.tmp")?.exists())
    let next = if op == "prepare-publish" then _LedgerAborted(f.r) end
    _Resolution.check(h, f.s, 4, cut, next)?

  fun _manifest(
    h: pt.TestHelper,
    f: _LiveCase,
    step: String,
    result: String,
    head: Bool)
    ?
  =>
    let operation =
      match step
      | "clean" => "cleanup"
      | "sync" => "file sync"
      | "publish" => "directory sync"
      else step
      end
    h.assert_true(result.contains(operation + " failed"), result)
    let tmp = _ReceiverFixture.path(f.d, "receiver.tmp")?
    match step
    | "write" | "flush" =>
      h.assert_eq[USize](0, files.FileInfo(tmp)?.size, step)
    | "sync" | "close" | "rename" =>
      let state =
        if head then _RestoreLedger(f.s.binding, 3, f.r, None)
        else _RestoreLedger(f.s.binding, 3, None, _LedgerPrepared(f.r))
        end
      let bytes = _LedgerManifestFile.encode(state as _LedgerState) as _Bytes
      h.assert_array_eq[U8](bytes, _ReadAllBytes(tmp)?, step)
    else h.assert_false(tmp.exists(), step)
    end

  fun _drive(h: pt.TestHelper, f: _LiveCase): String =>
    let w =
      match f.ready.begin(f.k, 59)
      | let writing: _WritingLedger => writing
      | let err: String => return err
      else return "unexpected begin result"
      end
    match w.add(f.k, 1, 2, 1, [])
    | let err: String => return err
    end
    match w.add(f.k, 2, 2, 2, ["abc"])
    | let err: String => return err
    end
    let p =
      match w.prepare(f.k, f.r)
      | let prepared: _PreparedLedger => prepared
      | let err: String => return err
      else return "unexpected prepare result"
      end
    match p.commit(_LiveCommit(f.k, f.r))
    | let err: String =>
      h.assert_true(p.repeat_prepare(f.k, f.r) is _LedgerClosed)
      err
    | let r: _ReadyLedger => r.dispose(); "unexpected commit"
    else "unexpected commit result"
    end

  fun _visibility(h: pt.TestHelper, order: Array[String] box) ? =>
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let s = f.s
    let d = f.d
    let io = f.io
    let old = _SnapshotProbe
    let pinned = _LedgerSnapshot(d, old)
    h.assert_true(pinned.step() is _StepProgress)
    h.assert_eq[USize](1, old.pins)
    io.action =
      {ref(point: String)(h, s, d) =>
        if (point == "prepare-publish") or (point == "promote") then
          try _Snapshots.read(h, s, 0, d)?
          else h.fail(point)
          end
        elseif point == "head-rename" then
          try _Snapshots.read(h, s, 1, d)?
          else h.fail(point)
          end
        end
      }
    f.commit()?.dispose()
    h.assert_array_eq[String](order, io.attempted)
    for point in ["prepare-publish"; "promote"; "head-rename"].values() do
      h.assert_true(io.completed(point), point)
    end
    s.check(h, 0, pinned, old)?
    _Resolution.check(h, s, 3, 1, None)?
