use buffered = "buffered"
use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestVerifyCheckpoint is pt.UnitTest
  fun name(): String => "storage/verify-checkpoint"

  fun apply(h: pt.TestHelper) ? =>
    let dir =
      files.FilePath.mkdtemp(files.FileAuth(h.env.root), "/tmp/fitz-verify-")?
    h.dispose_when_done(_RemoveDir(dir))
    let current = files.FilePath.from(dir, "current", dir.caps)?
    let pending = files.FilePath.from(dir, "pending", dir.caps)?
    let lock = files.FilePath.from(dir, "lock", dir.caps)?
    let spec = _PaneFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    h.assert_false(lock.exists())
    _OpenVerification(dir, spec) as String
    h.assert_false(lock.exists())

    let live: _Driver = spec.bind()
    for value in ["1"; "3"; "5"; "7"].values() do
      _CollectOutputs(h, live, value)?
    end
    let store = _Storage.open(dir) as _CheckpointStore
    try
      _FinishStoreSnap(h, store.snapshot(live) as _StoreSnapshot)?
      h.assert_eq[String](
        "checkpoint / storage / store locked",
        _OpenVerification(dir, spec) as String)
    else error
    then store.dispose()
    end

    let bytes = _ReadAllBytes(current)?
    _WriteAllBytes(pending, bytes)?
    let handle = files.OpenFile(lock) as files.File
    h.assert_true(handle.chmod(files.FileMode))
    handle.dispose()
    let mode = files.FileInfo(lock)?.mode.u32()
    h.assert_ne[U32](0x180, mode)
    let before = _read(h, dir, spec)? as _VerifiedCheckpoint
    h.assert_eq[U64](4, before.position)
    h.assert_false(before.finalized)
    h.assert_array_eq[U8](bytes.trim(bytes.size() - 32), before.digest)
    h.assert_eq[U32](mode, files.FileInfo(lock)?.mode.u32())
    h.assert_array_eq[U8](bytes, _ReadAllBytes(current)?)
    h.assert_array_eq[U8](bytes, _ReadAllBytes(pending)?)
    h.assert_true(current.remove())
    _read(h, dir, spec)? as String
    h.assert_false(current.exists())
    h.assert_array_eq[U8](bytes, _ReadAllBytes(pending)?)
    h.assert_true(current.mkdir())
    h.assert_true(
      (_read(h, dir, spec)? as String).contains("invalid checkpoint"))
    h.assert_true(current.remove())
    _WriteAllBytes(current, bytes)?
    let other = _PaneFixture.app()._checkpoint_spec("B", "1") as _CheckpointSpec
    h.assert_true((_read(h, dir, other)? as String).contains("incompatible"))
    let reject = _PaneFixture.app(where codec = _RejectVerifiedState)
      ._checkpoint_spec("A", "1") as _CheckpointSpec
    h.assert_true((_read(h, dir, reject)? as String).contains("decode failed"))

    let extra: _Bytes = recover val bytes.clone() .> push(0) end
    _WriteAllBytes(current, extra)?
    _read(h, dir, spec)? as String
    let last = bytes.size() - 1
    let bad: _Bytes =
      recover val
        let changed = bytes.clone()
        changed.update(last, bytes(last)? xor 1)?
        consume changed
      end
    _WriteAllBytes(current, bad)?
    _read(h, dir, spec)? as String
    _WriteAllBytes(current, bytes)?
    let epoch = files.FilePath.from(dir, "epoch", dir.caps)?
    _WriteAllBytes(epoch, [])?
    h.assert_true((_read(h, dir, spec)? as String).contains("incompatible"))
    h.assert_true(epoch.remove())
    h.assert_array_eq[U8](bytes, _ReadAllBytes(pending)?)

    h.assert_true(pending.remove())
    h.assert_true(pending.mkdir())
    h.assert_eq[U64](4, (_read(h, dir, spec)? as _VerifiedCheckpoint).position)
    h.assert_true(files.FileInfo(pending)?.directory)
    h.assert_true(pending.remove())

    // END replaces the image at the same input position.
    let worker = _Storage.open(dir) as _CheckpointStore
    try
      let restored = worker.restore(spec) as _StoreRestore
      (let fresh, _) = _FinishStoreRestore(h, restored)?
      let active: _Driver = consume fresh
      h.assert_eq[String](
        "a/8/3,a/10/2,a/12/1,", _PaneFixture.flush(h, active)?)
      _FinishStoreSnap(h, worker.snapshot(active) as _StoreSnapshot)?
    else error
    then worker.dispose()
    end
    let after = _read(h, dir, spec)? as _VerifiedCheckpoint
    h.assert_eq[U64](4, after.position)
    h.assert_true(after.finalized)
    h.assert_true(after.line().at("checkpoint 4 finalized "))
    let saved = _ReadAllBytes(current)?
    h.assert_array_eq[U8](saved.trim(saved.size() - 32), after.digest)
    h.assert_false(_DigestBytes.equal(before.digest, after.digest))
    let reopened = _Storage.open(dir) as _CheckpointStore
    try
      let restore = reopened.restore(spec) as _StoreRestore
      (let fresh, _) = _FinishStoreRestore(h, restore)?
      let ended: _Driver = consume fresh
      h.assert_true((ended.windows() as _FinalWindow).finalized())
    else error
    then reopened.dispose()
    end

  fun _read(h: pt.TestHelper, dir: files.FilePath, spec: _CheckpointSpec)
    : (_VerifiedCheckpoint | String) ?
  =>
    let op =
      match \exhaustive\ _OpenVerification(dir, spec, 1, 1)
      | let active: _Verification => active
      | let reason: String => return reason
      end
    var i: USize = 0
    while i < 1000 do
      match \exhaustive\ op.step()
      | _StepProgress =>
        if i == 0 then h.assert_true(_Storage.open(dir) is _StoreLocked) end
        i = i + 1
      | let err: String => return err
      | let saved: _VerifiedCheckpoint =>
        if i == 0 then error end
        return saved
      end
    end
    error

primitive \nodoc\ _RejectVerifiedState is StateCodec[_Counter]
  fun schema(): String => _CounterCodec.schema()

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    _CounterCodec.encode(state, writer)

  fun decode(data: Array[U8] val): _Counter ? => error
