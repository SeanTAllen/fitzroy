use files = "files"
use pt = "pony_test"

primitive \nodoc\ _TestLivePair
  fun open(
    dir: files.FilePath,
    role: _CoordRole,
    ops: (_LedgerOps | None) = None)
    : _PairDirectory ?
  =>
    (let d, _) =
      _StoreFiles.open(dir, _PairNames(role), false, ops)
        as (_PairDirectory, _StoreStage)
    d

  fun prepare(
    d: _PairDirectory,
    s: _PairSample,
    entries: USize = 1,
    bytes: USize = 1)
    : (_PreparingPair | String)
  =>
    _PairPublication.prepare(
      d,
      s.right,
      s.receiver,
      s.confirmed,
      s.request,
      s.vote,
      s.dest,
      s.right_pause,
      entries,
      bytes)

  fun decide(
    d: _PairDirectory,
    s: _PairSample,
    msg: _CoordPrepared,
    entries: USize = 1,
    bytes: USize = 1)
    : (_DecidingPair | String)
  =>
    _PairPublication.decide(
      d,
      s.left,
      s.sender,
      s.previous,
      s.request,
      msg,
      s.source,
      s.left_pause,
      entries,
      bytes)

  fun step(job: (_PreparingPair | _DecidingPair))
    : (_StepProgress | _PreparedPair | _DecidedPair | String)
  =>
    match \exhaustive\ job
    | let p: _PreparingPair => p.step()
    | let d: _DecidingPair => d.step()
    end

  fun finish(job: (_PreparingPair | _DecidingPair))
    : (_PreparedPair | _DecidedPair | String) ?
  =>
    var turns: USize = 0
    while turns < 128 do
      match \exhaustive\ step(job)
      | _StepProgress => turns = turns + 1
      | let result: (_PreparedPair | _DecidedPair | String) =>
        step(job) as String
        job.abort() as None
        return result
      end
    end
    job.abort()
    error

class \nodoc\ _TestLiveDisks
  let h: pt.TestHelper
  let c: _TestPairDisk
  let l: _TestPairDisk
  let left: _PairDirectory
  let right: _PairDirectory

  new create(h': pt.TestHelper, s: _PairSample) ? =>
    h = h'
    let epoch = s.request.epoch
    c = _TestPairDisk(h, s.left, epoch)?
    l = _TestPairDisk(h, s.right, epoch)?
    left = _TestLivePair.open(c.dir, s.left.role)?
    right = _TestLivePair.open(l.dir, s.right.role)?

  fun ref dispose() =>
    left.dispose()
    right.dispose()

  fun ref locked(s: _PairSample) =>
    h.assert_true(c.open() is _StoreLocked)
    h.assert_true(l.open() is _StoreLocked)
    h.assert_true(s.source.is_paused(s.left_pause))
    h.assert_true(s.dest.is_paused(s.right_pause))

  fun ref publish(
    s: _PairSample,
    expected: _SavedPair,
    prior: (_PreparedPair | None) = None)
    : (_PreparedPair, _DecidedPair) ?
  =>
    let f = _TestLivePair
    let writing = f.prepare(right, s) as _PreparingPair
    f.prepare(right, s) as String
    let p = f.finish(writing)? as _PreparedPair
    locked(s)
    let msg = p.message
    h.assert_eq[U64](s.request.cp_id, msg.cp_id)
    h.assert_eq[U64](s.request.epoch, msg.epoch)
    h.assert_array_eq[U8](expected.digest, msg.digest)
    match prior
    | let old: _PreparedPair =>
      let failure = old.promote(_CoordCommit(7, 1)) as String
      h.assert_eq[String]("checkpoint / write / preparation closed", failure)
    end
    f.prepare(right, s) as String
    _TestEpoch.file(h, l, "pair.pending", None)?
    _TestEpoch.file(h, l, "pair.prepared", expected.listener)?
    let job = f.decide(left, s, msg) as _DecidingPair
    f.decide(left, s, msg) as String
    let done = f.finish(job)? as _DecidedPair
    locked(s)
    _TestEpoch.file(h, c, "pair.pending", None)?
    _TestEpoch.file(h, c, "pair.current", expected.connector)?
    h.assert_eq[U64](s.request.position, done.meta.position)
    h.assert_eq[U64](msg.cp_id, done.meta.cp_id)
    h.assert_eq[U64](msg.epoch, done.meta.commit_epoch)
    h.assert_array_eq[U8](expected.digest, done.meta.peer_digest)
    let vote = p.promote(done.message) as _OutputPrepared
    h.assert_is[_OutputPrepared](s.vote, vote)
    locked(s)
    _TestEpoch.file(h, l, "pair.current", expected.listener)?
    _TestEpoch.file(h, l, "pair.prepared", None)?
    (p, done)
