use buffered = "buffered"
use files = "files"

// Two "a,b" frames increment one first-stage counter twice. The split
// produces a repeated "a" and a different second key for each frame.
class \nodoc\ val _TestWorkerImage
  let job: _CommittedSpec
  let vote: _LedgerReceipt
  let current: _Bytes
  let pending: _Bytes = "unfinished".array()

  new val create(
    epoch: U64 = 5,
    width: USize = 8,
    lineage: _Bytes = _TestWorkerFixture.id())
    ?
  =>
    job = _TestWorkerFixture.spec()?
    let b = job.binding(lineage)?
    vote = _LedgerFixture.second(b, epoch, 2, 1 where pos = 2, count = 2)
    let w: buffered.Writer = buffered.Writer
    w.u64_be(1)
    _entry(w, "a,b", 2)
    w.u64_be(3)
    _entry(w, "a", 20, width)
    _entry(w, "b:1", 10)
    _entry(w, "b:2", 10)
    current = _TestCommittedFixture.image(job, vote, _Join(w.done()))?

  fun tag _entry(w: buffered.Writer, key: String, n: U8, width: USize = 8) =>
    w.u32_be(key.size().u32())
    w.u32_be(width.u32())
    w.write(key)
    w.write(_LedgerFixture.bytes(0, width - 1))
    w.u8(n)

  fun record(epoch: U64): _Bytes ? =>
    _TestWorkerFixture.bytes(job, _TestWorkerFixture.id(), epoch)?

  fun seed(dir: files.FilePath, epoch: U64 = 7, mask: USize = 58) ? =>
    _TestWorkerFixture.seed(
      dir, record(epoch)?, mask where current = current, pending = pending)?

  fun verify(dir: files.FilePath, epoch: U64, mask: USize = 26) ? =>
    _TestWorkerFixture.verify(
      dir, record(epoch)?, mask where current = current, pending = pending)?

  fun open(
    dir: files.FilePath,
    ops: (_LedgerOps | None) = None,
    entries: USize = 1,
    bytes: USize = 4096)
    : (_OpeningWorker | _StoreLocked | String)
  =>
    _CommittedStorage.open(
      dir, job, _TestWorkerFixture.id(), ops, entries, bytes)

  fun finish(opening: _OpeningWorker): (_ReservedWorker, USize) ? =>
    var n: USize = 0
    while n < 16 do
      n = n + 1
      match \exhaustive\ opening.step()
      | _StepProgress => None
      | let w: _ReservedWorker => return (w, n)
      | let _: String => error
      end
    end
    opening.dispose()
    error

  fun resume(worker: _ReservedWorker, session: U64): String ? =>
    let d = worker.decision
    if (d.session != session) or (not d.binding.matches(vote.binding)) or
      (not vote.matches(d.receipt as _LedgerReceipt))
    then
      error
    end
    let driver = worker.driver
    if (driver.completed() != 2) or (not driver.idle()) then error end
    let outputs = String
    var action = driver.start("a,b".array())
    var turns: USize = 0
    while turns < 16 do
      turns = turns + 1
      match \exhaustive\ action
      | let chunks: Array[ByteSeq] val =>
        outputs.append(_Join(chunks))
        outputs.push(' ')
        if not driver.written() then error end
      | let _: String => error
      | None => None
      end
      if not driver.pending() then break end
      action = driver.resume()
    end
    if not driver.idle() or (driver.completed() != 3) then error end
    outputs.append(d.session.string())
    outputs.clone()
