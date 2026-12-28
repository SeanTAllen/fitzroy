use buffered = "buffered"
use files = "files"

class \nodoc\ val _TestPublication
  let job: _CommittedSpec
  let prior: (_LedgerReceipt | None)
  let vote: _LedgerReceipt
  let old: _Bytes
  let next: _Bytes

  new val create(genesis: Bool = false) ? =>
    job = _TestCommittedFixture.job(_CoordApp.filtered_keyed())?
    let b = job.binding(_TestWorkerFixture.id())?
    let g = _LedgerFixture
    if genesis then
      prior = None
      old = []
      vote = _LedgerReceipt(b, 8, 1, 0, g.bytes(0), 1, 1, g.bytes(3))
      next = image(job, vote, 10)?
    else
      let head = _LedgerReceipt(b, 5, 1, 0, g.bytes(0), 1, 1, g.bytes(3))
      prior = head
      old = image(job, head, 10)?
      vote = g.second(b, 8, 2, 1, head.digest, 2, 1)
      next = image(job, vote, 20)?
    end

  fun tag image(spec: _CommittedSpec, r: _LedgerReceipt, count: U64)
    : _Bytes ?
  =>
    let w: buffered.Writer = buffered.Writer
    w.u64_be(1)
    w.u32_be(1)
    w.u32_be(8)
    w.write("a")
    w.u64_be(count)
    _TestCommittedFixture.image(spec, r, _Join(w.done()))?

  fun epoch(n: U64): _Bytes ? =>
    _TestWorkerFixture.bytes(job, _TestWorkerFixture.id(), n)?

  fun seed(dir: files.FilePath) ? =>
    let mask: USize = if prior is None then 10 else 26 end
    _TestWorkerFixture.seed(dir, epoch(7)?, mask where current = old)?

  fun open(dir: files.FilePath, ops: (_LedgerOps | None) = None)
    : _ReservedWorker ?
  =>
    let f = _TestWorkerFixture
    _TestReserve(dir, job, f.id(), ops)? as _ReservedWorker

  fun start(dir: files.FilePath, ops: (_LedgerOps | None) = None)
    : _TestWorkerDrive ?
  =>
    seed(dir)?
    let run = _TestWorkerDrive(open(dir, ops)?)?
    let result = run.frame("a")?
    let expected = if prior is None then "a=10" else "a=20" end
    if (result.size() != 1) or (result(0)? != expected) then error end
    run

  fun check(
    dir: files.FilePath,
    published: Bool,
    pending: (_Bytes | None) = None,
    session: U64 = 8)
    ?
  =>
    var mask: USize = if published or (prior isnt None) then 26 else 10 end
    let scratch: _Bytes =
      match pending
      | let bytes: _Bytes =>
        mask = mask or 32
        bytes
      else []
      end
    let current = if published then next else old end
    _TestWorkerFixture.verify(
      dir, epoch(session)?, mask where current = current, pending = scratch)?

  fun reopen(dir: files.FilePath, published: Bool): String ? =>
    let w = open(dir)?
    let d = w.decision()
    let head = if published then vote else prior end
    if (d.session != 9) or (not _SameHead(head, d.receipt)) then error end
    let run = _TestWorkerDrive(w)?
    let result = run.frame("a")?
    let expected =
      match (published, prior)
      | (true, None) => "a=20"
      | (true, _) => "a=30"
      | (false, None) => "a=10"
      else "a=20"
      end
    if (result.size() != 1) or (result(0)? != expected) then error end
    w.dispose()
    check(dir, published where session = 9)?
    result(0)?
