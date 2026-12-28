use pt = "pony_test"

class \nodoc\ iso _TestPairImageIO is pt.UnitTest
  fun name(): String => "committed/coord/image/io"

  fun apply(h: pt.TestHelper) ? =>
    let p = _PairFixture.counters()?
    let saved = p.save(h)?
    let decision = _PairBytes.decision(p, saved.connector)?
    let wrong_role = "checkpoint / read / wrong worker role"
    let left = _ReadImage(saved.connector)
    let right = _ReadImage(saved.listener)
    h.assert_eq[String](
      wrong_role,
      _PairImage.restore_connector(p.right, p.receiver, 8, right) as String)
    h.assert_eq[String](
      wrong_role,
      _PairImage.restore_listener(p.left, p.sender, 8, decision, left)
        as String)
    h.assert_eq[USize](0, left.reads)
    h.assert_eq[USize](0, right.reads)
    for listener in [false; true].values() do
      let data = if listener then saved.listener else saved.connector end
      let io = "checkpoint / read / IO failed"
      var i: USize = 0
      while i <= data.size() do
        let reader = _ReadImage(data, 1, i)
        _reject(h, _open(p, listener, decision, reader), io)?
        h.assert_eq[USize](i + 1, reader.reads)
        i = i + 1
      end
      let short = data.trim(0, data.size() - 1)
      let last = data(data.size() - 1)?
      let bad: _Bytes = _Join([short; [last xor 1]])
      for bytes in [short; bad; _Join([data; "!"])].values() do
        _reject(
          h,
          _open(p, listener, decision, _ReadImage(bytes)),
          _PairBytes.invalid())?
      end
      for (n, b) in [as (USize, USize): (0, 64); (64, 0)].values() do
        let input = _ReadImage(data)
        _reject(
          h,
          _open(p, listener, decision, input, n, b),
          "checkpoint / read / invalid budget")?
        h.assert_eq[USize](0, input.reads)
        let out = _CaptureImage
        h.assert_eq[String](
          "checkpoint / write / invalid budget",
          _save(p, listener, out, saved.digest, n, b) as String)
        h.assert_eq[USize](0, out.writes)
      end
      let capture = _CaptureImage
      let job = _save(p, listener, capture, saved.digest) as _Snapshot
      _FinishSnap(h, job)?
      h.assert_array_eq[U8](data, capture.data())
      h.assert_eq[String](
        "checkpoint / write / snapshot already finished", job.step() as String)
      i = 1
      while i <= capture.writes do
        let out = _CaptureImage(i)
        let problem = "checkpoint / write / IO failed"
        match \exhaustive\ _save(p, listener, out, saved.digest)
        | let early: String => h.assert_eq[String](problem, early)
        | let work: _Snapshot =>
          h.assert_eq[String](problem, work.step() as String)
          h.assert_eq[String](problem, work.step() as String)
          h.assert_true(work.digest() is None)
        end
        h.assert_eq[USize](i, out.writes)
        h.assert_true(p.source.is_paused(p.left_pause))
        h.assert_true(p.dest.is_paused(p.right_pause))
        i = i + 1
      end
    end

  fun _save(
    p: _PairSample,
    listener: Bool,
    out: _CaptureImage,
    digest: _Bytes,
    entries: USize = 64,
    bytes: USize = 4096)
    : (_Snapshot | String)
  =>
    if listener then p.prepare(out, entries, bytes)
    else p.decide(out, digest, entries, bytes)
    end

  fun _open(
    p: _PairSample,
    listener: Bool,
    d: _PairDecision,
    input: _ReadImage,
    entries: USize = 64,
    bytes: USize = 4096)
    : (_PairConnectorRestore | _CommittedRestore | String)
  =>
    if listener then
      _PairImage.restore_listener(
        p.right, p.receiver, 8, d, input, entries, bytes)
    else
      _PairImage.restore_connector(p.left, p.sender, 8, input, entries, bytes)
    end

  fun _reject(
    h: pt.TestHelper,
    result: (_PairConnectorRestore | _CommittedRestore | String),
    reason: String)
    ?
  =>
    match \exhaustive\ result
    | let problem: String => h.assert_eq[String](reason, problem)
    | let job: _PairConnectorRestore =>
      h.assert_eq[String](reason, job.step() as String)
      h.assert_eq[String](reason, job.step() as String)
    | let job: _CommittedRestore =>
      h.assert_eq[String](reason, job.step() as String)
      h.assert_eq[String](reason, job.step() as String)
    end

class \nodoc\ iso _TestPairImageSteps is pt.UnitTest
  fun name(): String => "committed/coord/image/steps"

  fun apply(h: pt.TestHelper) ? =>
    for (n, b) in [as (USize, USize): (1, 4096); (64, 1)].values() do
      _source(h, n, b)?
      _listener(h, n, b)?
    end
    let p = _PairFixture.counters(0)?
    let out = _CaptureImage
    let work = p.prepare(out) as _Snapshot
    work.step() as _StepProgress
    let calls = out.writes
    h.assert_true(p.dest.unpause(p.right_pause))
    let token = p.dest.pause() as _DriverPause
    h.assert_eq[String](
      "checkpoint / write / driver not paused", work.step() as String)
    h.assert_eq[USize](calls, out.writes)
    h.assert_true(work.digest() is None)
    h.assert_true(p.dest.is_paused(token))

  fun _source(h: pt.TestHelper, n: USize, b: USize) ? =>
    let p = _PairFixture.counters(6)?
    let saved = p.save(h)?
    let work = p.decide(_CaptureImage, saved.digest, n, b) as _Snapshot
    _cancel(h, work, p.source, p.left_pause)?
    let input = _ReadImage(saved.connector)
    let job =
      _PairImage.restore_connector(p.left, p.sender, 8, input, n, b)
        as _PairConnectorRestore
    job.step() as _StepProgress
    let calls = input.reads
    job.abort()
    h.assert_eq[String](
      "checkpoint / read / restore aborted", job.step() as String)
    h.assert_eq[USize](calls, input.reads)

  fun _listener(h: pt.TestHelper, n: USize, b: USize) ? =>
    let p = _PairFixture.counters(0)?
    let saved = p.save(h)?
    let work = p.prepare(_CaptureImage, n, b) as _Snapshot
    _cancel(h, work, p.dest, p.right_pause)?
    let input = _ReadImage(saved.listener)
    let decision = _PairBytes.decision(p, saved.connector)?
    let job =
      _PairImage.restore_listener(p.right, p.receiver, 8, decision, input, n, b)
        as _CommittedRestore
    job.step() as _StepProgress
    let calls = input.reads
    job.abort()
    h.assert_eq[String](
      "checkpoint / read / restore aborted", job.step() as String)
    h.assert_eq[USize](calls, input.reads)

  fun _cancel(h: pt.TestHelper, job: _Snapshot, d: _Driver, pause: _DriverPause)
    ?
  =>
    job.step() as _StepProgress
    h.assert_true(job.digest() is None)
    job.abort()
    h.assert_eq[String](
      "checkpoint / write / snapshot aborted", job.step() as String)
    h.assert_true(job.digest() is None)
    h.assert_true(d.is_paused(pause))
