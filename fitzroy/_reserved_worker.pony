class _ReservedWorker
  let _dir: _OutputDirectory
  let _spec: _CommittedSpec
  let driver: _Driver
  let decision: _WorkerDecision

  new _create(
    dir: _OutputDirectory,
    spec: _CommittedSpec,
    driver': _Driver iso,
    decision': _WorkerDecision)
  =>
    _dir = dir
    _spec = spec
    driver = consume driver'
    decision = decision'

  fun ref dispose() =>
    driver.close()
    _dir.dispose()
