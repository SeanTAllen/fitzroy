use pt = "pony_test"

class \nodoc\ _TestPairRoots
  let c: _TestPairDisk
  let l: _TestPairDisk
  let store: _History
  let io: _TestPublishProbe
  let head: (_LedgerReceipt | None)
  let digest: (_Bytes | None)

  new create(
    h: pt.TestHelper,
    index: USize,
    epoch: U64 = 8,
    fault: String = "",
    app: CommittedApplication = _CutExample())
    ?
  =>
    let left = _PairContract(app, _CoordConnectorRole, index)?
    let right = _PairContract(app, _CoordListenerRole, index)?
    c = _TestPairDisk(h, left, epoch - 1)?
    l = _TestPairDisk(h, right, epoch - 1)?
    let binding = right.binding(_TestWorkerFixture.id())?
    store = _History(_ReceiverFixture.root(h)?, binding)?
    io = _TestPublishProbe(h, c.dir, fault, "decide-", "pair.lock")
    head = None
    digest = None

  new reopen(
    h: pt.TestHelper,
    prior: _TestPairRoots,
    receipt: (_LedgerReceipt | None),
    expected: (_Bytes | None))
  =>
    c = prior.c
    l = prior.l
    store = prior.store
    io = _TestPublishProbe(h, c.dir, "", "decide-", "pair.lock")
    head = receipt
    digest = expected

  new last(h: pt.TestHelper) ? =>
    let saved =
      _TestReconciliationFixture(h, "restore" where position = U64.max_value())?
    c = saved.c
    l = saved.l
    store = saved.store
    io = _TestPublishProbe(h, c.dir, "", "decide-", "pair.lock")
    head = saved.selected
    digest = _PairBytes.digest(saved.current as _Bytes)
