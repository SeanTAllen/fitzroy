use pt = "pony_test"

class \nodoc\ iso _TestPairConnector is pt.UnitTest
  fun name(): String => "committed/coord/connector/cuts"

  fun apply(h: pt.TestHelper) =>
    for (i, count) in _CutExample.counts().pairs() do
      try
        let f = _TestConnectorRun(h, i)?
        try _check(f, count)?
        else error
        then f.dispose()?
        end
      else h.fail("connector failed at cut " + i.string())
      end
    end

  fun _check(f: _TestConnectorRun, count: U64) ? =>
    let h = f.h
    f.first()?
    h.assert_eq[U64](count, f.l.sequence)
    let first = f.barrier(1)?
    h.assert_eq[U64](4, first.count)
    f.input("/")?
    let second = f.barrier(2)?
    if count == 4 then h.assert_eq[U64](4, f.l.sequence) end
    h.assert_eq[U64](0, second.count)
    h.assert_array_eq[U8](first.digest, second.previous)
    f.input("/x")?
    let third = f.barrier(3)?
    h.assert_eq[U64](1, third.count)
    h.assert_array_eq[U8](second.digest, third.previous)
    if count == 4 then h.assert_eq[U64](5, f.l.sequence) end
    f.drain()?
    _TestPairVisible(f.l, 7)?

primitive \nodoc\ _TestPairVisible
  fun apply(f: _TestListenerRun, position: U64, epoch: U64 = 8) ? =>
    check(f.client, position, epoch, f.epoch)?

  fun check(
    client: _TestOutputPair,
    position: U64,
    epoch: U64,
    active: U64)
    ?
  =>
    let h = client.h
    let probe = _SnapshotProbe
    let snapshot = _LedgerSnapshot(client.store.dir, probe)
    try
      let pull = _PullSnapshot(h, snapshot, probe)
      let hdr = pull() as _SnapshotHeader
      h.assert_eq[U64](position, hdr.position)
      if position >= 5 then
        _interval(h, pull, epoch, 1, 5, 4)?
        client._read(pull, 1, 2, 1, "")?
        client._read(pull, 2, 2, 2, "")?
        client._read(pull, 3, 2, 3, "\x00z=1")?
        client._read(pull, 4, 4, 1, "\x00x=3")?
      end
      if position == 7 then _interval(h, pull, 8, 2, 6, 0)? end
      if position > 5 then
        let cp: U64 = if position == 7 then 3 else 2 end
        _interval(h, pull, active, cp, position, 1)?
        client._read(pull, 1, position, 1, "\x00x=4")?
      end
      pull() as _SnapshotEnd
      pull.retired()
    else error
    then snapshot.dispose()
    end

  fun _interval(
    h: pt.TestHelper,
    pull: _PullSnapshot,
    epoch: U64,
    cp: U64,
    position: U64,
    count: U64)
    ?
  =>
    let i = pull() as _SnapshotInterval
    h.assert_eq[U64](epoch, i.epoch)
    h.assert_eq[U64](cp, i.cp_id)
    h.assert_eq[U64](position, i.position)
    h.assert_eq[U64](count, i.count)
