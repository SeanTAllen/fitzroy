use pt = "pony_test"

class \nodoc\ iso _TestPairListener is pt.UnitTest
  fun name(): String => "committed/coord/listener/cuts"

  fun apply(h: pt.TestHelper) =>
    for (i, count) in _CutExample.counts().pairs() do
      try
        let f = _TestListenerRun(h, i)?
        try _check(f, count)?
        else error
        then f.dispose()?
        end
      else h.fail("listener failed at cut " + i.string())
      end
    end

  fun _check(f: _TestListenerRun, count: U64) ? =>
    let h = f.h
    f.first()?
    h.assert_eq[U64](count, f.sequence)
    let first = f.barrier(1, 5)?
    h.assert_eq[U64](4, first.count)
    f.input("/")?
    let second = f.barrier(2, 6)?
    h.assert_eq[U64](0, second.count)
    h.assert_array_eq[U8](first.digest, second.previous)
    f.input("/x")?
    let third = f.barrier(3, 7)?
    h.assert_eq[U64](1, third.count)
    h.assert_array_eq[U8](second.digest, third.previous)
    let expected: Array[(U64, String)] val =
      [(2, ""); (2, ""); (2, "\x00z=1"); (4, "\x00x=3"); (7, "\x00x=4")]
    h.assert_eq[USize](expected.size(), f.records.size())
    for (i, pair) in expected.pairs() do
      (let frame, let value) = f.records(i)?
      h.assert_eq[U64](pair._1, frame)
      h.assert_eq[String](pair._2, value)
    end
    if count == 4 then h.assert_eq[U64](5, f.sequence) end
    f.drain(7)?
    let msg = _CoordConfirm(8, f.sequence, 7)
    f.worker.confirm(msg) as _StepDone
    f.worker.confirm(msg) as String

class \nodoc\ iso _TestListenerRestore is pt.UnitTest
  fun name(): String => "committed/coord/listener/restore"

  fun apply(h: pt.TestHelper) ? =>
    for more in [false; true].values() do
      let old = _TestReconciliationFixture(h, "restore")?
      let f = _TestListenerRun(h where saved = old)?
      try
        let position: U64 = if more then 2 else 1 end
        let sequence: U64 = if more then 1 else 0 end
        if more then
          f.input("a")?
          let next = f.barrier(2, 2)?
          let prior = old.selected as _LedgerReceipt
          h.assert_array_eq[U8](prior.digest, next.previous)
        end
        h.assert_eq[U64](sequence, f.sequence)
        f.drain(position)?
        f.worker.confirm(_CoordConfirm(8, sequence, position)) as _StepDone
      else error
      then f.dispose()?
      end
    end
