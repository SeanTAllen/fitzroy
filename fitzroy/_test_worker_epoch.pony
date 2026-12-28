use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerEpoch is pt.UnitTest
  fun name(): String => "ledger/worker/epoch"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let job = f.spec()?
    let good = f.bytes(job, f.id(), 0)?
    h.assert_eq[USize](93, good.size())
    let max = U64.max_value()
    for epoch in [as U64: 0; 1; 0xff00_1234_5678_90ab; max - 1; max].values() do
      _CheckWorkerEpoch(h, job, f.id(), epoch)?
    end
    let root = _ReceiverFixture.root(h)?
    var n: USize = 0
    while n < good.size() do
      _reject(h, root, n.string(), job, good.trim(0, n))?
      n = n + 1
    end
    _reject(h, root, "extra", job, _Join([good; "x"]))?
    let zero = _LedgerFixture.bytes(0, 16)
    _reject(h, root, "zero", job, f.bytes(job, zero, 0)?)?
    for magic in ["FZWE\x02"; "FZEP\x01"].values() do
      let name' = if magic == "FZWE\x02" then "version" else "magic" end
      _reject(h, root, name', job, f.bytes(job, f.id(), 0, magic)?)?
    end
    let damaged: _Bytes =
      recover val
        let a: Array[U8] = good.clone()
        a(92)? = a(92)? xor 1
        a
      end
    _reject(h, root, "checksum", job, damaged)?
    let last: _Bytes = recover val Array[U8].init(0, 15) .> push(1) end
    _CheckWorkerEpoch(h, job, last, 1)?
    let fresh = _SubDir(h, root, "last-byte")?
    let lineage = _CommittedStorage.init(fresh, job, _FixedClusterGen(last))
    h.assert_array_eq[U8](last, lineage as _Bytes)
    f.reserved(h, fresh, job, last, 1)?
    let gen =
      recover val
        pt.Generators.zip3[U64, U64, U64](
          pt.Generators.u64(),
          pt.Generators.u64(),
          pt.Generators.u64())
      end
    h.for_all[(U64, U64, U64)](gen)(
      {(data, h')(job, last) =>
        (let low, let high, let epoch) = data
        let id =
          recover val
            let a = Array[U8](16)
            var i: U64 = 0
            while i < 16 do
              let word = if i < 8 then low else high end
              a.push((word >> ((i % 8) * 8)).u8())
              i = i + 1
            end
            a
          end
        let valid = if (low == 0) and (high == 0) then last else id end
        try _CheckWorkerEpoch(h', job, valid, epoch)?
        else h'.fail("epoch encoding failed")
        end
      })?

  fun _reject(
    h: pt.TestHelper,
    root: files.FilePath,
    case_name: String,
    job: _CommittedSpec,
    data: _Bytes)
    ?
  =>
    let f = _TestWorkerFixture
    _WorkerEpochFile.decode(job, data) as String
    for mask in [as USize: 10; 11; 14].values() do
      let d = _SubDir(h, root, case_name + "-" + mask.string())?
      f.seed(d, data, mask)?
      if mask == 14 then
        f.reject(_CommittedStorage.reserve(d, job, f.id()))?
      else _CommittedStorage.init(d, job, f.gen()) as String
      end
      f.check(h, d, data, mask)?
    end

primitive \nodoc\ _CheckWorkerEpoch
  fun apply(h: _SnapCheck, job: _CommittedSpec, id: _Bytes, n: U64) ? =>
    let data = _TestWorkerFixture.bytes(job, id, n)?
    let found = _WorkerEpochFile.decode(job, data) as _WorkerEpoch
    h.assert_eq[U64](n, found.epoch)
    h.assert_array_eq[U8](id, found.lineage)
    let saved = _WorkerEpochFile.encode(job, _WorkerEpoch(id, n)?) as _Bytes
    h.assert_array_eq[U8](data, saved)
