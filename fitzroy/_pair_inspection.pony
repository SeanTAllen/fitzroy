class val _PairProof
  let header: (_ImageMeta | _LedgerReceipt)
  let digest: _Bytes

  new val _create(header': (_ImageMeta | _LedgerReceipt), digest': _Bytes) =>
    header = header'
    digest = digest'

class _PairInspection
  let _restore: _Restore
  let _header: (_ImageMeta | _LedgerReceipt)

  new _create(job: _Restore, header: (_ImageMeta | _LedgerReceipt)) =>
    _restore = job
    _header = header

  fun ref step(): (_StepProgress | _PairProof | String) =>
    match \exhaustive\ _restore.step()
    | let status: (_StepProgress | String) => status
    | let _: _Driver iso =>
      match _restore.digest()
      | let sum: _Bytes => _PairProof._create(_header, sum)
      else "checkpoint / read / missing image digest"
      end
    end

  fun ref abort() => _restore.abort()
