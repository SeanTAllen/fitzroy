primitive _PairOutcome
  fun apply(
    count: (U64 | None),
    failure: (String | None),
    cleanup: (String | None))
    : _PairResult
  =>
    match (failure, cleanup)
    | ("peer / cancelled", let detail: String)
      if detail.at("peer / cancelled / ") => return detail
    end
    match _ReplayResult(failure, cleanup).failure
    | let err: String => err
    else
      match count
      | let position: U64 => position
      else "peer / missing confirmation"
      end
    end

type _PairResult is (U64 | String)
