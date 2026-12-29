interface ref _ByKey[A: Any val]
  fun key_counts(out: Array[USize] iso): Array[USize] iso^
  fun ref selected(input: A, key: String, frame: U64): _Result
