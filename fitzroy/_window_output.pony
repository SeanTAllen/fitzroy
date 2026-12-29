class _WindowOutput[B: Any val]
  let _dest: _Step[B]
  let _skip: Array[ByteSeq] val = []
  var _frame: U64 = 0
  var _group: U64 = 0

  new create(dest: _Step[B]) => _dest = dest

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _dest.key_counts(consume out)

  fun ref input(frame: U64, result: (B | None)): _Result =>
    if _frame != frame then
      _frame = frame
      _group = _group + 1
    end
    _emit(result)

  fun ref swept(result: (B | None)): _Result =>
    // Each swept key gets its own downstream expansion budget.
    _group = _group + 1
    _emit(result)

  fun ref _emit(result: (B | None)): _Result =>
    // None would end the sweep. Empty buffers skip just this result.
    match \exhaustive\ result
    | None => _skip
    | let value: B => _dest(value, _group)
    end
