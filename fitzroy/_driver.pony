type _Action is (Array[ByteSeq] val | String | None)

// Finish the innermost iterator before asking its parent for another
// value. Each bound stage can occupy at most one slot on the stack.
class _Driver
  let _head: _Step[Array[U8] val]
  embed _stack: Array[_Pending] = Array[_Pending]
  var _records: U64 = 0
  var _waiting: Bool = false
  var _stopped: Bool = false

  new create(head: _Step[Array[U8] val]) => _head = head

  fun records(): U64 => _records
  fun pending(): Bool => _stack.size() > 0
  fun blocked(): Bool => _waiting or _stopped

  fun ref start(payload: Array[U8] val): _Action =>
    if blocked() or pending() then _Unreachable() end
    try _records = _records +? 1
    else
      return "input / record count overflow"
    end
    _accept(_head(payload, _records))

  fun ref resume(): _Action =>
    if blocked() then return None end
    try
      match \exhaustive\ _stack(_stack.size() - 1)?.pull()
      | None => _stack.pop()?; None
      | let result: _Result => _accept(result)
      end
    else
      _Unreachable()
    end

  fun ref _accept(result: _Result): _Action =>
    match \exhaustive\ result
    | let child: _Pending =>
      _stack.push(child)
      None
    | let output: Array[ByteSeq] val =>
      if output.size() > 0 then
        _waiting = true
        output
      end
    | let reason: String =>
      _stopped = true
      reason
    end

  fun ref written(): Bool =>
    if (not _waiting) or _stopped then return false end
    _waiting = false
    true

  fun ref close(): (String | None) =>
    _stopped = true
    if _waiting then "output / incomplete write"
    elseif pending() then "input / incomplete computation"
    end
