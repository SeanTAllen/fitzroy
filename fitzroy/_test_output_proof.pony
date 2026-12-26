use files = "files"

class \nodoc\ val _TestOutputProof
  let dir: files.FilePath
  let binding: _LedgerBinding
  let data: _Bytes = [0; 255; 1; 0]
  let receipt: _LedgerReceipt

  new val create(dir': files.FilePath) ? =>
    dir = dir'
    binding = _SegmentFixture.binding()?
    receipt = _Live.seal(binding, 3, None, 2, 4, ["".array(); data])?

  fun locked() ? =>
    if not _WriterFixture.held(dir) then error end
    match _LedgerStorage.load(dir, binding.receiver)
    | _StoreLocked => None
    | let owner: _LockedLedger =>
      owner.dispose()
      error
    else error
    end

  fun reopened(mode: String) ? =>
    let owner = _Resolution.open(dir)?
    owner.dispose()
    if (mode == "vote") or (mode == "resolve") or (mode == "live") then
      let state = owner.manifest as _LedgerState
      let fence: U64 = if mode == "resolve" then 4 else 3 end
      if (state.fence != fence) or (not binding.matches(state.binding)) then
        error
      end
      if mode == "vote" then
        if (state.head isnt None) or (owner.location isnt _AtAttempt) then
          error
        end
        let p = state.next as _LedgerPrepared
        if not receipt.matches(p.receipt) then error end
      else
        if (state.next isnt None) or
          (not receipt.matches(state.head as _LedgerReceipt))
        then error
        end
      end
      snapshot(mode != "vote")?
    end

  fun snapshot(visible: Bool) ? =>
    let read = _RestartOutput
    let input = _LedgerSnapshot(dir)
    try
      let header = read._pull(input)? as _SnapshotHeader
      let position: U64 = if visible then 4 else 0 end
      if (header.position != position) or
        (not binding.matches(header.binding as _LedgerBinding))
      then error
      end
      if visible then
        read._interval(input, 1, 3, 4, 2)?
        read._record(input, 1, 2, "")?
        read._record(input, 2, 2, String.from_array(data))?
      end
      if read._pull(input)? isnt _SnapshotEnd then error end
    else error
    then input.dispose()
    end
