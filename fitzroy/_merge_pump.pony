trait _MergePump is _Written
  fun ref _credit(side: _InputSide)
  fun ref _drain()
  fun ref _schedule()
  fun ref _fail(reason: String)

  fun ref _advance(turns: _MergeTurns, sink: _LocalSink) =>
    while true do
      match \exhaustive\ turns.next()
      | let done: _MergeLane => _credit(done.side)
      | let output: (_SinkBuffers | _Batch) =>
        _DispatchOutput(sink, output, this)
        return
      | let reason: String =>
        _fail(reason)
        return
      | _MergeWait => return
      | _MergeDrain =>
        _drain()
        return
      | None =>
        _schedule()
        return
      end
    end
