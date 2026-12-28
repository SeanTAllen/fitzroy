interface tag _InputLifecycle
  be input_ready(source: _ReplaySource)
  be input_settled(source: _ReplaySource, result: (_InputTurn | String))

interface tag _InputObserver is _InputLifecycle
  be input_record(source: _ReplaySource, turn: _InputTurn, body: _Bytes)
  be input_checkpoint(source: _ReplaySource, turn: _InputTurn)

class _SourceTarget is _InputTarget
  let _source: _ReplaySource
  var _turn: _InputTurn

  new create(source: _ReplaySource, turn: _InputTurn) =>
    _source = source
    _turn = turn

  fun identity(): Any tag => _source

  fun ref completed(turn: _InputTurn) =>
    _source.input_completed(_turn = turn, turn)

  fun ref committed(turn: _InputTurn) =>
    _source.input_committed(_turn = turn, turn)

  fun ref cancel() => _source.dispose()
