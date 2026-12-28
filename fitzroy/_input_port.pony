interface _InputPort
  fun ref ready()
  fun ref record(turn: _InputTurn, body: _Bytes)
  fun ref checkpoint(turn: _InputTurn)
  fun ref settled(result: (_InputTurn | String))

class _SenderPort is _InputPort
  let _source: _ReplaySource
  let _observer: _InputObserver
  let _events: _InputLifecycle

  new create(
    source: _ReplaySource,
    observer: _InputObserver,
    events: _InputLifecycle)
  =>
    _source = source
    _observer = observer
    _events = events

  fun ref ready() => _events.input_ready(_source)

  fun ref record(turn: _InputTurn, body: _Bytes) =>
    _observer.input_record(_source, turn, body)

  fun ref checkpoint(turn: _InputTurn) =>
    _observer.input_checkpoint(_source, turn)

  fun ref settled(result: (_InputTurn | String)) =>
    _events.input_settled(_source, result)
