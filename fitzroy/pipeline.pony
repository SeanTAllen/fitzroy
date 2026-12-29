class val Pipeline[A: Any val, R: SourceMode = Plain]
  """
  A reusable pipeline with output type A. Adding a sink leaves this
  pipeline available for another application.
  """
  let _name: String
  let _path: _Path[A]

  new val _create(name: String, input: TCPSourceConfig[A]) =>
    _name = name
    _path = _Start[A](input)

  new val _create_replay(name: String, input: ReplaySourceConfig[A]) =>
    _name = name
    _path = _ReplayStart[A](input)

  new val _from(name: String, path: _Path[A]) =>
    _name = name
    _path = path

  fun local_key_by(key: KeyExtractor[A]): KeyedPipeline[A, R] =>
    """
    Keep state on the worker that receives the input. With one TCP
    source, the source worker runs the local stages and any following
    stateless computations until key_by or collect selects a global
    key. After a global selection, local stages stay on the sink worker.

    Before a two-worker merge, each source worker runs its local
    stages. Set max_outputs to 1 on the last stateless stage of the
    left branch if it has one.

    Use a plain TCP source. Replayable runs reject local state at startup.
    """
    KeyedPipeline[A, R]._create(_name, _path, key, _WorkerLocal)

  fun key_by(key: KeyExtractor[A]): KeyedPipeline[A, R] =>
    """
    Select a key for the next state computation or window.
    """
    KeyedPipeline[A, R]._create(_name, _path, key)

  fun collect(): KeyedPipeline[A, R] =>
    """
    Select a single global key for all inputs to the next computation
    or window. Set max_keys to 1. Use key_by for per-user totals.
    """
    key_by(_CollectKey[A])

  fun local_collect(): KeyedPipeline[A, R] =>
    """
    Select one key for all inputs on this worker. Set max_keys to 1.
    The same routing and source restrictions apply as for local_key_by.
    """
    local_key_by(_CollectKey[A])

  fun to_sink(output: TCPSinkConfig[A]): Application[R] =>
    """
    Complete an application with this sink. The pipeline stays reusable.
    """
    Application[R]._create(_Direct[A](_name, _path, output))

  fun _to_sinks(first: TCPSinkConfig[A], rest: Array[TCPSinkConfig[A]] val)
    : Application[R]
  =>
    if rest.size() == 0 then return to_sink(first) end
    Application[R]._create(_Direct[A](_name, _path, first, rest))

  fun to[B: Any val](
    computation: StatelessComputation[A, B],
    max_outputs: USize)
    : Pipeline[B, R]
  =>
    """
    Limit how many values this stateless stage can emit for one source
    frame. All calls for that frame share the limit. Zero prevents
    startup. An extra value stops the run.
    """
    Pipeline[B, R]._from(_name, _Split[A, B](_path, computation, max_outputs))

  fun _committed(codec: Codec[A], receiver_id: String): CommittedApplication =>
    CommittedApplication._create(
      _CommittedTerminal[A](_name, _path, codec, receiver_id))

  fun _bind(dest: _Step[A], slots: Array[_StateSlot]): _Head =>
    _path.bind(dest where slots = slots)
