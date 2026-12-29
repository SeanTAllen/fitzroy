class val MergedPipeline[A: Any val, R: SourceMode = Plain]
  """
  A single stream of results from two keyed inputs.
  """
  let _path: _MergedPath[A]

  new val _create(path: _MergedPath[A]) => _path = path

  fun to[B: Any val](
    computation: StatelessComputation[A, B],
    max_outputs: USize)
    : MergedPipeline[B, R]
  =>
    """
    Add a stateless stage. Limit its total output for each source
    frame to max_outputs values. Zero prevents startup.
    """
    MergedPipeline[B, R]._create(
      _MergedSplit[A, B](_path, computation, max_outputs))

  fun to_sink(output: TCPSinkConfig[A]): MergedApplication[R] =>
    """
    Send the results from both inputs to the same TCP sink.
    """
    MergedApplication[R]._create(_MergedDirect[A](_path, output))
