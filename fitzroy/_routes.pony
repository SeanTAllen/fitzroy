class val _Routes
  let _launch: _Launch
  let edges: Array[_Edge] val

  new val create(launch: _Launch, edges': Array[_Edge] val) =>
    _launch = launch
    edges = edges'

  fun preferred(): USize =>
    // Avoid a round trip per child of the first expansion. If the first
    // stage selects a key, send that key to the state owner.
    for (i, edge) in edges.pairs() do
      match edge.kind
      | _Selected => return i
      | let stage: _Computed => return i - 1
      end
    end
    1

  fun val sender(index: USize): _Driver ? =>
    _Driver(_launch.before(edges(index)?)?)

  fun val receiver(index: USize): _Driver ? =>
    _Driver(_launch.after(edges(index)?)?)
