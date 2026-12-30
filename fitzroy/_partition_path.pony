class val _Partitions
  let state: Array[USize] val
  let stateless: Array[USize] val
  let connector: Bool

  new val local(path: _PartitionPath) =>
    connector = false
    (state, stateless) =
      recover val
        let keyed = Array[USize]
        let plain = Array[USize]
        path.partitions(keyed, plain)
        (keyed, plain)
      end

  new val pair(edges: Array[_Edge] val, connector': Bool, cut: USize) =>
    connector = connector'
    let keyed = recover trn Array[USize] end
    let plain = recover trn Array[USize] end
    for (i, edge) in edges.pairs() do
      // A cut on a computation carries its result to the listener.
      if (i <= cut) == connector then
        match edge.kind
        | let stage: _Computed =>
          if stage.scope is None then plain.push(edge.position)
          else keyed.push(edge.position)
          end
        end
      end
    end
    state = consume keyed
    stateless = consume plain

interface val _PartitionPath
  fun partitions(state: Array[USize], stateless: Array[USize])
