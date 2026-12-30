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

  new val merged(
    left: _PartitionPath,
    right: _PartitionPath,
    shared: USize,
    side: (_InputSide | None))
  =>
    connector = side is _LeftInput
    (state, stateless) =
      recover val
        let keyed = Array[USize]
        let plain = Array[USize]
        left.partitions(keyed, plain)
        if side isnt _LeftInput then
          // Keep the same positions when the left stages run on the peer.
          let offset = keyed.size() + plain.size()
          if side is _RightInput then
            keyed.clear()
            plain.clear()
          end
          let keys = Array[USize]
          let steps = Array[USize]
          right.partitions(keys, steps)
          for k in keys.values() do keyed.push(offset + k) end
          for s in steps.values() do plain.push(offset + s) end
          let base = offset + keys.size() + steps.size()
          keyed.push(base + 1)
          var i: USize = 2
          while i <= shared do
            plain.push(base + i)
            i = i + 1
          end
        end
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
