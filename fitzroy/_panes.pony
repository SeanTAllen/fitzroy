type _PaneTree[S: Any ref] is (_Pane[S] | _Fork[S])

class _Pane[S: Any ref]
  let start: U64
  let acc: S
  var next: (_Pane[S] | None) = None

  new create(start': U64, acc': S) =>
    start = start'
    acc = acc'

  fun ref last(): _Pane[S] => this

// The two children differ at bit mask. Below this fork every mask
// is smaller, so a search takes at most 64 decisions.
class _Fork[S: Any ref]
  let mask: U64
  var left: _PaneTree[S]
  var right: _PaneTree[S]
  var _last: _Pane[S]

  new create(bit: U64, low: _PaneTree[S], high: _PaneTree[S]) =>
    mask = bit
    left = low
    right = high
    _last = high.last()

  fun ref last(): _Pane[S] => _last

  fun ref replace_right(high: _PaneTree[S]) =>
    right = high
    _last = high.last()

class _Panes[A: Any val, B: Any val, S: Any ref]
  let _agg: Aggregation[A, B, S]
  var _root: (_PaneTree[S] | None) = None
  var first: (_Pane[S] | None) = None

  new create(agg: Aggregation[A, B, S]) => _agg = agg

  fun occupied(): Bool => first isnt None

  fun ref update(start: U64, input: A) =>
    match _root
    | let root: _PaneTree[S] =>
      let tail = root.last()
      if tail.start == start then
        _agg.update(input, tail.acc)
      else
        _root = _insert(root, start, input, None)
      end
    else
      let leaf = _new_pane(start, input, None)
      _root = leaf
    end

  fun ref _insert(
    node: _PaneTree[S],
    start: U64,
    input: A,
    before: (_Pane[S] | None))
    : _PaneTree[S]
  =>
    let tail = node.last()
    let diff = start xor tail.start
    if diff == 0 then
      _agg.update(input, tail.acc)
      return node
    end
    let bit: U64 = 1 << (63 - diff.clz())
    match node
    | let fork: _Fork[S] if bit <= fork.mask =>
      if (start and fork.mask) == 0 then
        fork.left = _insert(fork.left, start, input, before)
      else
        fork.replace_right(_insert(fork.right, start, input, fork.left.last()))
      end
      fork
    else
      if start < tail.start then
        _Fork[S](bit, _new_pane(start, input, before), node)
      else
        _Fork[S](bit, node, _new_pane(start, input, tail))
      end
    end

  fun ref _new_pane(start: U64, input: A, before: (_Pane[S] | None))
    : _Pane[S]
  =>
    let leaf = _Pane[S](start, _agg.initial_accumulator())
    _agg.update(input, leaf.acc)
    match before
    | let prior: _Pane[S] => leaf.next = (prior.next = leaf)
    else leaf.next = (first = leaf)
    end
    leaf

  fun ref expire() =>
    match first
    | let leaf: _Pane[S] => first = leaf.next
    else _Unreachable()
    end
    _root =
      match _root
      | let fork: _Fork[S] => _remove_first(fork)
      end

  fun ref _remove_first(fork: _Fork[S]): _PaneTree[S] =>
    match fork.left
    | let child: _Fork[S] =>
      fork.left = _remove_first(child)
      fork
    else fork.right
    end

  // The checkpoint lists panes in increasing order. Only the right
  // spine can change when we append a decoded accumulator.
  fun ref restore(start: U64, state: S) =>
    let leaf = _Pane[S](start, state)
    match _root
    | let root: _PaneTree[S] =>
      let tail = root.last()
      tail.next = leaf
      let bit: U64 = 1 << (63 - (start xor tail.start).clz())
      _root = _append(root, bit, leaf)
    else
      first = leaf
      _root = leaf
    end

  fun ref _append(node: _PaneTree[S], bit: U64, leaf: _Pane[S]): _PaneTree[S] =>
    match node
    | let fork: _Fork[S] if bit < fork.mask =>
      fork.replace_right(_append(fork.right, bit, leaf))
      fork
    else _Fork[S](bit, node, leaf)
    end
