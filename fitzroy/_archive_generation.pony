use c = "collections"

class val _Generation
  let name: String
  let position: U64
  let finalized: Bool

  new val create(image: _VerifiedCheckpoint) =>
    position = image.position
    finalized = image.finalized
    let marker = if finalized then "-f-" else "-n-" end
    name =
      "checkpoint-" + position.string() + marker + _ReceiverHex(image.digest)

  new val parse(leaf: String) ? =>
    let parts = leaf.split("-")
    if (parts.size() != 4) or (parts(0)? != "checkpoint") then error end
    position = parts(1)?.u64(10)?
    if parts(1)? != position.string() then error end
    finalized =
      match parts(2)?
      | "f" => true
      | "n" => false
      else error
      end
    let digest = parts(3)?
    if digest.size() != 64 then error end
    for b in digest.values() do
      _ParseId._digit(b)?
    end
    name = leaf

  fun follows(previous: _Generation): Bool =>
    (not previous.finalized) and
      ((position > previous.position) or
        ((position == previous.position) and finalized))

primitive _ArchiveLeaf
  fun valid(leaf: String): Bool =>
    if (leaf.size() != 18) or (not leaf.at(".incoming.")) then return false end
    var i: USize = 10
    try
      while i < leaf.size() do
        let b = leaf(i)?
        if not (((b >= 'a') and (b <= 'z')) or
          ((b >= 'A') and (b <= 'Z')) or ((b >= '0') and (b <= '9')))
        then
          return false
        end
        i = i + 1
      end
      true
    else false
    end

// Directory order is arbitrary. A finalized checkpoint must be last even
// when the scan visits it before an earlier image at the same position.
class _ArchiveHistory
  let _positions: c.Set[U64] = c.Set[U64]
  var _latest: (_Generation | None) = None

  fun latest(): (_Generation | None) => _latest

  fun ref add(generation: _Generation) ? =>
    if not generation.finalized then
      if _positions.contains(generation.position) then error end
      _positions.set(generation.position)
    end
    match _latest
    | let prior: _Generation =>
      if prior.follows(generation) then return end
      if not generation.follows(prior) then error end
    end
    _latest = generation
