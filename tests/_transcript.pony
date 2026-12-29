class \nodoc\ _Transcript
  """
  Retain a bounded prefix of each stream. An overflow invalidates the run
  even if the retained bytes match the expected output.
  """
  let _limit: USize
  embed _bytes: String ref = String
  var _lines: USize = 0
  var _overflow: Bool = false

  new create(limit: (USize | None) = None) =>
    _limit =
      match \exhaustive\ limit
      | let bytes: USize => bytes
      | None => 4096
      end

  fun ref append(data: ByteSeq) =>
    let available = _limit - _bytes.size()
    if data.size() > available then _overflow = true end
    _bytes.append(data, 0, available)

  fun ref startup(data: ByteSeq, lines_to_send: USize = 2): (String | None) =>
    """
    Publish the prefix when one of the startup lines completes.
    A worker can announce its address and readiness separately.
    """
    let offset = _bytes.size()
    append(data)
    if _lines < lines_to_send then
      let lines = _bytes.count("\n", offset.isize())
      if lines > 0 then
        _lines = _lines + lines
        return string()
      end
    end

  fun starts_with(prefix: String): Bool => _bytes.at(prefix)

  fun overflow(): Bool => _overflow

  fun string(): String => _bytes.clone()
