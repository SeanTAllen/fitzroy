class \nodoc\ _Transcript
  """
  Retain a bounded prefix of each stream. An overflow invalidates the run
  even if the retained bytes match the expected output.
  """
  let _limit: USize
  embed _bytes: String ref = String
  var _overflow: Bool = false

  new create(limit: USize = 4096) =>
    _limit = limit

  fun ref append(data: ByteSeq) =>
    let available = _limit - _bytes.size()
    if data.size() > available then _overflow = true end
    _bytes.append(data, 0, available)

  fun starts_with(prefix: String): Bool => _bytes.at(prefix)

  fun overflow(): Bool => _overflow

  fun string(): String => _bytes.clone()
