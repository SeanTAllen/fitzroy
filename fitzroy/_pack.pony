use buffered = "buffered"

class _Pack[A: Any val] is _Step[A]
  let _codec: Codec[A]
  let _edge: _Edge
  let _key: (KeyExtractor[A] | None)
  embed _send: _Transfer

  new create(
    edge: _Edge,
    key: (KeyExtractor[A] | None) = None,
    epoch: (U64 | None) = None)
    ?
  =>
    _edge = edge
    _codec = edge.codec[A]()?
    _key = key
    _send = _Transfer.for_epoch(epoch)?

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(input: A, frame: U64): _Result =>
    let key =
      match _key
      | let extract: KeyExtractor[A] =>
        let bytes = extract(input)
        if bytes.size() > _Limits.bytes() then
          return "peer / " + _edge.label() + " too large"
        end
        bytes
      end
    let chunks =
      try _codec.encode(input, buffered.Writer)?
      else return "peer / " + _edge.label() + " / value encoding failed"
      end
    match \exhaustive\ _send(chunks, frame, key)
    | let reason: String => reason + " / " + _edge.label()
    | let buffers: Array[ByteSeq] val => buffers
    end

class _Unpack[A: Any val] is _Inbound
  let _codec: Codec[A]
  let _edge: _Edge
  let _strict: Bool
  let _dest: (_Step[A] | _ByKey[A])
  let _keyed: Bool
  let _base_frame: U64
  let _expected_epoch: (U64 | None)
  var _floor: U64
  var _previous: U64

  new create(
    cut: _Cut,
    dest: _Step[A],
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    ?
  =>
    _Wire.check_epoch(base_frame, expected_epoch)?
    _edge = cut.edge
    _strict = cut.one_per_frame
    _codec = _edge.codec[A]()?
    _dest = dest
    _keyed = false
    _base_frame = base_frame
    _expected_epoch = expected_epoch
    _floor = base_frame
    _previous = base_frame

  new selected(
    cut: _Cut,
    dest: _ByKey[A],
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    ?
  =>
    _Wire.check_epoch(base_frame, expected_epoch)?
    _edge = cut.edge
    _strict = cut.one_per_frame
    _codec = _edge.codec[A]()?
    _dest = dest
    _keyed = true
    _base_frame = base_frame
    _expected_epoch = expected_epoch
    _floor = base_frame
    _previous = base_frame

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _dest.key_counts(consume out)

  fun original_frame(): U64 => _previous

  fun ref advance_floor(pos: U64) =>
    if pos > _floor then _floor = pos end

  fun ref apply(input: _Bytes, sequence: U64): _Result =>
    let record =
      try
        _Record(
          input, sequence, _previous, _keyed, _base_frame, _expected_epoch)?
      else return "peer / invalid transfer / " + _edge.label()
      end
    if record.frame <= _floor then
      return "peer / invalid frame / " + _edge.label()
    end
    if _strict then
      let expected_frame =
        try _base_frame +? sequence
        else return "peer / invalid frame / " + _edge.label()
        end
      if record.frame != expected_frame then
        return "peer / invalid frame / " + _edge.label()
      end
    end
    _previous = record.frame
    let value =
      try _codec.decode(record.body)?
      else return "peer / " + _edge.label() + " / value decoding failed"
      end
    match (record.key, _dest)
    | (None, let dest: _Step[A]) => dest(value, record.frame)
    | (let key: String, let dest: _ByKey[A]) =>
      dest.selected(value, key, record.frame)
    else
      _Unreachable()
      "peer / invalid destination"
    end

class _PackOutput[A: Any val] is _Step[A]
  embed _send: _Transfer
  let _encoder: TCPSinkEncoder[A]

  new create(encoder: TCPSinkEncoder[A], epoch: (U64 | None) = None) ? =>
    _send = _Transfer.for_epoch(epoch)?
    _encoder = encoder

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(input: A, frame: U64): _Result =>
    _send(_encoder(input, buffered.Writer), frame where encoded = true)

class _OutputBytes is _Head
  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(input: _Bytes, frame: U64): _Result =>
    if input.size() == 0 then [] else [as ByteSeq: input] end
