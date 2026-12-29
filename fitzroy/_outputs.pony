use buffered = "buffered"

type _ExtraSinks is Array[(String, U16)] val

primitive _Outputs
  fun validate[A: Any val](
    first: TCPSinkConfig[A],
    rest: Array[TCPSinkConfig[A]] val)
    : (_ExtraSinks | String)
  =>
    match _issue(first._address(), first._service())
    | let reason: String =>
      if rest.size() == 0 then return reason end
      return _label(1, reason)
    end
    let extra = recover trn Array[(String, U16)](rest.size()) end
    for (index, sink) in rest.pairs() do
      match _issue(sink._address(), sink._service())
      | let reason: String => return _label(index + 2, reason)
      end
      extra.push((sink._address(), sink._service()))
    end
    consume extra

  fun _issue(host: String, port: U16): (String | None) =>
    if not _Address(host) then "expected numeric sink IP address"
    elseif port == 0 then "sink port must be nonzero"
    end

  fun _label(index: USize, reason: String): String =>
    "sink " + index.string() + " / " + reason

  fun bind[A: Any val](
    first: TCPSinkConfig[A],
    rest: Array[TCPSinkConfig[A]] val)
    : _Step[A]
  =>
    if rest.size() == 0 then _Write[A](first._encode_with())
    else _WriteAll[A](first, rest)
    end

type _SinkBuffers is Array[ByteSeq] val

class val _Batch
  let slots: Array[_SinkBuffers] val
  let writes: USize

  new val create(slots': Array[_SinkBuffers] val, writes': USize) =>
    slots = slots'
    writes = writes'

class _WriteAll[A: Any val] is _Step[A]
  let _empty: _SinkBuffers = []
  embed _encoders: Array[TCPSinkEncoder[A]]

  new create(first: TCPSinkConfig[A], rest: Array[TCPSinkConfig[A]] val) =>
    _encoders = Array[TCPSinkEncoder[A]](rest.size() + 1)
    _encoders.push(first._encode_with())
    for sink in rest.values() do _encoders.push(sink._encode_with()) end

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(value: A, frame: U64): (_Batch | _SinkBuffers | String) =>
    let count = _encoders.size()
    let slots = recover trn Array[_SinkBuffers](count) end
    var writes: USize = 0
    for (index, encoder) in _encoders.pairs() do
      match \exhaustive\ _OutputBuffers(encoder(value, buffered.Writer))
      | let reason: String => return _Outputs._label(index + 1, reason)
      | let chunks: _SinkBuffers =>
        if chunks.size() > 0 then writes = writes + 1 end
        slots.push(chunks)
      end
    end
    if writes == 0 then _empty
    else _Batch(consume slots, writes)
    end
