use buffered = "buffered"
use m = "msgpack"

type _PlainJob is (_Job | _MergeJob)

primitive _FrameEnd
primitive _FrameClosed
primitive _FrameProgress
primitive _BothBound
primitive _Joining
primitive _Hello
primitive _Ready
primitive _Started
primitive _Busy
primitive _Credit
primitive _End
primitive _Drained
primitive _Confirm
primitive _Mismatch
primitive _Data

type _Progress is ((_Busy | _Credit), U64)
type _FrameSignal is (_FrameEnd | _FrameClosed | _FrameProgress)
type _Ending is (_End | _Drained | _Confirm | _Joining | _FrameSignal)
type _Totals is (_Ending, U64, U64)
type _Control is (_Hello | _Ready | _Started | _BothBound | _Progress | _Totals)
type _Message is (_Control | _Mismatch | _Data)

primitive _Signals
  fun _description(job: _PlainJob): String =>
    match \exhaustive\ job
    | let one: _Job => one.description
    | let pair: _MergeJob => pair.description
    end

  fun encode(signal: _Control, job: _PlainJob): Array[ByteSeq] val ? =>
    let body: buffered.Writer = buffered.Writer
    match \exhaustive\ signal
    | _Hello =>
      _start(body, 3, 2)
      m.MessagePackEncoder.bin(body, _description(job))?
    | _BothBound =>
      if not _merged(job) then error end
      _start(body, 2, 10)
    | _Ready => _start(body, 2, 3)
    | _Started => _start(body, 2, 4)
    | (let pulse: (_Busy | _Credit), let sequence: U64) =>
      if sequence == 0 then error end
      _start(body, 3, if pulse is _Busy then 5 else 6 end)
      m.MessagePackEncoder.uint(body, sequence)
    | (let ending: _Ending, let last: U64, let count: U64) =>
      let kind: U64 =
        match \exhaustive\ ending
        | _End => 7
        | _Drained => 8
        | _Confirm => 9
        | _Joining =>
          if not _merged(job) then error end
          11
        | let group: _FrameSignal =>
          _check_frame(job, last, count)?
          match \exhaustive\ group
          | _FrameEnd => 12
          | _FrameClosed => 13
          | _FrameProgress => 14
          end
        end
      _start(body, 4, kind)
      m.MessagePackEncoder.uint(body, last)
      m.MessagePackEncoder.uint(body, count)
    end
    let prefix: buffered.Writer = buffered.Writer
    prefix.u32_be(body.size().u32())
    let output = prefix.done()
    output.append(body.done())
    consume output

  fun expanding(job: _PlainJob): Bool =>
    match job
    | let pair: _MergeJob => pair.left_limit > 1
    else false
    end

  fun _check_frame(job: _PlainJob, seq: U64, frame: U64) ? =>
    if (not expanding(job)) or (seq == 0) or (frame == 0) then error end

  fun _frame(input: m.ZeroCopyReader, job: _PlainJob, kind: _FrameSignal)
    : _Totals ?
  =>
    let msg = _totals(input, kind)?
    _check_frame(job, msg._2, msg._3)?
    msg

  fun _merged(job: _PlainJob): Bool =>
    match job
    | let _: _MergeJob => true
    else false
    end

  fun _start(out: buffered.Writer, size: U32, kind: U64) =>
    m.MessagePackEncoder.array(out, size)
    m.MessagePackEncoder.uint(out, _Wire.version())
    m.MessagePackEncoder.uint(out, kind)

  fun decode(
    data: _Bytes,
    job: _PlainJob,
    input: m.ZeroCopyReader = m.ZeroCopyReader)
    : _Message ?
  =>
    _clear_reader(input)
    if (data.size() == 0) or (data.size() > _Wire.limit()) then error end
    input.append(data)
    try
      let msg = _decode_body(input, job)?
      _clear_reader(input)
      msg
    else
      _clear_reader(input)
      error
    end

  fun _clear_reader(input: m.ZeroCopyReader) =>
    let rem = input.size()
    if rem > 0 then
      try input.skip(rem)? else _Unreachable() end
    end

  fun _decode_body(input: m.ZeroCopyReader, job: _PlainJob): _Message ? =>
    let size = m.MessagePackZeroCopyDecoder.array(input)?
    if m.MessagePackZeroCopyDecoder.uint(input)? != _Wire.version() then
      error
    end
    let kind = m.MessagePackZeroCopyDecoder.uint(input)?
    // The receiving driver checks the rest of a data record against
    // its own transfer count, frame number and selected edge.
    if (kind == _Wire.data()) and (size == 6) then return _Data end
    let signal: (_Control | _Mismatch) =
      match (kind, size)
      | (2, 3) =>
        let bytes = m.MessagePackZeroCopyDecoder.byte_array(input)?
        if (bytes.size() == 0) or (bytes.size() > _Limits.description()) then
          error
        end
        if String.from_array(bytes) == _description(job) then _Hello
        else _Mismatch
        end
      | (3, 2) => _Ready
      | (4, 2) => _Started
      | (5, 3) => (_Busy, _sequence(input)?)
      | (6, 3) => (_Credit, _sequence(input)?)
      | (7, 4) => _totals(input, _End)?
      | (8, 4) => _totals(input, _Drained)?
      | (9, 4) => _totals(input, _Confirm)?
      | (10, 2) if _merged(job) => _BothBound
      | (11, 4) if _merged(job) => _totals(input, _Joining)?
      | (12, 4) => _frame(input, job, _FrameEnd)?
      | (13, 4) => _frame(input, job, _FrameClosed)?
      | (14, 4) => _frame(input, job, _FrameProgress)?
      else error
      end
    if input.size() != 0 then error end
    signal

  fun _sequence(input: m.ZeroCopyReader): U64 ? =>
    let sequence = m.MessagePackZeroCopyDecoder.uint(input)?
    if sequence == 0 then error end
    sequence

  fun _totals(input: m.ZeroCopyReader, kind: _Ending)
    : _Totals ?
  =>
    let last = m.MessagePackZeroCopyDecoder.uint(input)?
    let count = m.MessagePackZeroCopyDecoder.uint(input)?
    (kind, last, count)

class val _V1LinkCodec is _LinkCodec[_Control, _Message]
  let _job: _PlainJob

  new val create(job': _PlainJob) => _job = job'

  fun limit(): USize => _Wire.limit()

  fun encode(control: _Control): Array[ByteSeq] val ? =>
    _Signals.encode(control, _job)?

  fun decode(data: _Bytes, reader: m.ZeroCopyReader): _Message ? =>
    _Signals.decode(data, _job, reader)?

  fun allow_pipelined(message: _Message): Bool =>
    match message
    | _Started => not _Signals._merged(_job)
    | (_Busy, _) | (_Joining, _, _) | (_FrameProgress, _, _) => true
    else false
    end
