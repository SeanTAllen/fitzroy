use buffered = "buffered"
use m = "msgpack"

type _ToListener is
  ( _PairProposal
  | _PairAuthorization
  | _CoordPrepare
  | _CoordCommit
  | _CoordEnd
  | _CoordConfirm
  | _CoordBusy
  | _CoordReject )

type _ToConnector is
  ( _PairSummary
  | _PairReady
  | _PairReconciled
  | _CoordCredit
  | _CoordPrepared
  | _CoordCommitted
  | _CoordDrained
  | _CoordBusy
  | _CoordReject )

type _ListenerMessage is (_ToListener | _CoordData)
type _PairControl is (_ToConnector | _ToListener)

primitive _PairConnectorCodec is _LinkCodec[_ToListener, _ToConnector]
  fun limit(): USize => _Wire.limit_v2()

  fun encode(control: _ToListener): Array[ByteSeq] val ? =>
    _PairWire.encode(control)?

  fun decode(data: _Bytes, reader: m.ZeroCopyReader): _ToConnector ? =>
    _PairWire.decode(data, reader)? as _ToConnector

  // The connector can open input once it accepts RECONCILED. After sending
  // RECONCILED the listener must wait for a request before its next BUSY.
  // The link rejects RECONCILED if even one byte follows it in the buffer.
  fun allow_pipelined(message: _ToConnector): Bool =>
    match message
    | let _: _CoordBusy => true
    else false
    end

primitive _PairListenerCodec is _LinkCodec[_ToConnector, _ListenerMessage]
  fun limit(): USize => _Wire.limit_v2()

  fun encode(control: _ToConnector): Array[ByteSeq] val ? =>
    _PairWire.encode(control)?

  fun decode(data: _Bytes, reader: m.ZeroCopyReader): _ListenerMessage ? =>
    _PairWire.decode(data, reader)? as _ListenerMessage

  fun allow_pipelined(message: _ListenerMessage): Bool =>
    match message
    | let _: _CoordBusy => true
    else false
    end

primitive _PairWire
  fun encode(signal: _PairControl): Array[ByteSeq] val ? =>
    match \exhaustive\ signal
    | let live: _CoordLive => _CoordSignals._encode_live(live)?
    | let s: _PairSummary => _summary(s)?
    | let p: _PairProposal => _proposal(17, p)?
    | let r: _PairReady => _proposal(18, r.accepted)?
    | let a: _PairAuthorization => _proposal(19, a.proposal)?
    | let done: _PairReconciled => _proposal(20, done.proposal)?
    end

  fun _check_wire(n: USize) ? =>
    if (n == 0) or (n > _Limits.description()) then error end

  fun _check_summary(s: _PairSummary) ? =>
    if not _ClusterIdBytes.valid(s.cluster) then error end
    if _RecoveryPlanner._check_listener(s.state()?) isnt None then error end

  fun _summary(s: _PairSummary): Array[ByteSeq] val ? =>
    _check_wire(s.wire.size())?
    _check_summary(s)?
    let body: buffered.Writer = buffered.Writer
    _CoordSignals._start(body, 8, 16)
    m.MessagePackEncoder.bin(body, s.wire)?
    m.MessagePackEncoder.bin(body, s.cluster)?
    m.MessagePackEncoder.uint(body, s.epoch)
    m.MessagePackEncoder.bool(body, s.pending)
    _claim(body, s.current)?
    _claim(body, s.prepared)?
    _CoordSignals._frame(body)?

  fun _claim(body: buffered.Writer, claim: (_PairClaim | None)) ? =>
    match \exhaustive\ claim
    | None => m.MessagePackEncoder.nil(body)
    | let c: _PairClaim =>
      m.MessagePackEncoder.array(body, 4)
      m.MessagePackEncoder.uint(body, c.meta.cp_id)
      m.MessagePackEncoder.uint(body, c.meta.position)
      m.MessagePackEncoder.uint(body, c.meta.commit_epoch)
      m.MessagePackEncoder.bin(body, c.digest)?
    end

  fun _check_target(msg: _RecoverMsg) ? =>
    (let cp, let position) = msg.target()
    if position < cp then error end

  fun _proposal(kind: U64, p: _PairProposal): Array[ByteSeq] val ? =>
    _check_wire(p.wire.size())?
    _check_target(p.recover_msg)?
    let body: buffered.Writer = buffered.Writer
    _CoordSignals._start(body, 4, kind)
    m.MessagePackEncoder.bin(body, p.wire)?
    _CoordSignals._encode_recover(body, p.recover_msg)?
    _CoordSignals._frame(body)?

  fun decode(data: _Bytes, input: m.ZeroCopyReader)
    : (_PairControl | _CoordData) ?
  =>
    _CoordSignals._load(data, input)?
    try
      (let kind, let size) = _CoordSignals._header(input)?
      let signal =
        match (kind, size)
        | (16, 8) => _read_summary(input)?
        | (17, 4) => _read_proposal(input)?
        | (18, 4) => _PairReady(_read_proposal(input)?)
        | (19, 4) => _PairAuthorization(_read_proposal(input)?)
        | (20, 4) => _PairReconciled(_read_proposal(input)?)
        else return _CoordSignals._decode_live(input, kind, size)?
        end
      if input.size() != 0 then error end
      signal
    else
      error
    then
      _CoordSignals._clear_reader(input)
    end

  fun _read_wire(input: m.ZeroCopyReader): String ? =>
    let wire = m.MessagePackZeroCopyDecoder.byte_array(input)?
    _check_wire(wire.size())?
    String.from_array(_CoordSignals._clone_bytes(wire))

  fun _read_summary(input: m.ZeroCopyReader): _PairSummary ? =>
    let wire = _read_wire(input)?
    let cid = m.MessagePackZeroCopyDecoder.byte_array(input)?
    if not _ClusterIdBytes.valid(cid) then error end
    let epoch = m.MessagePackZeroCopyDecoder.uint(input)?
    let pending = m.MessagePackZeroCopyDecoder.bool(input)?
    let current = _read_claim(input)?
    let prepared = _read_claim(input)?
    let s =
      _PairSummary(
        wire,
        _CoordSignals._clone_bytes(cid),
        epoch,
        pending,
        current,
        prepared)
    _check_summary(s)?
    s

  fun _read_claim(input: m.ZeroCopyReader): (_PairClaim | None) ? =>
    if input.peek_u8()? == 0xc0 then
      m.MessagePackZeroCopyDecoder.nil(input)?
      return None
    end
    if m.MessagePackZeroCopyDecoder.array(input)? != 4 then error end
    let cp = _CoordSignals._positive(input)?
    let pos = _CoordSignals._positive(input)?
    let ep = _CoordSignals._positive(input)?
    let dig = m.MessagePackZeroCopyDecoder.byte_array(input)?
    if dig.size() != 32 then error end
    _PairClaim(
      _ImageMeta(cp, pos, ep, _DigestBytes.zero()),
      _CoordSignals._clone_bytes(dig))

  fun _read_proposal(input: m.ZeroCopyReader): _PairProposal ? =>
    let wire = _read_wire(input)?
    (let kind, let size) = _CoordSignals._header(input)?
    if kind != 10 then error end
    let msg = _CoordSignals._decode_recover(input, size)?.msg
    _check_target(msg)?
    _PairProposal(wire, msg)
