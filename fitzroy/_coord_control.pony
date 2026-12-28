use buffered = "buffered"
use m = "msgpack"

primitive _CoordData
primitive _CoordMismatch

class val _CoordHello
  let state: _ListenerDiskState

  new val create(state': _ListenerDiskState) => state = state'

class val _CoordReady
  let epoch: U64

  new val create(epoch': U64) => epoch = epoch'

class val _CoordStarted
  let epoch: U64

  new val create(epoch': U64) => epoch = epoch'

class val _CoordBusy
  let epoch: U64
  let sequence: U64

  new val create(epoch': U64, sequence': U64) =>
    epoch = epoch'
    sequence = sequence'

class val _CoordCredit
  let epoch: U64
  let sequence: U64

  new val create(epoch': U64, sequence': U64) =>
    epoch = epoch'
    sequence = sequence'

class val _CoordEnd
  let epoch: U64
  let sequence: U64
  let count: U64

  new val create(epoch': U64, sequence': U64, count': U64) =>
    epoch = epoch'
    sequence = sequence'
    count = count'

class val _CoordDrained
  let epoch: U64
  let sequence: U64
  let count: U64

  new val create(epoch': U64, sequence': U64, count': U64) =>
    epoch = epoch'
    sequence = sequence'
    count = count'

class val _CoordConfirm
  let epoch: U64
  let sequence: U64
  let count: U64

  new val create(epoch': U64, sequence': U64, count': U64) =>
    epoch = epoch'
    sequence = sequence'
    count = count'

class val _CoordRecover
  let msg: _RecoverMsg

  new val create(msg': _RecoverMsg) => msg = msg'

class val _CoordReject
  let reason: String

  new val create(reason': String) => reason = reason'

class val _CoordPrepare
  let epoch: U64
  let cp_id: U64
  let position: U64

  new val create(epoch': U64, cp_id': U64, position': U64) =>
    epoch = epoch'
    cp_id = cp_id'
    position = position'

class val _CoordPrepared
  let epoch: U64
  let cp_id: U64
  let digest: _Bytes

  new val create(epoch': U64, cp_id': U64, digest': _Bytes) =>
    epoch = epoch'
    cp_id = cp_id'
    digest = digest'

class val _CoordCommit
  let epoch: U64
  let cp_id: U64

  new val create(epoch': U64, cp_id': U64) =>
    epoch = epoch'
    cp_id = cp_id'

class val _CoordCommitted
  let epoch: U64
  let cp_id: U64

  new val create(epoch': U64, cp_id': U64) =>
    epoch = epoch'
    cp_id = cp_id'

type _CoordStartup is
  (_CoordHello | _CoordReady | _CoordStarted | _CoordRecover)

type _CoordBufferedLive is
  ( _CoordEnd
  | _CoordDrained
  | _CoordConfirm
  | _CoordReject
  | _CoordPrepare
  | _CoordPrepared
  | _CoordCommit
  | _CoordCommitted )

type _CoordLive is (_CoordCredit | _CoordBusy | _CoordBufferedLive)
type _CoordControl is (_CoordStartup | _CoordLive)

type _CoordMessage is (_CoordControl | _CoordMismatch | _CoordData)

type _CoordPeerJob is (_CoordinatedJob | _CommittedCoordSpec)

primitive _CoordSignals
  fun max_reject_bytes(): USize => 4096

  fun _is_disallowed_cp(cp: U32): Bool =>
    (cp < 0x20) or ((cp >= 0x7f) and (cp <= 0x9f)) or (cp == 0x061c) or
      ((cp >= 0x200e) and (cp <= 0x200f)) or
      ((cp >= 0x2028) and (cp <= 0x202e)) or
      ((cp >= 0x2066) and (cp <= 0x2069))

  fun valid_reject_reason(reason: String): Bool =>
    if (reason.size() == 0) or (reason.size() > max_reject_bytes()) then
      return false
    end
    if not m.MessagePackValidateUTF8(reason) then return false end
    for cp in reason.runes() do
      if _is_disallowed_cp(cp) then return false end
    end
    true

  fun wire_reject_reason(reason: String): String ? =>
    if reason.size() == 0 then error end
    if valid_reject_reason(reason) then return reason end
    let cap = max_reject_bytes()
    let out = recover iso String(cap.min(reason.size())) end
    if m.MessagePackValidateUTF8(reason) then
      var i: ISize = 0
      let len = reason.size().isize()
      while i < len do
        (let cp, let n) = reason.utf32(i)?
        if n == 0 then break end
        if _is_disallowed_cp(cp) then
          if (out.size() + 1) > cap then break end
          out.push(' ')
        else
          let step = n.usize()
          if (out.size() + step) > cap then break end
          var j: USize = 0
          while j < step do
            out.push(reason(i.usize() + j)?)
            j = j + 1
          end
        end
        i = i + n.isize()
      end
    else
      for b in reason.values() do
        if out.size() >= cap then break end
        if (b >= 0x20) and (b <= 0x7e) then
          out.push(b)
        elseif (b < 0x20) or (b == 0x7f) then
          out.push(' ')
        else
          out.push('?')
        end
      end
    end
    let result: String = consume out
    if not valid_reject_reason(result) then error end
    result

  fun _description(job: _CoordPeerJob): String =>
    match \exhaustive\ job
    | let raw: _CoordinatedJob => raw.wire_description
    | let committed: _CommittedCoordSpec => committed.wire_description
    end

  fun encode(signal: _CoordControl, job: _CoordPeerJob)
    : Array[ByteSeq] val ?
  =>
    match \exhaustive\ signal
    | let live: _CoordLive => _encode_live(live)?
    | let startup: _CoordStartup => _encode_startup(startup, job)?
    end

  fun _encode_live(signal: _CoordLive): Array[ByteSeq] val ? =>
    match \exhaustive\ signal
    | let c: _CoordCredit =>
      if (c.epoch == 0) or (c.sequence == 0) then error end
      _encode_two_u64(6, c.epoch, c.sequence)
    | let b: _CoordBusy =>
      if (b.epoch == 0) and (b.sequence != 0) then error end
      _encode_two_u64(5, b.epoch, b.sequence)
    | let ctrl: _CoordBufferedLive => _encode_buffered(ctrl)?
    end

  fun _encode_startup(signal: _CoordStartup, job: _CoordPeerJob)
    : Array[ByteSeq] val ?
  =>
    let body: buffered.Writer = buffered.Writer
    match \exhaustive\ signal
    | let h: _CoordHello =>
      let desc = _description(job)
      if (desc.size() == 0) or (desc.size() > _Limits.description()) then
        error
      end
      _start(body, 6, 2)
      m.MessagePackEncoder.bin(body, desc)?
      _encode_epoch_opt(body, h.state.epoch)?
      _encode_meta_opt(body, h.state.current)?
      _encode_meta_opt(body, h.state.prepared)?
    | let r: _CoordReady =>
      if r.epoch == 0 then error end
      _start(body, 3, 3)
      m.MessagePackEncoder.uint(body, r.epoch)
    | let s: _CoordStarted =>
      if s.epoch == 0 then error end
      _start(body, 3, 4)
      m.MessagePackEncoder.uint(body, s.epoch)
    | let rv: _CoordRecover =>
      _encode_recover(body, rv.msg)?
    end
    _frame(body)?

  fun _encode_buffered(signal: _CoordBufferedLive): Array[ByteSeq] val ? =>
    let body: buffered.Writer = buffered.Writer
    match \exhaustive\ signal
    | let e: _CoordEnd =>
      if e.epoch == 0 then error end
      _encode_totals(body, 7, e.epoch, e.sequence, e.count)
    | let d: _CoordDrained =>
      if d.epoch == 0 then error end
      _encode_totals(body, 8, d.epoch, d.sequence, d.count)
    | let cf: _CoordConfirm =>
      if cf.epoch == 0 then error end
      _encode_totals(body, 9, cf.epoch, cf.sequence, cf.count)
    | let rj: _CoordReject =>
      if not valid_reject_reason(rj.reason) then error end
      _start(body, 3, 11)
      m.MessagePackEncoder.bin(body, rj.reason)?
    | let pr: _CoordPrepare =>
      if (pr.epoch == 0) or (pr.cp_id == 0) or (pr.position == 0) then
        error
      end
      _start(body, 5, 12)
      m.MessagePackEncoder.uint(body, pr.epoch)
      m.MessagePackEncoder.uint(body, pr.cp_id)
      m.MessagePackEncoder.uint(body, pr.position)
    | let pd: _CoordPrepared =>
      if (pd.epoch == 0) or (pd.cp_id == 0) or (pd.digest.size() != 32) then
        error
      end
      _start(body, 5, 13)
      m.MessagePackEncoder.uint(body, pd.epoch)
      m.MessagePackEncoder.uint(body, pd.cp_id)
      m.MessagePackEncoder.bin(body, pd.digest)?
    | let cm: _CoordCommit =>
      if (cm.epoch == 0) or (cm.cp_id == 0) then error end
      _start(body, 4, 14)
      m.MessagePackEncoder.uint(body, cm.epoch)
      m.MessagePackEncoder.uint(body, cm.cp_id)
    | let cd: _CoordCommitted =>
      if (cd.epoch == 0) or (cd.cp_id == 0) then error end
      _start(body, 4, 15)
      m.MessagePackEncoder.uint(body, cd.epoch)
      m.MessagePackEncoder.uint(body, cd.cp_id)
    end
    _frame(body)?

  fun _frame(body: buffered.Writer): Array[ByteSeq] val ? =>
    let size = body.size()
    if size > _Wire.limit_v2() then error end
    let len = size.u32()
    let hdr =
      recover val
        [ as U8:
          (len >> 24).u8()
          (len >> 16).u8()
          (len >> 8).u8()
          len.u8() ]
      end
    let chunks = body.done()
    let out = recover iso Array[ByteSeq](chunks.size() + 1) end
    out.push(hdr)
    for chunk in (consume chunks).values() do out.push(chunk) end
    consume out

  // Per-frame credit and heartbeat control frames bypass buffered.Writer to
  // pack header and payload into one contiguous buffer.
  fun _encode_two_u64(kind: U8, a: U64, b: U64): Array[ByteSeq] val =>
    let frame: Array[U8] val =
      recover val
        let buf = Array[U8](25)
        buf.push(0)
        buf.push(0)
        buf.push(0)
        buf.push(0)
        buf.push(0x94)
        buf.push(_Wire.version_v2().u8())
        buf.push(kind)
        _push_uint(buf, a)
        _push_uint(buf, b)
        let len = (buf.size() - 4).u32()
        try
          buf(0)? = (len >> 24).u8()
          buf(1)? = (len >> 16).u8()
          buf(2)? = (len >> 8).u8()
          buf(3)? = len.u8()
        else
          _Unreachable()
        end
        buf
      end
    recover val [as ByteSeq: frame] end

  fun _push_uint(buf: Array[U8], v: U64) =>
    if v <= 0x7f then
      buf.push(v.u8())
    elseif v <= 0xff then
      buf.push(0xcc)
      buf.push(v.u8())
    elseif v <= 0xffff then
      buf.push(0xcd)
      buf.push((v >> 8).u8())
      buf.push(v.u8())
    elseif v <= 0xffff_ffff then
      buf.push(0xce)
      buf.push((v >> 24).u8())
      buf.push((v >> 16).u8())
      buf.push((v >> 8).u8())
      buf.push(v.u8())
    else
      buf.push(0xcf)
      buf.push((v >> 56).u8())
      buf.push((v >> 48).u8())
      buf.push((v >> 40).u8())
      buf.push((v >> 32).u8())
      buf.push((v >> 24).u8())
      buf.push((v >> 16).u8())
      buf.push((v >> 8).u8())
      buf.push(v.u8())
    end

  fun _start(out: buffered.Writer, size: U32, kind: U64) =>
    m.MessagePackEncoder.array(out, size)
    m.MessagePackEncoder.uint(out, _Wire.version_v2())
    m.MessagePackEncoder.uint(out, kind)

  fun _encode_totals(
    out: buffered.Writer,
    kind: U64,
    epoch: U64,
    sequence: U64,
    count: U64)
  =>
    _start(out, 5, kind)
    m.MessagePackEncoder.uint(out, epoch)
    m.MessagePackEncoder.uint(out, sequence)
    m.MessagePackEncoder.uint(out, count)

  fun _encode_epoch_opt(out: buffered.Writer, ep: (_EpochRecord | None)) ? =>
    match \exhaustive\ ep
    | None => m.MessagePackEncoder.nil(out)
    | let rec: _EpochRecord =>
      if not rec.valid_self(_CoordListenerRole) then error end
      m.MessagePackEncoder.array(out, 2)
      m.MessagePackEncoder.bin(out, rec.cluster_id)?
      m.MessagePackEncoder.uint(out, rec.epoch)
    end

  fun _encode_meta_opt(out: buffered.Writer, meta: (_ImageMeta | None)) ? =>
    match \exhaustive\ meta
    | None => m.MessagePackEncoder.nil(out)
    | let m': _ImageMeta =>
      if not m'.valid_for(_CoordListenerRole) then error end
      m.MessagePackEncoder.array(out, 3)
      m.MessagePackEncoder.uint(out, m'.cp_id)
      m.MessagePackEncoder.uint(out, m'.position)
      m.MessagePackEncoder.uint(out, m'.commit_epoch)
    end

  fun _encode_recover(out: buffered.Writer, msg: _RecoverMsg) ? =>
    if not msg.valid() then error end
    match \exhaustive\ msg.action
    | _ActionFresh =>
      _start(out, 5, 10)
      m.MessagePackEncoder.bin(out, msg.cluster_id)?
      m.MessagePackEncoder.uint(out, msg.active_epoch)
      m.MessagePackEncoder.uint(out, 1)
    | _ActionDiscardPreparedAndFresh =>
      _start(out, 5, 10)
      m.MessagePackEncoder.bin(out, msg.cluster_id)?
      m.MessagePackEncoder.uint(out, msg.active_epoch)
      m.MessagePackEncoder.uint(out, 2)
    | let a: _ActionRestoreCurrent =>
      _encode_recover_target(
        out,
        msg.cluster_id,
        msg.active_epoch,
        3,
        a.cp_id,
        a.position,
        a.commit_epoch,
        a.expected_listener_digest)?
    | let a: _ActionDiscardPreparedAndRestoreCurrent =>
      _encode_recover_target(
        out,
        msg.cluster_id,
        msg.active_epoch,
        4,
        a.cp_id,
        a.position,
        a.commit_epoch,
        a.expected_listener_digest)?
    | let a: _ActionRollForwardPrepared =>
      _encode_recover_target(
        out,
        msg.cluster_id,
        msg.active_epoch,
        5,
        a.cp_id,
        a.position,
        a.commit_epoch,
        a.expected_listener_digest)?
    end

  fun _encode_recover_target(
    out: buffered.Writer,
    cluster_id: _Bytes,
    active_epoch: U64,
    tag': U64,
    cp_id: U64,
    position: U64,
    commit_epoch: U64,
    digest: _Bytes)
    ?
  =>
    _start(out, 9, 10)
    m.MessagePackEncoder.bin(out, cluster_id)?
    m.MessagePackEncoder.uint(out, active_epoch)
    m.MessagePackEncoder.uint(out, tag')
    m.MessagePackEncoder.uint(out, cp_id)
    m.MessagePackEncoder.uint(out, position)
    m.MessagePackEncoder.uint(out, commit_epoch)
    m.MessagePackEncoder.bin(out, digest)?

  fun decode(
    data: _Bytes,
    job: _CoordPeerJob,
    input: m.ZeroCopyReader = m.ZeroCopyReader)
    : _CoordMessage ?
  =>
    _load(data, input)?
    try
      _decode_body(input, job)?
    else
      error
    then
      _clear_reader(input)
    end

  fun _load(data: _Bytes, input: m.ZeroCopyReader) ? =>
    _clear_reader(input)
    if (data.size() == 0) or (data.size() > _Wire.limit_v2()) then error end
    input.append(data)

  fun _clear_reader(input: m.ZeroCopyReader) =>
    let rem = input.size()
    if rem > 0 then
      try input.skip(rem)? else _Unreachable() end
    end

  fun _clone_bytes(b: _Bytes): _Bytes => recover val b.clone() end

  fun _decode_body(input: m.ZeroCopyReader, job: _CoordPeerJob)
    : _CoordMessage ?
  =>
    (let kind, let size) = _header(input)?
    let signal =
      match (kind, size)
      | (2, 6) => _decode_hello(input, job)?
      | (3, 3) => _CoordReady(_positive(input)?)
      | (4, 3) => _CoordStarted(_positive(input)?)
      | (10, _) => _decode_recover(input, size)?
      else return _decode_live(input, kind, size)?
      end
    if input.size() != 0 then error end
    signal

  fun _header(input: m.ZeroCopyReader): (U64, U32) ? =>
    let size = m.MessagePackZeroCopyDecoder.array(input)?
    if m.MessagePackZeroCopyDecoder.uint(input)? != _Wire.version_v2() then
      error
    end
    let kind = m.MessagePackZeroCopyDecoder.uint(input)?
    (kind, size)

  fun _decode_recover(input: m.ZeroCopyReader, size: U32): _CoordRecover ? =>
    match size
    | 5 => _decode_recover_fresh(input)?
    | 9 => _decode_recover_restore(input)?
    else error
    end

  fun _decode_live(input: m.ZeroCopyReader, kind: U64, size: U32)
    : (_CoordLive | _CoordData) ?
  =>
    // The receiving driver validates the rest of a data record against its
    // active epoch, transfer count, frame bounds, and selected edge.
    if (kind == _Wire.data()) and (size == 7) then return _CoordData end
    let signal: _CoordLive =
      match (kind, size)
      | (5, 4) =>
        let ep = m.MessagePackZeroCopyDecoder.uint(input)?
        let seq = m.MessagePackZeroCopyDecoder.uint(input)?
        if (ep == 0) and (seq != 0) then error end
        _CoordBusy(ep, seq)
      | (6, 4) => _CoordCredit(_positive(input)?, _positive(input)?)
      | (7, 5) =>
        let ep = _positive(input)?
        let seq = m.MessagePackZeroCopyDecoder.uint(input)?
        let cnt = m.MessagePackZeroCopyDecoder.uint(input)?
        _CoordEnd(ep, seq, cnt)
      | (8, 5) =>
        let ep = _positive(input)?
        let seq = m.MessagePackZeroCopyDecoder.uint(input)?
        let cnt = m.MessagePackZeroCopyDecoder.uint(input)?
        _CoordDrained(ep, seq, cnt)
      | (9, 5) =>
        let ep = _positive(input)?
        let seq = m.MessagePackZeroCopyDecoder.uint(input)?
        let cnt = m.MessagePackZeroCopyDecoder.uint(input)?
        _CoordConfirm(ep, seq, cnt)
      | (11, 3) =>
        let bytes = m.MessagePackZeroCopyDecoder.byte_array(input)?
        let reason = String.from_array(bytes)
        if not valid_reject_reason(reason) then error end
        _CoordReject(reason)
      | (12, 5) =>
        _CoordPrepare(_positive(input)?, _positive(input)?, _positive(input)?)
      | (13, 5) =>
        let ep = _positive(input)?
        let cp_id = _positive(input)?
        let dig = m.MessagePackZeroCopyDecoder.byte_array(input)?
        if dig.size() != 32 then error end
        _CoordPrepared(ep, cp_id, _clone_bytes(dig))
      | (14, 4) => _CoordCommit(_positive(input)?, _positive(input)?)
      | (15, 4) => _CoordCommitted(_positive(input)?, _positive(input)?)
      else error
      end
    if input.size() != 0 then error end
    signal

  fun _positive(input: m.ZeroCopyReader): U64 ? =>
    let v = m.MessagePackZeroCopyDecoder.uint(input)?
    if v == 0 then error end
    v

  fun _decode_hello(
    input: m.ZeroCopyReader,
    job: _CoordPeerJob)
    : (_CoordHello | _CoordMismatch) ?
  =>
    let desc_bytes = m.MessagePackZeroCopyDecoder.byte_array(input)?
    if (desc_bytes.size() == 0) or (desc_bytes.size() > _Limits.description())
    then
      error
    end
    let ep = _decode_epoch_opt(input)?
    let cur = _decode_meta_opt(input)?
    let prep = _decode_meta_opt(input)?
    if String.from_array(desc_bytes) == _description(job) then
      _CoordHello(_ListenerDiskState(ep, cur, prep))
    else
      _CoordMismatch
    end

  fun _decode_epoch_opt(input: m.ZeroCopyReader): (_EpochRecord | None) ? =>
    if input.peek_u8()? == 0xc0 then
      m.MessagePackZeroCopyDecoder.nil(input)?
      return None
    end
    if m.MessagePackZeroCopyDecoder.array(input)? != 2 then error end
    let cid = m.MessagePackZeroCopyDecoder.byte_array(input)?
    let ep = _positive(input)?
    if not _ClusterIdBytes.valid(cid) then error end
    _EpochRecord(
      _CoordListenerRole, _clone_bytes(cid), ep, 0, _DigestBytes.zero())

  fun _decode_meta_opt(input: m.ZeroCopyReader): (_ImageMeta | None) ? =>
    if input.peek_u8()? == 0xc0 then
      m.MessagePackZeroCopyDecoder.nil(input)?
      return None
    end
    if m.MessagePackZeroCopyDecoder.array(input)? != 3 then error end
    let cp_id = _positive(input)?
    let pos = _positive(input)?
    let commit_ep = _positive(input)?
    _ImageMeta(cp_id, pos, commit_ep, _DigestBytes.zero())

  fun _decode_recover_fresh(input: m.ZeroCopyReader): _CoordRecover ? =>
    let cid = m.MessagePackZeroCopyDecoder.byte_array(input)?
    let ep = _positive(input)?
    if not _ClusterIdBytes.valid(cid) then error end
    let tag' = m.MessagePackZeroCopyDecoder.uint(input)?
    let action: _RecoveryAction =
      match tag'
      | 1 => _ActionFresh
      | 2 => _ActionDiscardPreparedAndFresh
      else error
      end
    let msg = _RecoverMsg(_clone_bytes(cid), ep, action)
    if not msg.valid() then error end
    _CoordRecover(msg)

  fun _decode_recover_restore(input: m.ZeroCopyReader): _CoordRecover ? =>
    let cid = m.MessagePackZeroCopyDecoder.byte_array(input)?
    let ep = _positive(input)?
    if not _ClusterIdBytes.valid(cid) then error end
    let tag' = m.MessagePackZeroCopyDecoder.uint(input)?
    let cp_id = _positive(input)?
    let pos = _positive(input)?
    let commit_ep = _positive(input)?
    let dig = m.MessagePackZeroCopyDecoder.byte_array(input)?
    if dig.size() != 32 then error end
    let owned_dig = _clone_bytes(dig)
    let action: _RecoveryAction =
      match tag'
      | 3 => _ActionRestoreCurrent(cp_id, pos, commit_ep, owned_dig)
      | 4 =>
        _ActionDiscardPreparedAndRestoreCurrent(
          cp_id, pos, commit_ep, owned_dig)
      | 5 => _ActionRollForwardPrepared(cp_id, pos, commit_ep, owned_dig)
      else error
      end
    let msg = _RecoverMsg(_clone_bytes(cid), ep, action)
    if not msg.valid() then error end
    _CoordRecover(msg)

class val _CoordLinkCodec is _LinkCodec[_CoordControl, _CoordMessage]
  let _job: _CoordPeerJob

  new val create(job': _CoordPeerJob) => _job = job'

  fun limit(): USize => _Wire.limit_v2()

  fun encode(control: _CoordControl): Array[ByteSeq] val ? =>
    _CoordSignals.encode(control, _job)?

  fun decode(data: _Bytes, reader: m.ZeroCopyReader): _CoordMessage ? =>
    _CoordSignals.decode(data, _job, reader)?

  fun allow_pipelined(message: _CoordMessage): Bool =>
    match message
    | let _: _CoordStarted | let _: _CoordBusy => true
    else false
    end
