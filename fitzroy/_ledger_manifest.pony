use buffered = "buffered"
use crypto = "crypto"

// Only explicit initialization can create an unbound ledger.
// Loading requires an existing manifest.
class val _UnboundLedger
  let receiver: _Bytes

  new val create(receiver': _Bytes) ? =>
    if not _ClusterIdBytes.valid(receiver') then error end
    receiver = receiver'

type _LedgerManifest is (_UnboundLedger | _LedgerState)

primitive _ManifestInvalid
primitive _ManifestVersion
primitive _ManifestDigestError

type _ManifestError is
  (_ManifestInvalid | _ManifestVersion | _ManifestDigestError)

// A bound manifest records the receiver ID, fence and any receipts.
// The trailing SHA-256 detects corruption. It cannot authenticate the file.
primitive _LedgerManifestFile
  fun unbound_size(): USize => 54

  // A bound manifest has 88 fixed bytes. Each receipt adds 104 bytes.
  fun max_size(): USize =>
    88 + (2 * _ReceiptBytes.size()) + (2 * _Limits.bytes())

  fun encode(manifest: _LedgerManifest): (_Bytes | _ManifestError) =>
    let w: buffered.Writer = buffered.Writer
    w.write("FZLM\x01")
    match \exhaustive\ manifest
    | let fresh: _UnboundLedger =>
      w.write(fresh.receiver)
      w.u8(0)
    | let s: _LedgerState =>
      // Receipts omit the binding on disk. Check ownership before dropping it.
      let b = s.binding
      match _RestoreLedger(b, s.fence, s.head, s.next)
      | let _: _LedgerError => return _ManifestInvalid
      end
      w.write(b.receiver)
      w.u8(1)
      w.write(b.lineage)
      w.u32_be(b.stream.size().u32())
      w.write(b.stream)
      w.u32_be(b.schema.size().u32())
      w.write(b.schema)
      w.u64_be(s.fence)
      match \exhaustive\ s.head
      | None => w.u8(0)
      | let h: _LedgerReceipt =>
        w.u8(1)
        _ReceiptBytes.write(w, h)
      end
      match \exhaustive\ s.next
      | None => w.u8(0)
      | let p: _LedgerPrepared =>
        w.u8(1)
        _ReceiptBytes.write(w, p.receipt)
      | let a: _LedgerAborted =>
        w.u8(2)
        _ReceiptBytes.write(w, a.receipt)
      end
    end
    try
      let digest = crypto.Digest.sha256()?
      let bytes = recover trn String(w.size() + 32) end
      for chunk in w.done().values() do
        digest.append(chunk)?
        bytes.append(chunk)
      end
      bytes.append(digest.final()?)
      let result: String val = consume bytes
      result.array()
    else _ManifestDigestError
    end

  fun decode(bytes: _Bytes): (_LedgerManifest | _ManifestError) =>
    if (bytes.size() < unbound_size()) or (bytes.size() > max_size()) then
      return _ManifestInvalid
    end
    if String.from_array(bytes.trim(0, 4)) != "FZLM" then
      return _ManifestInvalid
    end
    try
      if bytes(4)? != 1 then return _ManifestVersion end
    else
      _Unreachable()
      return _ManifestInvalid
    end
    let end' = bytes.size() - 32
    let sum =
      try
        crypto.Digest.sha256()? .> append(bytes.trim(0, end'))?.final()?
      else return _ManifestDigestError
      end
    if not _DigestBytes.equal(sum, bytes.trim(end')) then
      return _ManifestInvalid
    end
    let r: buffered.Reader = buffered.Reader
    r.append(bytes.trim(5, end'))
    try
      let receiver: _Bytes = r.block(16)?
      let manifest: _LedgerManifest =
        match r.u8()?
        | 0 => _UnboundLedger(receiver)?
        | 1 => _bound(r, receiver)?
        else error
        end
      if r.size() != 0 then return _ManifestInvalid end
      manifest
    else _ManifestInvalid
    end

  fun _bound(r: buffered.Reader, receiver: _Bytes): _LedgerState ? =>
    let lineage: _Bytes = r.block(16)?
    let b = _LedgerBinding(receiver, lineage, _name(r)?, _name(r)?)?
    let fence = r.u64_be()?
    let head =
      match r.u8()?
      | 0 => None
      | 1 => _ReceiptBytes.read(r, b)?
      else error
      end
    let next =
      match r.u8()?
      | 0 => None
      | 1 => _LedgerPrepared(_ReceiptBytes.read(r, b)?)
      | 2 => _LedgerAborted(_ReceiptBytes.read(r, b)?)
      else error
      end
    _RestoreLedger(b, fence, head, next) as _LedgerState

  fun _name(r: buffered.Reader): String ? =>
    let size = r.u32_be()?.usize()
    if (size == 0) or (size > _Limits.bytes()) then error end
    String.from_array(r.block(size)?)

// Callers supply the binding and validate the decoded receipt in context.
primitive _ReceiptBytes
  fun size(): USize => 104

  fun write(w: buffered.Writer, r: _LedgerReceipt) =>
    w.u64_be(r.epoch)
    w.u64_be(r.cp_id)
    w.u64_be(r.base)
    w.write(r.previous)
    w.u64_be(r.position)
    w.u64_be(r.count)
    w.write(r.digest)

  fun read(r: buffered.Reader, b: _LedgerBinding): _LedgerReceipt ? =>
    _LedgerReceipt(
      b,
      r.u64_be()?,
      r.u64_be()?,
      r.u64_be()?,
      r.block(32)?,
      r.u64_be()?,
      r.u64_be()?,
      r.block(32)?)
