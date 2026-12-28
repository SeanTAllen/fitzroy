use buffered = "buffered"
use crypto = "crypto"

// Epoch zero is the durable result of initialization. Only a later
// reservation can authorize contact with the receiver.
class val _WorkerEpoch
  let lineage: _Bytes
  let epoch: U64

  new val create(lineage': _Bytes, epoch': U64) ? =>
    if not _ClusterIdBytes.valid(lineage') then error end
    lineage = lineage'
    epoch = epoch'

primitive _WorkerEpochFile
  fun size(): USize => 93

  fun encode(spec: _CommittedSpec, record: _WorkerEpoch): (_Bytes | String) =>
    let w: buffered.Writer = buffered.Writer
    w.write("FZWE\x01")
    w.write(record.lineage)
    w.u64_be(record.epoch)
    w.write(spec.spec_digest)
    try
      let digest = crypto.Digest.sha256()?
      let data = recover trn String(size()) end
      for chunk in w.done().values() do
        digest.append(chunk)?
        data.append(chunk)
      end
      data.append(digest.final()?)
      let bytes: String val = consume data
      bytes.array()
    else _digest_error()
    end

  fun decode(spec: _CommittedSpec, bytes: _Bytes): (_WorkerEpoch | String) =>
    if (bytes.size() != size()) or
      (String.from_array(bytes.trim(0, 5)) != "FZWE\x01")
    then
      return invalid()
    end
    let data = bytes.trim(0, size() - 32)
    let sum =
      try crypto.Digest.sha256()? .> append(data)?.final()?
      else return _digest_error()
      end
    if not _DigestBytes.equal(sum, bytes.trim(data.size())) then
      return invalid()
    end
    let r: buffered.Reader = buffered.Reader
    r.append(data.trim(5))
    try
      let id: _Bytes = r.block(16)?
      let epoch = r.u64_be()?
      let digest: _Bytes = r.block(32)?
      if not _DigestBytes.equal(digest, spec.spec_digest) then
        return "checkpoint / storage / incompatible output description"
      end
      _WorkerEpoch(id, epoch)?
    else invalid()
    end

  fun invalid(): String => "checkpoint / storage / invalid output epoch"
  fun _digest_error(): String => "checkpoint / storage / digest failed"
