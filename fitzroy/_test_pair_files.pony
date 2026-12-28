use buffered = "buffered"
use crypto = "crypto"
use files = "files"

class \nodoc\ val _TestPairFiles
  let role: _CoordRole
  let other: _CoordRole
  let spec: _CommittedCoordSpec
  let names: Array[String] val
  let tag_byte: U8
  let _identity: _PairIdentity

  new val create(role': _CoordRole) ? =>
    role = role'
    spec = _PairContract(_TestDeclaration(), role)?
    _identity = _PairContract.identity(_TestDeclaration(), role)?
    let marker =
      if role is _CoordConnectorRole then
        other = _CoordListenerRole
        tag_byte = 1
        "pair.connector.init"
      else
        other = _CoordConnectorRole
        tag_byte = 2
        "pair.listener.init"
      end
    names = [marker; "pair.lock"; "pair.tmp"; "pair.epoch"]

  fun init(
    d: files.FilePath,
    id: _Bytes,
    ops: (_LedgerOps | None) = None,
    job: (_CommittedCoordSpec | None) = None)
    : (_Bytes | _StoreLocked | String)
  =>
    let chosen =
      match job
      | let actual: _CommittedCoordSpec => actual.identity
      else _identity
      end
    match \exhaustive\ role
    | _CoordConnectorRole =>
      _PairStorage.init_connector(d, chosen, _FixedClusterGen(id), ops)
    | _CoordListenerRole => _PairStorage.init_listener(d, chosen, id, ops)
    end

  fun bytes(
    id: _Bytes,
    epoch: U64 = 0,
    floor: U64 = 0,
    magic: String = "FZPE\x01",
    code: (U8 | None) = None,
    job: (_CommittedCoordSpec | None) = None)
    : _Bytes ?
  =>
    let writer: buffered.Writer = buffered.Writer
    writer.write(magic)
    writer.u8(try code as U8 else tag_byte end)
    writer.write(id)
    writer.u64_be(epoch)
    writer.u64_be(floor)
    let s = try job as _CommittedCoordSpec else spec end
    let hash = crypto.Digest.sha256()? .> append(s.description)?.final()?
    writer.write(hash)
    _TestCommittedFixture.checksum(_Join(writer.done()))?

  fun seed(
    d: files.FilePath,
    data: _Bytes,
    mask: USize,
    temp: _Bytes = "torn".array())
    ?
  =>
    _TestWorkerFixture.seed(d, data, mask, temp where names = names)?

  fun verify(
    d: files.FilePath,
    data: _Bytes,
    mask: USize = 10,
    temp: _Bytes = "torn".array())
    ?
  =>
    _TestWorkerFixture.verify(d, data, mask, temp where names = names)?
