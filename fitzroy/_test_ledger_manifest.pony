use pt = "pony_test"

primitive \nodoc\ _ManifestFixture
  fun fresh(): _Bytes =>
    _Join(
      [ "FZLM\x01receiver-1234567\x00"
        [as U8: 0x51; 0x2d; 0x06; 0x82; 0x36; 0x6b; 0x93; 0xdd]
        [as U8: 0x77; 0x99; 0x5b; 0xb1; 0xcb; 0xd7; 0x6a; 0x48]
        [as U8: 0xcf; 0x7f; 0x0d; 0x8d; 0x29; 0x9d; 0xac; 0xe9]
        [as U8: 0xfa; 0xbe; 0x18; 0xae; 0xab; 0x20; 0xea; 0x10] ])

  fun pending(): _Bytes =>
    _Join(
      [ "FZLM\x01receiver-1234567\x01lineage-ABCDEFGH"
        "\x00\x00\x00\x03in\x00\x00\x00\x00\x04done"
        [as U8: 0xf0; 0x00; 0x00; 0x00; 0x00; 0x00; 0x00; 0x01]
        "\x01"
        [as U8: 0x80; 0x00; 0x00; 0x00; 0x00; 0x00; 0x00; 0x01]
        "\x00\x00\x00\x00\x00\x00\x00\x02"
        "\x00\x00\x00\x00\x00\x00\x00\x0a"
        "\x03".repeat_str(32)
        "\x00\x00\x00\x01\x00\x00\x00\x02"
        "\x00\x00\x00\x00\x00\x00\x01\x01"
        "\x04".repeat_str(32)
        "\x01"
        [as U8: 0x80; 0x00; 0x00; 0x00; 0x00; 0x00; 0x00; 0x02]
        "\x00\x00\x00\x00\x00\x00\x00\x03"
        "\x00\x00\x00\x01\x00\x00\x00\x02"
        "\x04".repeat_str(32)
        "\x00\x00\x00\x01\x00\x00\x00\x03"
        "\x00\x00\x00\x00\x00\x00\x00\x00"
        "\x05".repeat_str(32)
        [as U8: 0xac; 0x05; 0x6b; 0x39; 0x62; 0x1d; 0xd4; 0x3f]
        [as U8: 0xd0; 0x42; 0x2a; 0xed; 0xda; 0xf6; 0x63; 0x42]
        [as U8: 0x8f; 0x04; 0xa1; 0x4c; 0x74; 0xed; 0x22; 0xc5]
        [as U8: 0x5d; 0xfc; 0x77; 0xf3; 0x33; 0xbf; 0x54; 0x4e] ])

class \nodoc\ iso _TestManifestBytes is pt.UnitTest
  fun name(): String => "ledger/manifest/bytes"

  fun apply(h: pt.TestHelper) ? =>
    let id = "receiver-1234567".array()
    let fresh = _ManifestFixture.fresh()
    let unbound = _UnboundLedger(id)?
    let encoded = _LedgerManifestFile.encode(unbound) as _Bytes
    h.assert_array_eq[U8](fresh, encoded)
    let initial = _LedgerManifestFile.decode(fresh) as _UnboundLedger
    h.assert_array_eq[U8](id, initial.receiver)

    let b = _LedgerBinding(id, "lineage-ABCDEFGH".array(), "in\x00", "done")?
    let fence: U64 = 0xf000_0000_0000_0001
    let epoch: U64 = 0x8000_0000_0000_0001
    let pos: U64 = 0x1_0000_0002
    let prev = _LedgerFixture.bytes(3)
    let sum = _LedgerFixture.bytes(4)
    let head = _LedgerReceipt(b, epoch, 2, 10, prev, pos, 257, sum)
    let digest = _LedgerFixture.bytes(5)
    let next = _LedgerReceipt(b, epoch + 1, 3, pos, sum, pos + 1, 0, digest)
    let state =
      _RestoreLedger(b, fence, head, _LedgerPrepared(next)) as _LedgerState
    let pending = _ManifestFixture.pending()
    h.assert_array_eq[U8](pending, _LedgerManifestFile.encode(state) as _Bytes)
    let read = _LedgerManifestFile.decode(pending) as _LedgerState
    h.assert_eq[U64](fence, read.fence)
    _LedgerFixture.check(h, head, read.head as _LedgerReceipt)
    _LedgerFixture.check(h, next, (read.next as _LedgerPrepared).receipt)
    let commit = _LedgerRecovery(read, b, fence, next) as _LedgerCommit
    _LedgerFixture.check(h, next, commit.receipt)
    let abort = _LedgerRecovery(read, b, fence, head) as _LedgerAbort
    _LedgerFixture.check(h, next, abort.receipt)

primitive \nodoc\ _CheckManifest
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    b: _LedgerBinding,
    fence: U64,
    head: (_LedgerReceipt | None),
    next: _LedgerNext)
    : _Bytes ?
  =>
    let s = _RestoreLedger(b, fence, head, next) as _LedgerState
    let bytes = _LedgerManifestFile.encode(s) as _Bytes
    let read = _LedgerManifestFile.decode(bytes) as _LedgerState
    check(h, b, fence, head, next, read)?
    bytes

  fun check(
    h: (pt.TestHelper | pt.PropertyHelper),
    b: _LedgerBinding,
    fence: U64,
    head: (_LedgerReceipt | None),
    next: _LedgerNext,
    read: _LedgerState)
    ?
  =>
    h.assert_true(b.matches(read.binding))
    h.assert_eq[U64](fence, read.fence)
    match \exhaustive\ head
    | None => h.assert_true(read.head is None)
    | let r: _LedgerReceipt =>
      _LedgerFixture.check(h, r, read.head as _LedgerReceipt)
    end
    match \exhaustive\ next
    | None => h.assert_true(read.next is None)
    | let p: _LedgerPrepared =>
      let prepared = read.next as _LedgerPrepared
      _LedgerFixture.check(h, p.receipt, prepared.receipt)
    | let a: _LedgerAborted =>
      let aborted = read.next as _LedgerAborted
      _LedgerFixture.check(h, a.receipt, aborted.receipt)
    end

class \nodoc\ iso _TestManifestStates is pt.UnitTest
  fun name(): String => "ledger/manifest/states"

  fun apply(h: pt.TestHelper) ? =>
    let b = _LedgerFixture.owner()?
    let minimal = _LedgerBinding(b.receiver, b.lineage, "a", "b")?
    let small = _CheckManifest(h, minimal, 1, None, None)?
    h.assert_eq[USize](90, small.size())
    let first = _LedgerFixture.first(b)
    let second = _LedgerFixture.second(b)
    _CheckManifest(h, b, 1, None, None)?
    _CheckManifest(h, b, 1, None, _LedgerPrepared(first))?
    _CheckManifest(h, b, 2, None, _LedgerAborted(first))?
    _CheckManifest(h, b, 1, first, None)?
    _CheckManifest(h, b, 1, first, _LedgerPrepared(second))?
    let aborted = _CheckManifest(h, b, 2, first, _LedgerAborted(second))?
    h.assert_eq[U8](2, aborted(aborted.size() - 137)?)

    let max = U64.max_value()
    let stream: String = "s".repeat_str(1_048_576)
    let schema: String = "x".repeat_str(1_048_576)
    let full = _LedgerBinding(b.receiver, b.lineage, stream, schema)?
    let prev = _LedgerFixture.bytes(7)
    let sum = _LedgerFixture.bytes(8)
    let base =
      _LedgerReceipt(full, max, max - 1, max - 2, prev, max - 1, 0, sum)
    let last = _LedgerReceipt(full, max, max, max - 1, sum, max, max / 28, prev)
    let bytes = _CheckManifest(h, full, max, base, _LedgerPrepared(last))?
    h.assert_eq[USize](2_097_448, bytes.size())
    h.assert_eq[USize](2_097_448, _LedgerManifestFile.max_size())

    h.for_all[U64](recover pt.Generators.u64(2, U64.max_value() - 1) end)(
      {(cp, check)(b) =>
        let previous = _LedgerFixture.bytes(cp.u8())
        let digest = _LedgerFixture.bytes((cp + 1).u8())
        let prior = _LedgerReceipt(b, cp, cp, cp - 1, previous, cp, 0, digest)
        let receipt =
          _LedgerReceipt(b, cp, cp + 1, cp, digest, cp + 1, cp / 28, previous)
        try
          _CheckManifest(check, b, cp + 1, prior, _LedgerPrepared(receipt))?
        else check.fail("could not restore manifest")
        end
      })?

class \nodoc\ iso _TestManifestInvalid is pt.UnitTest
  fun name(): String => "ledger/manifest/invalid"

  fun apply(h: pt.TestHelper) ? =>
    let pending = _ManifestFixture.pending()
    let body = pending.trim(0, pending.size() - 32)
    for i in pending.keys() do
      _invalid(h, pending.trim(0, i), "truncated at " + i.string())
    end
    for i in body.keys() do
      _invalid(h, _seal(body.trim(0, i))?, "short body at " + i.string())
    end
    _invalid(h, _seal(_Join([body; "!"]))?, "trailing byte")
    let fresh = _ManifestFixture.fresh().trim(0, 22)
    _invalid(h, _seal(_Join([fresh; "!"]))?, "trailing byte after unbound")
    _invalid(h, _seal(_replace(fresh, 21, [2]))?, "unknown binding")
    // If a decoder treats an unknown tag as absent, no bytes remain to
    // trigger a second error.
    let minimal =
      _Join(
        [ fresh.trim(0, 21)
          "\x01lineage-ABCDEFGH"
          "\x00\x00\x00\x01a\x00\x00\x00\x01b"
          "\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00" ])
    let decoded = _LedgerManifestFile.decode(_seal(minimal)?) as _LedgerState
    h.assert_true((decoded.head is None) and (decoded.next is None))
    _invalid(h, _seal(_replace(minimal, 56, [2]))?, "unknown head")
    _invalid(h, _seal(_replace(minimal, 57, [3]))?, "unknown next")
    let zeros = _LedgerFixture.bytes(0, 16)
    _invalid(h, _seal(_replace(fresh, 5, zeros))?, "unbound ID")
    _invalid(h, _replace(pending, 42, "I".array()), "body edit")
    _invalid(h, _replace(pending, 302, "!".array()), "checksum edit")
    // Version errors distinguish files that passed the size check.
    let future = _Join(["FZLM\x02"; _LedgerFixture.bytes(0, 2_097_444)])
    _invalid(h, future.trim(0, 53), "too small")
    _invalid(h, future, "too large")
    for size in [as USize: 54; 2_097_448].values() do
      let result = _LedgerManifestFile.decode(future.trim(0, size))
      h.assert_true(result is _ManifestVersion)
    end

    for field in [as (USize, USize): (38, 45); (45, 53)].values() do
      (let start, let after) = field
      let prefix = body.trim(0, start)
      let suffix = body.trim(after)
      let empty = _Join([prefix; "\x00\x00\x00\x00"; suffix])
      _invalid(h, _seal(empty)?, "empty name at " + start.string())
      let long = _LedgerFixture.bytes(65, 1_048_577)
      let over = _Join([prefix; "\x00\x10\x00\x01"; long; suffix])
      _invalid(h, _seal(over)?, "long name at " + start.string())
    end

    let huge = _LedgerFixture.bytes(255, 4)
    for edit in
      [ as (String, USize, _Bytes):
        ("magic", 0, [0])
        ("receiver", 5, zeros)
        ("binding tag", 21, [2])
        ("lineage", 22, zeros)
        ("stream length", 38, huge)
        ("schema length", 45, huge)
        ("zero fence", 53, _LedgerFixture.bytes(0, 8))
        ("head tag", 61, [2])
        ("future head", 62, [255])
        ("checkpoint zero", 77, [0])
        ("next tag", 166, [3])
        ("older attempt", 174, [0])
        ("checkpoint gap", 182, [4])
        ("base position", 190, [1])
        ("previous digest", 191, [0])
        ("decreasing position", 230, [1]) ].values()
    do
      (let field, let offset, let replacement) = edit
      let changed = _seal(_replace(body, offset, replacement))?
      _invalid(h, changed, field)
    end

    let same = _seal(_replace(body, 230, [2]))?
    let state = _LedgerManifestFile.decode(same) as _LedgerState
    h.assert_true((state.next as _LedgerPrepared).receipt.terminal())
    let b = _LedgerFixture.owner()?
    let other = _LedgerBinding(b.receiver, b.lineage, "different", b.schema)?
    let bad = _LedgerFixture.first(other)
    let wrong = _LedgerState._create(b, 1, bad, None)
    h.assert_true(_LedgerManifestFile.encode(wrong) is _ManifestInvalid)
    let waiting = _LedgerState._create(b, 1, None, _LedgerPrepared(bad))
    h.assert_true(_LedgerManifestFile.encode(waiting) is _ManifestInvalid)
    let stale = _LedgerState._create(b, 0, None, None)
    h.assert_true(_LedgerManifestFile.encode(stale) is _ManifestInvalid)

  fun _invalid(h: pt.TestHelper, bytes: _Bytes, reason: String) =>
    h.assert_true(_LedgerManifestFile.decode(bytes) is _ManifestInvalid, reason)

  fun _replace(bytes: _Bytes, start: USize, change: _Bytes): _Bytes =>
    _Join([bytes.trim(0, start); change; bytes.trim(start + change.size())])

  // Recompute after a structural edit so the decoder reaches the field.
  fun _seal(body: _Bytes): _Bytes ? =>
    _Join([body; _DigestBytes.sha256(String.from_array(body))?])
