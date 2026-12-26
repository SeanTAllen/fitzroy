class _ServiceOpen is (_NoBind & _NoListener & _NoChild)
  var _pending: (_OpenLedger iso | None)

  new create(pending: _OpenLedger iso) => _pending = consume pending

  fun ref advance(s: _ReceiverService) =>
    match _pending = None
    | let owner: _OpenLedger iso =>
      // The connection actor needs an isolated ledger after verification.
      let result =
        recover
          let op: _OpenLedger = consume owner
          match \exhaustive\ op.step()
          | _StepProgress => op
          | let v: _VerifiedLedger => v
          | let err: (_StoreLocked | _LedgerClosed | String) => err
          end
        end
      match \exhaustive\ consume result
      | let op: _OpenLedger iso =>
        _pending = consume op
        s.schedule()
      | let ready: _VerifiedLedger iso =>
        s.enter(_ServiceBind(consume ready))
        s.arm()
        s.bind()
      | _StoreLocked => s.retire("receiver / storage / locked")
      | _LedgerClosed => s.retire("receiver / storage / opener closed")
      | let err: String => s.retire(err)
      end
    else _Unreachable()
    end

  fun ref stop(s: _ReceiverService, reason: _ReceiverStop) =>
    match _pending = None
    | let op: _OpenLedger iso => op.dispose()
    end
    s.retire(_StopDetail(reason))

class _ServiceBind is (_NoAdvance & _NoListener & _NoChild)
  var _owner: (_VerifiedLedger iso | None)

  new create(owner: _VerifiedLedger iso) => _owner = consume owner

  fun ref bound(s: _ReceiverService, ip4: Bool, port: U16) =>
    match _owner = None
    | let owner: _VerifiedLedger iso =>
      if ip4 and (port != 0) then
        s.enter(_ServiceListen(consume owner))
        s.setup().suspend()
        s.ready(port)
      else
        owner.dispose()
        s.retire("receiver / invalid listener address", true)
      end
    else _Unreachable()
    end

  fun ref failed(s: _ReceiverService) =>
    _release()
    s.retire("receiver / listen failed")

  fun ref stop(s: _ReceiverService, reason: _ReceiverStop) =>
    // TCPListener queues the bind. Closing it now cannot cancel that work.
    _release()
    s.enter(_CancelledBind(_StopDetail(reason)))
    s.setup().suspend()

  fun ref _release() =>
    match _owner = None
    | let owner: _VerifiedLedger iso => owner.dispose()
    end

class _CancelledBind is (_NoAdvance & _NoListener & _NoChild)
  let _reason: String

  new create(reason: String) => _reason = reason

  fun ref bound(s: _ReceiverService, ip4: Bool, port: U16) =>
    s.retire(_reason, true)

  fun ref failed(s: _ReceiverService) => s.retire(_reason)
  fun ref stop(s: _ReceiverService, reason: _ReceiverStop) => None
