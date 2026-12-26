use net = "net"

class _ServiceListen is (_NoAdvance & _NoBind & _NoChild)
  var _owner: (_VerifiedLedger iso | None)

  new create(owner: _VerifiedLedger iso) => _owner = consume owner

  fun ref accept(s: _ReceiverService, fd: U32): net.TCPConnectionActor ? =>
    match _owner = None
    | let owner: _VerifiedLedger iso =>
      // Returning an error after launch would let net close the child's fd.
      let child = s.launch(fd, consume owner)
      s.enter(_ServiceAttach(child))
      s.arm()
      s.close_listener()
      child
    else error
    end

  fun ref stop(s: _ReceiverService, reason: _ReceiverStop) =>
    _release()
    s.retire(_StopDetail(reason), true)

  fun ref closed(s: _ReceiverService) =>
    _release()
    s.retire("receiver / listener closed")

  fun ref _release() =>
    match _owner = None
    | let owner: _VerifiedLedger iso => owner.dispose()
    end

trait _ServiceWithChild is (_NoAdvance & _NoBind & _NoListener)
  fun child(): net.TCPConnectionActor

  fun ref stop(s: _ReceiverService, reason: _ReceiverStop) =>
    s.enter(_ServiceStopping(reason))
    s.setup().suspend()
    s.cancel(child())

class _ServiceAttach is _ServiceWithChild
  let _child: net.TCPConnectionActor

  new create(child': net.TCPConnectionActor) => _child = child'
  fun child(): net.TCPConnectionActor => _child

  fun ref started(s: _ReceiverService) =>
    s.setup().suspend()
    s.enter(_ServiceActive(_child))

  fun ref finished(s: _ReceiverService, result: _ReceiverResult) =>
    if result is _ReceiverConfirmed then
      s.retire("receiver / confirmation before startup")
    else s.retire(result)
    end

class _ServiceActive is _ServiceWithChild
  let _child: net.TCPConnectionActor

  new create(child': net.TCPConnectionActor) => _child = child'
  fun child(): net.TCPConnectionActor => _child

  fun ref started(s: _ReceiverService) => None

  fun ref finished(s: _ReceiverService, result: _ReceiverResult) =>
    s.retire(result)

class _ServiceStopping is (_NoAdvance & _NoBind & _NoListener)
  let _reason: _ReceiverStop

  new create(reason: _ReceiverStop) => _reason = reason

  fun ref started(s: _ReceiverService) => None
  fun ref stop(s: _ReceiverService, reason: _ReceiverStop) => None

  fun ref finished(s: _ReceiverService, result: _ReceiverResult) =>
    // The connection may already have failed when cancellation arrived.
    match \exhaustive\ result
    | let failure: _ReceiverFailure => s.retire(failure)
    | let detail: String if _reason is _ReceiverCancel => s.retire(detail)
    | _ReceiverConfirmed | let _: String => s.retire(_StopDetail(_reason))
    end
