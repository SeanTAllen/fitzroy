use files = "files"
use net = "net"
use time = "time"

class _PairStartup
  let _role: _CoordRole
  var _opening: (_OpeningPair iso | None) = None
  var _store: (_VerifiedPairStore iso | None) = None
  var _child: (net.TCPConnectionActor | None) = None
  var _binding: Bool = false
  var _started: Bool = false
  var _failure: (String | None) = None
  var _done: Bool = false

  new create(role: _CoordRole) => _role = role

  fun ref open(
    h: _PairLaunchHost,
    dir: files.FilePath,
    spec: _CommittedCoordSpec,
    cluster: _Bytes,
    port: U16,
    ops: (_LedgerOps iso | None) = None)
  =>
    if spec.role isnt _role then
      _finish(h, _PairStorage._role_error())
      return
    end
    if (_role is _CoordConnectorRole) and (port == 0) then
      _finish(h, "peer / port must be nonzero")
      return
    end
    let result = recover _PairStorage.open(dir, spec, cluster, consume ops) end
    match \exhaustive\ consume result
    | let op: _OpeningPair iso =>
      _opening = consume op
      h.schedule()
    | _StoreLocked => _finish(h, "checkpoint / storage / locked")
    | let err: String => _finish(h, err)
    end

  fun ref advance(h: _PairLaunchHost) =>
    match _opening = None
    | let job: _OpeningPair iso =>
      let result =
        recover
          let op: _OpeningPair = consume job
          match \exhaustive\ op.step()
          | _StepProgress => op
          | let verified: _VerifiedPairStore => verified
          | let err: String => err
          end
        end
      match \exhaustive\ consume result
      | let pending: _OpeningPair iso =>
        _opening = consume pending
        h.schedule()
      | let store: _VerifiedPairStore iso =>
        if _role is _CoordListenerRole then
          _store = consume store
          _binding = true
          h.arm()
          h.bind()
        else
          _child = h.dial(consume store)
        end
      | let err: String => _finish(h, err)
      end
    end

  fun ref bound(h: _PairLaunchHost, ip4: Bool, port: U16) =>
    if not _binding then return end
    _binding = false
    match _failure
    | let reason: String =>
      h.close_listener()
      _finish(h, reason)
      return
    end
    if (not ip4) or (port == 0) then
      stop(h, "peer / invalid listener address")
      return
    end
    // The connector verifies its checkpoint files before dialing.
    h.setup().suspend()
    h.listening(port)

  fun ref failed(h: _PairLaunchHost) =>
    if not _binding then return end
    _binding = false
    _release()
    _finish(h, if _failure is None then "peer / listen failed" end)

  fun ref closed(h: _PairLaunchHost) =>
    if _store isnt None then
      _release()
      _finish(h, "peer / listener closed")
    end

  fun ref accept(h: _PairLaunchHost, fd: U32): net.TCPConnectionActor ? =>
    if _binding then error end
    match _store = None
    | let store: _VerifiedPairStore iso =>
      let child = h.accept(fd, consume store)
      _child = child
      h.arm()
      h.close_listener()
      child
    else error
    end

  fun ref started(h: _PairLaunchHost, child: net.TCPConnectionActor) =>
    if (_child isnt child) or (_failure isnt None) or _started then return end
    _started = true
    h.setup().suspend()

  fun live(child: net.TCPConnectionActor): Bool =>
    (_child is child) and _started and (_failure is None)

  fun worker(): (_PairDial | _PairAccepted | _Finished | None) =>
    if _done or (_failure isnt None) then return _Finished end
    if _started then
      match _child
      | let child: (_PairDial | _PairAccepted) => child
      end
    end

  fun ref settled(
    h: _PairLaunchHost,
    child: net.TCPConnectionActor,
    result: _PairResult)
  =>
    if _child isnt child then return end
    _child = None
    match \exhaustive\ result
    | let count: U64 => _finish(h, None, count)
    | let reason: String => _finish(h, reason)
    end

  fun ref expired(h: _PairLaunchHost, timer: time.Timer tag, fired: Bool) =>
    match h.setup().expired(timer, fired)
    | let reason: String => stop(h, reason)
    end

  fun ref stop(h: _PairLaunchHost, reason: String) =>
    if _done or (_failure isnt None) then return end
    _failure = reason
    h.setup().suspend()
    match _child
    | let child: net.TCPConnectionActor =>
      h.cancel(child)
      return
    end
    match _opening = None
    | let op: _OpeningPair iso =>
      _finish(h, op.dispose())
      return
    end
    let listening = _store isnt None
    _release()
    if _binding then return end
    if listening then h.close_listener() end
    _finish(h, None)

  fun ref _release() =>
    match _store = None
    | let store: _VerifiedPairStore iso => store.dispose()
    end

  fun ref _finish(
    h: _PairLaunchHost,
    detail: (String | None),
    count: (U64 | None) = None)
  =>
    if _done then return end
    _done = true
    h.setup().dispose()
    h.report(_PairOutcome(count, _failure, detail))
