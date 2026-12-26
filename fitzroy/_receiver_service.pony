use net = "net"
use time = "time"

interface tag _ReceiverObserver
  be listening(port: U16)
  be finished(result: _ReceiverResult)

primitive _ReceiverCancel

type _ReceiverStop is (_ReceiverCancel | String)

primitive _StopDetail
  fun apply(reason: _ReceiverStop): String =>
    match \exhaustive\ reason
    | _ReceiverCancel => "receiver / cancelled"
    | let detail: String => detail
    end

trait _ServicePhase
  fun ref advance(s: _ReceiverService)
  fun ref bound(s: _ReceiverService, ip4: Bool, port: U16)
  fun ref failed(s: _ReceiverService)
  fun ref closed(s: _ReceiverService)
  fun ref accept(s: _ReceiverService, fd: U32): net.TCPConnectionActor ?
  fun ref started(s: _ReceiverService)
  fun ref finished(s: _ReceiverService, result: _ReceiverResult)
  fun ref stop(s: _ReceiverService, reason: _ReceiverStop)

trait _NoAdvance is _ServicePhase
  fun ref advance(s: _ReceiverService) => None

trait _NoBind is _ServicePhase
  fun ref bound(s: _ReceiverService, ip4: Bool, port: U16) => None
  fun ref failed(s: _ReceiverService) => None

trait _NoListener is _ServicePhase
  fun ref closed(s: _ReceiverService) => None

  fun ref accept(s: _ReceiverService, fd: U32): net.TCPConnectionActor ? =>
    error

trait _NoChild is _ServicePhase
  fun ref started(s: _ReceiverService) => None
  fun ref finished(s: _ReceiverService, result: _ReceiverResult) => None

class _ServiceDone is (_NoAdvance & _NoBind & _NoListener & _NoChild)
  fun ref stop(s: _ReceiverService, reason: _ReceiverStop) => None

trait _ReceiverService
  fun ref phase(): _ServicePhase
  fun ref enter(next: _ServicePhase)
  fun ref setup(): _Startup
  fun ref arm()
  fun ref schedule()
  fun ref bind()
  fun ref close_listener()
  fun ref ready(port: U16)
  fun ref launch(fd: U32, owner: _VerifiedLedger iso): net.TCPConnectionActor
  fun ref cancel(child: net.TCPConnectionActor)
  fun ref report(result: _ReceiverResult)

  fun ref timeout(timer: time.Timer tag, fired: Bool) =>
    match setup().expired(timer, fired)
    | let reason: String => phase().stop(this, reason)
    end

  fun ref retire(result: _ReceiverResult, close: Bool = false) =>
    // Closing a live listener calls back before close_listener returns.
    enter(_ServiceDone)
    setup().dispose()
    if close then close_listener() end
    report(result)
