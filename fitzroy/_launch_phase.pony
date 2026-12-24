// Both listeners accept one connection. Ignore late callbacks, including
// timer cancellation after the worker has started.
class _Lifecycle
  var _phase: _LaunchPhase

  new create(phase: _LaunchPhase) => _phase = phase

  fun ref connected(): Bool => _enter(_phase.connected())
  fun ref bound(): Bool => _enter(_phase.bound())
  fun ref accept(): Bool => _enter(_phase.accept())
  fun ref started(): Bool => _enter(_phase.started())
  fun ref drain(): Bool => _enter(_phase.drain())
  fun ref drained(): Bool => _enter(_phase.drained())
  fun ref finished(): Bool => _enter(_phase.finished())
  fun ref fail(): Bool => _enter(_Finished)

  fun listening(): Bool => _phase is _Listening
  fun starting(): Bool => _phase is _Starting
  fun setup(): Bool => _phase.setup()

  fun ref _enter(next: _LaunchPhase): Bool =>
    if _phase is next then return false end
    _phase = next
    true

trait val _BeforeStart is _LaunchPhase
  fun val setup(): Bool => true
  fun val drain(): _LaunchPhase => this
  fun val drained(): _LaunchPhase => this
  fun val finished(): _LaunchPhase => this

trait val _AfterStart is _LaunchPhase
  fun val setup(): Bool => false
  fun val connected(): _LaunchPhase => this
  fun val bound(): _LaunchPhase => this
  fun val accept(): _LaunchPhase => this
  fun val started(): _LaunchPhase => this

trait val _LaunchPhase
  fun val connected(): _LaunchPhase
  fun val bound(): _LaunchPhase
  fun val accept(): _LaunchPhase
  fun val started(): _LaunchPhase
  fun val drain(): _LaunchPhase
  fun val drained(): _LaunchPhase
  fun val finished(): _LaunchPhase
  fun val setup(): Bool

primitive _Connecting is _BeforeStart
  fun val connected(): _LaunchPhase => _Binding

  fun val bound(): _LaunchPhase => this
  fun val accept(): _LaunchPhase => this
  fun val started(): _LaunchPhase => this

primitive _Binding is _BeforeStart
  fun val bound(): _LaunchPhase => _Listening

  fun val connected(): _LaunchPhase => this
  fun val accept(): _LaunchPhase => this
  fun val started(): _LaunchPhase => this

primitive _Listening is _BeforeStart
  fun val accept(): _LaunchPhase => _Starting

  fun val connected(): _LaunchPhase => this
  fun val bound(): _LaunchPhase => this
  fun val started(): _LaunchPhase => this

primitive _Starting is _BeforeStart
  fun val started(): _LaunchPhase => _Running

  fun val connected(): _LaunchPhase => this
  fun val bound(): _LaunchPhase => this
  fun val accept(): _LaunchPhase => this

primitive _Running is _AfterStart
  fun val drain(): _LaunchPhase => _Draining
  fun val finished(): _LaunchPhase => _Finished

  fun val drained(): _LaunchPhase => this

primitive _Draining is _AfterStart
  fun val drained(): _LaunchPhase => _Finished

  fun val drain(): _LaunchPhase => this
  fun val finished(): _LaunchPhase => this

primitive _Finished is _AfterStart
  fun val drain(): _LaunchPhase => this
  fun val drained(): _LaunchPhase => this
  fun val finished(): _LaunchPhase => this
