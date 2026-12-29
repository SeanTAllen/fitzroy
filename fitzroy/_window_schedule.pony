use time = "time"

// The socket's one user timer belongs to partial frames. Sweeps can
// block on writes, so charge only the time the socket can read.
class _ReadBudget
  var _since: U64 = 0
  var _remaining: U64 = time.Nanos.from_millis(_SocketTimeout.millis())

  fun ref resume(now: U64): U64 =>
    _since = now
    // Round only the socket timer. Keep fractional milliseconds across
    // pauses so repeated sweeps cannot extend the deadline.
    (_remaining + 999_999) / 1_000_000

  fun ref pause(now: U64): Bool =>
    let elapsed = now - _since
    _remaining = _remaining - elapsed.min(_remaining)
    _remaining > 0

  fun ref reset() =>
    _remaining = time.Nanos.from_millis(_SocketTimeout.millis())

class _WindowSchedule is _TimerHost
  embed budget: _ReadBudget = _ReadBudget
  let _owner: _Watch
  let _driver: _Driver
  let _control: _WindowControl
  let _timers: time.Timers = time.Timers
  embed _clock: _Clock = _Clock
  var _due: Bool = false
  var _sweeping: Bool = false

  new create(host: _Watch, driver: _Driver, control: _WindowControl) =>
    _owner = host
    _driver = driver
    _control = control

  fun owner(): _Watch => _owner
  fun timers(): time.Timers => _timers

  fun ref arm(): time.Timer tag =>
    _clock.start_ns(this, _control.interval())

  fun ref take(timer: time.Timer tag): Bool =>
    if not _clock.take(timer) then return false end
    _due = true
    true

  fun ref poll(): Bool =>
    if _sweeping then
      _sweeping = false
      arm()
    end
    if not _due then return false end
    _due = false
    _sweeping = true
    _driver.sweep(_control, time.Time.nanos(), false)
    true

  fun ref finish(clean: Bool): Bool =>
    _stop()
    if not (clean and _driver.idle()) then return false end
    _driver.sweep(_control, 0, true)
    true

  fun ref abort() =>
    _driver.close()
    _stop()

  fun ref _stop() =>
    _due = false
    _sweeping = false
    _clock.cancel(this)
    _timers.dispose()
