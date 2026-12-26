use time = "time"

// Recovery has its own progress messages. Suspend the setup deadline
// during recovery and ignore any queued event from an earlier deadline.
class _Startup is _TimerHost
  let _owner: _Watch
  let _timers: time.Timers = time.Timers
  embed _deadline: _Clock = _Clock

  new create(owner': _Watch) => _owner = owner'

  fun owner(): _Watch => _owner
  fun timers(): time.Timers => _timers

  fun ref start(): time.Timer tag => _deadline.start(this, 30)
  fun ref suspend() => _deadline.cancel(this)

  fun ref expired(timer: time.Timer tag, fired: Bool): (String | None) =>
    if _deadline.take(timer) then
      if fired then "setup / deadline exceeded" else "setup / timer failed" end
    end

  fun ref dispose() =>
    suspend()
    _timers.dispose()
