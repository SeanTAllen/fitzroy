// A continuation can filter many values after a credited write.
// Count time from dispatch so delayed callbacks do not restart the
// interval. Always pull once before reporting more progress.
class _FramePace
  var _active: Bool = false
  var _closing: Bool = false
  var _pull: Bool = false
  var _since: U64 = 0

  fun active(): Bool => _active

  fun ref data(now: U64) =>
    _active = true
    _since = now
    _pull = true

  fun ref due(now: U64): Bool =>
    if _pull = false then return false end
    (now - _since) >= 10_000_000_000

  fun ref offer(done: Bool, now: U64) =>
    _closing = done
    _since = now

  fun ref sent() =>
    _active = not _closing
    _pull = true
