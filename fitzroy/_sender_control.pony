use time = "time"

class _SenderControl
  let _source: Any tag
  embed _life: _Lifecycle = _Lifecycle(_Binding)
  var _failure: (String | None) = None
  var _reported: Bool = false

  new create(source: Any tag) => _source = source

  fun ref bound(host: _SenderHost) =>
    // Closing before the asynchronous bind completes has no effect.
    if not _life.bound() then
      host.close_listener()
      return
    end
    try host.announce()?
    else fail(host, "setup / cannot read listener address")
    end

  fun ref closed(host: _SenderHost) =>
    if _life.listening() then fail(host, "setup / listener closed") end

  fun ref accept(host: _SenderHost, fd: U32) ? =>
    if not _life.accept() then error end
    host.attach(fd)
    host.close_listener()

  fun ref ready(host: _SenderHost, source: Any tag) =>
    if (source is _source) and _life.started() then
      host.setup().dispose()
      host.begin_input()
    end

  fun ref expired(host: _SenderHost, timer: time.Timer tag, fired: Bool) =>
    match host.setup().expired(timer, fired)
    | let reason: String => fail(host, reason)
    end

  fun ref fail(host: _SenderHost, reason: String) =>
    if not _life.setup() then return end
    _failure = reason
    _retire(host)
    host.stop(reason)

  fun ref settled(
    host: _SenderHost,
    source: Any tag,
    result: (_InputTurn | String))
  =>
    if (source isnt _source) or _reported then return end
    _reported = true
    _retire(host)
    match _failure
    | let reason: String => host.report(reason)
    else host.report(result)
    end

  fun ref _retire(host: _SenderHost) =>
    let listening = _life.listening()
    let setup = _life.setup()
    if not _life.fail() then return end
    if setup then host.setup().dispose() end
    if listening then host.close_listener() end
