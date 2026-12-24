"""
A child process that simulates successful and failed worker runs.
"""
use time = "time"

actor \nodoc\ Main
  new create(env: Env) =>
    try
      let mode = env.args(1)?
      if mode == "early" then return end

      let watchdog = time.Timers
      let delay =
        if mode == "watchdog" then time.Nanos.from_millis(100)
        else time.Nanos.from_seconds(20)
        end
      watchdog(time.Timer(_Watchdog(env), delay))
      if mode == "watchdog" then return end
      if mode == "silent" then return end
      if mode != "hang" then
        env.input(_Echo(env, mode, watchdog))
      end
      env.out.print("ready")
      env.out.flush()
    else
      env.exitcode(2)
    end

class \nodoc\ iso _Echo is InputNotify
  let _env: Env
  var _failed: Bool = false
  let _mode: String
  let _watchdog: time.Timers

  new iso create(env: Env, mode: String, watchdog: time.Timers) =>
    _env = env
    _mode = mode
    _watchdog = watchdog

  fun ref apply(data: Array[U8] iso) =>
    if _mode != "short" then _env.out.write(consume data) end

  fun ref read_failed() =>
    _failed = true
    _env.exitcode(4)

  fun ref dispose() =>
    if _mode == "read-error" then read_failed() end
    if _failed or (_mode != "signal") then _watchdog.dispose() end
    if _failed then return end
    if _mode == "short" then _env.out.write("hello") end
    if _mode == "short-err" then _env.err.write("drained")
    else _env.err.print("drained")
    end
    match _mode
    | "signal" =>
      _env.out.flush()
      _env.err.flush()
    | "stderr-overflow" =>
      _env.err.write(recover val Array[U8].init(65, 8192) end)
    | "extra" => _env.out.print("extra")
    | "fail" => _env.exitcode(7)
    | "overflow" => _env.out.write(recover val Array[U8].init(65, 8192) end)
    | "stderr" => _env.err.print("extra")
    end

class \nodoc\ iso _Watchdog is time.TimerNotify
  let _env: Env

  new iso create(env: Env) => _env = env

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _env.exitcode(3)
    _env.input.dispose()
    false
