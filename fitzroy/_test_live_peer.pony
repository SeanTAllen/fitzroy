use buffered = "buffered"
use proc = "process"

class \nodoc\ iso _LivePipe is InputNotify
  let _peer: _LiveCompute
  let _frames: _Frames = _Frames(_TransferBatch.limit())

  new iso create(peer: _LiveCompute) => _peer = peer

  fun ref apply(data: Array[U8] iso) =>
    _frames.receive(consume data)
    while true do
      match _frames.next()
      | let packet: _Bytes => _peer.packet(packet)
      | None => return
      else
        _peer.failed()
        return
      end
    end

  fun ref read_failed() => _peer.failed()
  fun ref dispose() => _peer.closed(_frames.empty())

actor \nodoc\ _LiveCompute
  let _env: Env
  let _engine: _ComputePeer ref
  let _mode: String
  var _position: (U64 | None) = None
  var _count: USize = 0
  var _busy: Bool = false
  var _closed: Bool = false

  new create(env: Env, mode: String) =>
    _env = env
    _mode = mode
    _engine = _ComputePeer(env, mode)
    env.input(_LivePipe(this), 8192)

  be packet(data: _Bytes) =>
    if _closed then return end
    try
      if _busy then error end
      let r: buffered.Reader = buffered.Reader
      r.append(data)
      let first = r.u64_be()?
      let w: buffered.Writer = buffered.Writer
      w.u64_be(first)
      match \exhaustive\ _position
      | None =>
        let n = _engine.restore(data.trim(8))?
        w.u32_be(n.u32())
        _position = first
      | let pos: U64 =>
        let last = r.u64_be()?
        if (first != pos) or (last <= pos) or ((last - pos) > 4096) then
          error
        end
        if (_count == 1) and (_mode == "wrong-start") then
          w.u64_be(last - 1)
        else w.u64_be(last)
        end
        _busy = true
        _count = _count + 1
      end
      _env.out.write(_TransferBatch.packet(w))
      _env.out.flush()
      if _busy then _work(data) end
    else _fail()
    end

  be _work(data: _Bytes) =>
    if _closed then return end
    try
      let r: buffered.Reader = buffered.Reader
      r.append(data)
      let first = r.u64_be()?
      let last = r.u64_be()?
      if (_count == 2) and (_mode == "kill-second") then
        ifdef posix then @raise(I32(9)) end
      end
      let reply = _engine.run(first, last, data.trim(16))?
      let w: buffered.Writer = buffered.Writer
      if (_count == 2) and (_mode == "stale-second") then
        w.u64_be(first - 1)
        w.write(reply.trim(8))
      else w.write(reply)
      end
      _env.out.write(_TransferBatch.packet(w))
      _env.out.flush()
      _position = last
      _busy = false
    else _fail()
    end

  be failed() => _fail()

  fun ref _fail() =>
    _closed = true
    _env.exitcode(2)
    _env.input.dispose()

  be closed(clean: Bool) =>
    if _busy or (not clean) or (_mode == "bad-exit") then _fail() end
    _closed = true

class \nodoc\ iso _LiveResponses is proc.ProcessNotify
  let _owner: _LiveOwner
  let _frames: _Frames = _Frames(_TransferBatch.limit())

  new iso create(owner: _LiveOwner) => _owner = owner

  fun ref stdout(pm: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _frames.receive(consume data)
    while true do
      match _frames.next()
      | let packet: _Bytes => _owner.packet(packet)
      | None => return
      else
        _owner.failed("peer size")
        return
      end
    end

  fun ref stderr(pm: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _owner.failed("peer stderr")

  fun ref failed(pm: proc.ProcessMonitor ref, reason: proc.ProcessError) =>
    _owner.failed("peer monitor")

  fun ref dispose(p: proc.ProcessMonitor ref, status: proc.ProcessExitStatus) =>
    _owner.exited((status == proc.Exited(0)) and _frames.empty())
