use files = "files"
use m = "msgpack"
use net = "net"

type _ReplayHandler is
  (_ReplaySession | _ConnectorSession | _CommittedReplay | _PairedReplay)

type _ReplayRoute is
  ( (_ReplaySession, _Sink, _Run)
  | (_ConnectorSession, _CoordConnect, _Run)
  | (_CommittedReplay, None, _Run)
  | (_PairedReplay, None, None) )

actor _ReplaySource is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver & _OutputObserver)
  let _route: _ReplayRoute
  var _attached: Bool = false
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _frames: _Frames
  embed _reader: m.ZeroCopyReader = m.ZeroCopyReader
  embed _send: _Send = _Send
  embed _deadline: _Deadline = _Deadline
  var _phase: _ReplayPhase = _ReplayConnecting

  new create(
    run: _Run,
    auth: net.TCPServerAuth,
    fd: U32,
    session: _ReplaySession iso,
    sink: _Sink)
  =>
    _route = (consume session, sink, run)
    _attached = true
    _frames = _Frames(_ReplayWire.limit())
    _socket = net.TCPConnection.server(auth, fd, this, this)

  new coordinated(
    run: _Run,
    auth: net.TCPServerAuth,
    fd: U32,
    session: _ConnectorSession iso,
    sink: _CoordConnect)
  =>
    _route = (consume session, sink, run)
    _attached = true
    _frames = _Frames(_ReplayWire.limit())
    _socket = net.TCPConnection.server(auth, fd, this, this)

  new committed(
    run: _Run,
    auth: net.TCPConnectAuth,
    port: U16,
    path: files.FilePath,
    spec: _CommittedSpec,
    lineage: _Bytes,
    every: U64,
    ops: (_LedgerOps iso | None) = None)
  =>
    let observer: (_LedgerOps | None) = consume ops
    let opening = _CommittedStorage.open(path, spec, lineage, observer)
    _route = (_CommittedReplay(every, opening), None, run)
    _frames = _Frames(_ReplayWire.limit())
    _step_open(auth, port)

  new paired(
    observer: _InputObserver,
    stream: String,
    every: U64,
    turn: _InputTurn,
    bind: (_SenderBind | None) = None)
  =>
    _frames = _Frames(_ReplayWire.limit())
    let events: _InputLifecycle =
      match \exhaustive\ bind
      | let config: _SenderBind => _SenderListener(this, observer, config)
      | None => observer
      end
    let port = _SenderPort(this, observer, events)
    _route = (_PairedReplay(port, stream, every, turn), None, None)

  be input_completed(old: _InputTurn, next: _InputTurn) =>
    match _route
    | (let s: _PairedReplay, _, _) =>
      s.accept(this, _phase, old, next, _ReplayWaitRecord)
    end

  be input_committed(old: _InputTurn, next: _InputTurn) =>
    match _route
    | (let s: _PairedReplay, _, _) =>
      s.accept(this, _phase, old, next, _ReplayWaitCommit)
    end

  be _step_open(auth: net.TCPConnectAuth, port: U16) =>
    match _route
    | (let s: _CommittedReplay, None, _) =>
      match \exhaustive\ s.step_open()
      | _StepProgress => _step_open(auth, port)
      | let d: _WorkerDecision =>
        try
          let wire = _ReceiverWire(d.binding, d.session)?
          s.connected(_ClientTarget(_OutputClient(auth, port, wire, d, this)))
        else stop_replay("output / invalid session")
        end
      | let err: String => stop_replay(err)
      | None => None
      end
    end

  be attach(auth: net.TCPServerAuth, fd: U32) =>
    // Returning this actor from _on_accept transfers the descriptor even
    // if the output client fails before this message arrives.
    _attached = true
    _socket = net.TCPConnection.server(auth, fd, this, this)
    _ReplayOps.attached(this, _phase)

  be output(client: _OutputClient, turn: _OutputTurn) =>
    match _route
    | (let s: _CommittedReplay, None, let run: _Run) =>
      match \exhaustive\ s.output(client, turn)
      | _ReplayListen => run.connected()
      | let reply: _WorkerReply => _ReplayOps.progress(this, _phase, reply)
      | None => None
      end
    end

  be output_finished(client: _OutputClient, result: _OutputResult) =>
    match _route
    | (let s: _CommittedReplay, None, let run: _Run) =>
      match s.settled(client, result)
      | let report: _ReplayResult =>
        _ReplayOps.retire(this, _phase, _attached)
        run.settled(report)
      end
    end

  be stop(reason: String) => stop_replay(reason)

  fun ref stop_replay(reason: (String | None)) =>
    match _route
    | (let s: _CommittedReplay, None, let run: _Run) =>
      _ReplayOps.retire(this, _phase, _attached)
      let first =
        match reason
        | let err: String => err
        else "input / cancelled"
        end
      match s.stop(first)
      | let report: _ReplayResult => run.settled(report)
      end
    | (let p: _PairedReplay, _, _) => p.stop(this, _phase, _attached, reason)
    else _ReplayOps.stop_session(this, reason)
    end

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_started() =>
    _phase.on_started(this)

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _phase.on_start_failure(this)

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _phase.on_received(this, consume data)
    net.KeepReading

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _phase.on_send_accepted(this, token.id)

  fun ref _on_sent(token: net.SendToken) =>
    _phase.on_sent(this, token.id)

  fun ref _on_unthrottled() =>
    _phase.on_unthrottled(this)

  fun ref _on_timer(token: net.TimerToken) =>
    _phase.on_timer(this, token.id)

  fun ref _on_timer_failure() =>
    _phase.on_timer_failure(this)

  fun ref _on_closed() =>
    _phase.on_closed(this)

  be entity_count_query(client: _StatusClient) =>
    match _route
    | (let s: (_ReplaySession | _ConnectorSession | _CommittedReplay), _, _) =>
      client.entities(s.key_counts())
    else client.dispose()
    end

  be start_reading() =>
    _phase.start_reading(this)

  be _resume() =>
    _phase.resume(this)

  be written() =>
    _phase.written(this)

  be _step_checkpoint() =>
    _phase.step_checkpoint(this)

  be downstream_prepared(cp_id: U64, digest: _Bytes) =>
    _phase.downstream_prepared(this, cp_id, digest)

  be downstream_committed(cp_id: U64) =>
    _phase.downstream_committed(this, cp_id)

  be release_store() =>
    _phase.release_store(this)

  be dispose() =>
    match _route
    | (let _: (_CommittedReplay | _PairedReplay), _, _) => stop_replay(None)
    else _phase.dispose(this)
    end

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    _socket.send(data)

  fun ref arm(): Bool => _deadline.arm(_socket)
  fun ref cancel() => _deadline.cancel(_socket)

  fun ref set_phase(next: _ReplayPhase) => _phase = next
  fun ref mute() => _socket.mute()
  fun ref unmute() => _socket.unmute()
  fun ref close_socket() => _socket.close()
  fun ref hard_close() => _socket.hard_close()
  fun ref arm_deadline(): Bool => _deadline.arm(_socket)
  fun ref cancel_deadline() => _deadline.cancel(_socket)

  fun ref deadline_fired(id: USize): Bool =>
    _deadline.fired_id(id)

  fun ref send_offer(data: Array[ByteSeq] val): Bool =>
    _send.offer(data, this)

  fun ref send_flush(): Bool => _send.flush(this)
  fun ref send_accepted(id: USize) => _send.accepted(id)
  fun ref send_sent(id: USize): Bool => _send.sent(id, this)
  fun ref send_expired(): Bool => _send.expired(false) isnt None

  fun ref send_close() =>
    _send.close()

  fun ref receive_bytes(data: Array[U8] iso) =>
    _frames.receive(consume data)

  fun ref frames_empty(): Bool => _frames.empty()

  fun ref frames_next(): (Array[U8] val | _Oversized | _InvalidHeader | None) =>
    _frames.next()

  fun ref decode_inbound(data: Array[U8] val): (_ReplayInbound | String) =>
    _ReplayWire.decode_inbound(data, _reader)

  fun _view(): _ReplayHandler box =>
    match \exhaustive\ _route
    | (let s: _ReplayHandler box, _, _) => s
    end

  fun ref _session(): _ReplayHandler =>
    match \exhaustive\ _route
    | (let s: _ReplayHandler, _, _) => s
    end

  fun stream_id(): String => _view().stream_id()
  fun completed(): U64 => _view().completed()
  fun should_checkpoint(): Bool => _view().should_checkpoint()
  fun has_unsaved_work(): Bool => _view().has_unsaved_work()
  fun driver_pending(): Bool => _view().driver_pending()

  fun ref flush_windows(): (Bool | String) =>
    match _session()
    | let local: (_ReplaySession | _CommittedReplay) => local.flush_windows()
    else false
    end

  fun ref driver_start(payload: Array[U8] val): _ReplayAction =>
    _session().driver_start(payload)

  fun ref driver_resume(): _ReplayAction => _session().driver_resume()

  fun ref driver_written(): Bool =>
    match _session()
    | let s: (_ReplaySession | _ConnectorSession) => s.driver_written()
    else false
    end

  fun ref driver_close(): (String | None) => _session().driver_close()

  fun ref start_checkpoint(): _ReplayCheckpointStart =>
    match \exhaustive\ _route
    | (let local: _ReplaySession, _, _) => local.start_checkpoint()
    | (let s: _CommittedReplay, _, _) => s.start_checkpoint()
    | (let s: _PairedReplay, _, _) => s.start_checkpoint()
    | (let session: _ConnectorSession, let peer: _CoordConnect, _) =>
      match \exhaustive\ session.begin_prepare()
      | (let cp_id: U64, let pos: U64) =>
        peer.prepare(cp_id, pos, this)
        _ReplayWaitDownstream
      | _DriverBusy => _DriverBusy
      | let reason: String => reason
      end
    end

  fun ref start_local_commit(cp_id: U64, digest: _Bytes): (String | None) =>
    match _session()
    | let session: _ConnectorSession =>
      session.begin_local_commit(cp_id, digest)
    else _invalid()
    end

  fun ref step_checkpoint()
    : (_StepProgress | U64 | _ReplayWaitDownstream | String)
  =>
    match \exhaustive\ _route
    | (let local: _ReplaySession, _, _) => local.step_checkpoint()
    | (let s: _CommittedReplay, _, _) => s.step_checkpoint()
    | (let _: _PairedReplay, _, _) => _invalid()
    | (let session: _ConnectorSession, let peer: _CoordConnect, _) =>
      match \exhaustive\ session.step_local_commit()
      | _StepProgress => _StepProgress
      | (let _: U64, let _: U64) =>
        peer.local_committed()
        _ReplayWaitDownstream
      | let reason: String => reason
      end
    end

  fun ref finish_downstream_commit(cp_id: U64): (U64 | String) =>
    match _session()
    | let session: _ConnectorSession => session.finish_commit(cp_id)
    else _invalid()
    end

  fun _invalid(): String =>
    _Unreachable()
    "checkpoint / write / not coordinated"

  fun ref dispose_session() =>
    match _session()
    | let s: (_ReplaySession | _ConnectorSession) => s.dispose()
    else _Unreachable()
    end

  fun ref write_record(record: _WorkerRecord) =>
    match _session()
    | let s: _CommittedReplay => s.write(record)
    else _Unreachable()
    end

  fun ref write_sink(chunks: Array[ByteSeq] val) =>
    match _route
    | (_, let writer: (_Sink | _CoordConnect), _) =>
      writer.write(chunks, this)
    else _Unreachable()
    end

  fun ref schedule_resume() => _resume()
  fun ref schedule_checkpoint_step() => _step_checkpoint()

  fun ref notify_ready() =>
    match \exhaustive\ _route
    | (let s: _PairedReplay, _, _) => s.ready()
    | (_, _, let run: _Run) => run.ready()
    end

  fun ref notify_end_input(count: U64) =>
    match \exhaustive\ _route
    | (let s: _PairedReplay, _, _) => s.finish(this)
    | (_, _, let run: _Run) => run.end_input(count)
    end

  fun ref notify_store_released() =>
    match _route
    | (_, _, let run: _Run) => run.store_released()
    else _Unreachable()
    end

  fun ref notify_failed(reason: String) =>
    match _route
    | (_, _, let run: _Run) => run.failed(reason)
    else _Unreachable()
    end
