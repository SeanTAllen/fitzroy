primitive _ReplayWaitDownstream
primitive _ReplayWaitRecord
primitive _ReplayWaitCommit

type _ReplayCheckpointStart is
  (_ReplayWaitDownstream | _ReplayWaitCommit | _DriverBusy | String | None)

type _ReplayAction is (_Action | _WorkerRecord | _ReplayWaitRecord)

interface ref _ReplayContext
  fun ref set_phase(next: _ReplayPhase)
  fun ref mute()
  fun ref unmute()
  fun ref close_socket()
  fun ref hard_close()
  fun ref arm_deadline(): Bool
  fun ref cancel_deadline()
  fun ref deadline_fired(id: USize): Bool
  fun ref send_offer(data: Array[ByteSeq] val): Bool
  fun ref send_flush(): Bool
  fun ref send_accepted(id: USize)
  fun ref send_sent(id: USize): Bool
  fun ref send_expired(): Bool
  fun ref send_close()
  fun ref receive_bytes(data: Array[U8] iso)
  fun ref frames_empty(): Bool
  fun ref frames_next(): (Array[U8] val | _Oversized | _InvalidHeader | None)
  fun ref decode_inbound(data: Array[U8] val): (_ReplayInbound | String)
  fun stream_id(): String
  fun completed(): U64
  fun should_checkpoint(): Bool
  fun has_unsaved_work(): Bool
  fun driver_pending(): Bool
  fun ref flush_windows(): (Bool | String)

  fun ref driver_start(payload: Array[U8] val): _ReplayAction
  fun ref driver_resume(): _ReplayAction
  fun ref driver_written(): Bool
  fun ref driver_close(): (String | None)

  fun ref start_checkpoint(): _ReplayCheckpointStart

  fun ref start_local_commit(cp_id: U64, digest: _Bytes): (String | None)

  fun ref step_checkpoint()
    : (_StepProgress | U64 | _ReplayWaitDownstream | String)

  fun ref finish_downstream_commit(cp_id: U64): (U64 | String)
  fun ref stop_replay(reason: (String | None))
  fun ref write_record(record: _WorkerRecord)
  fun ref dispose_session()
  fun ref write_sink(output: Array[ByteSeq] val)
  fun ref schedule_resume()
  fun ref schedule_checkpoint_step()
  fun ref notify_ready()
  fun ref notify_end_input(count: U64)
  fun ref notify_store_released()
  fun ref notify_failed(reason: String)
