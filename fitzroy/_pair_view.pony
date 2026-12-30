type _PairQuery is (_ClusterQuery | _SourceIdsQuery | _EntityCountQuery)

interface box _PairView
  fun status(): _StatusPhase
  fun source_id(): ((String, Bool) | None)
  fun key_counts(): (Array[USize] val | _CountsUnavailable)

primitive _BeforePair
  fun status(): _StatusPhase => _Uninitialized
  fun source_id(): None => None
  fun key_counts(): _CountsUnavailable => _CountsUnavailable

primitive _PairReply
  fun apply(client: _StatusClient, request: _PairQuery, worker: _PairView) =>
    let phase = worker.status()
    if phase is _Finished then
      client.dispose()
      return
    end
    match \exhaustive\ request
    | _ClusterQuery => client.reply(phase, true)
    | _SourceIdsQuery => client.sources(worker.source_id())
    | _EntityCountQuery => client.entities(worker.key_counts())
    end
