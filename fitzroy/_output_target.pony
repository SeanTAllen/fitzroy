interface _OutputTarget
  fun identity(): Any tag
  fun ref record(r: _WorkerRecord)
  fun ref prepare(p: _WorkerPrepare)
  fun ref commit(c: _WorkerCommit)
  fun ref finish(f: _WorkerFinish)
  fun ref cancel()

class _ClientTarget is _OutputTarget
  let _client: _OutputClient

  new create(client: _OutputClient) => _client = client

  fun identity(): Any tag => _client
  fun ref record(r: _WorkerRecord) => _client.record(r.turn, r.frame, r.chunks)

  fun ref prepare(p: _WorkerPrepare) =>
    _client.prepare(p.turn, p.cp, p.position)

  fun ref commit(c: _WorkerCommit) => _client.commit(c.turn, c.decision)
  fun ref finish(f: _WorkerFinish) => _client.finish(f.turn, f.position)
  fun ref cancel() => _client.dispose()
