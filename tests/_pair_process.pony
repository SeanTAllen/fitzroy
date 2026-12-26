use proc = "process"

interface \nodoc\ _PairProcess
  fun ref dispose()
  fun ref done_writing()

class \nodoc\ _PairMonitor is _PairProcess
  let _process: proc.ProcessMonitor

  new create(process: proc.ProcessMonitor) => _process = process

  fun ref dispose() => _process.dispose()
  fun ref done_writing() => _process.done_writing()
