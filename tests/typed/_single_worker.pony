use f = "fitzroy"
use files = "files"

interface \nodoc\ val _SingleWorker
  fun init_committed_application(
    env: Env,
    name: String,
    app: f.CommittedApplication,
    directory: files.FilePath,
    revision: String)

  fun build_committed_application(
    env: Env,
    name: String,
    app: f.CommittedApplication,
    checkpoint: f.CheckpointConfig,
    lineage: String,
    receiver_port: U16)
