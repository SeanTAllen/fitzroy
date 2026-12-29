use files = "files"

primitive EmptyRevision
  """
  MakeCheckpointConfig returns this error when the application revision string
  is empty.
  """
  fun string(): String iso^ =>
    """
    Return a human-readable description of this error.
    """
    "empty application revision".clone()

primitive ZeroCheckpointInterval
  """
  MakeCheckpointConfig returns this error when the checkpoint frame interval is
  zero.
  """
  fun string(): String iso^ =>
    """
    Return a human-readable description of this error.
    """
    "checkpoint interval must be positive".clone()

type CheckpointConfigError is (EmptyRevision | ZeroCheckpointInterval)
  """
  Error that MakeCheckpointConfig returns when checkpoint configuration is
  invalid.
  """

class val CheckpointConfig
  """
  Configuration for checkpointing and recovery. Create a
  CheckpointConfig with MakeCheckpointConfig.

  Give each application a nonempty revision. Change the revision when a
  callback changes how it interprets input or updates state.

  Fitzroy writes checkpoints as unencrypted mode 0600 files with an unkeyed
  SHA-256 digest for corruption detection. The replay TCP connection runs
  unencrypted. Use a trusted host and trusted network. The checkpoint
  directory must be private to one worker. It must already exist.
  It must not be a symlink. It must grant
  FileLookup, FileRead, FileWrite, FileCreate, FileRemove, FileRename,
  FileStat, FileSync, and FileChmod.

  The filesystem must support non-blocking exclusive flock on directories
  and regular files. For recovery after a crash during lock creation,
  the process umask must permit owner read and write access.
  For a raw TCP sink, Fitzroy rejects a directory with files reserved
  for the receiver (receiver, receiver.init, receiver.lock, receiver.tmp)
  or committed output (output.init, output.lock, output.tmp, output.epoch,
  output.current, output.pending). It also rejects files reserved for a
  pair of workers with committed output (pair.connector.init,
  pair.listener.init, pair.lock, pair.tmp, pair.epoch, pair.current,
  pair.pending, pair.prepared). The archive root marker archive.id also
  prevents startup. Keep workers out of the generations inside the archive.
  A single worker with a committed sink uses the prefix "output."
  for its files.
  Provision its directory with Fitzroy.init_committed_application.
  A pair uses the prefix "pair." in both directories. Provision each role
  with Fitzroy.init_committed_connector or Fitzroy.init_committed_listener.
  Keep receiver, raw checkpoint and committed worker directories separate.

  Fitzroy saves a checkpoint after every every_frames completed input frames.
  On each checkpoint, Fitzroy serializes all keyed state and syncs both the
  checkpoint file and directory while input processing pauses. On a clean
  stream end, Fitzroy saves a final checkpoint when completed frames remain
  unsaved.
  """
  let _dir: files.FilePath
  let _rev: String
  let _interval: U64

  new val _create(
    directory': files.FilePath,
    revision': String,
    every_frames': U64)
  =>
    _dir = directory'
    _rev = revision'
    _interval = every_frames'

  fun _directory(): files.FilePath => _dir
  fun _revision(): String => _rev
  fun _every_frames(): U64 => _interval

primitive MakeCheckpointConfig
  """
  Construct a validated CheckpointConfig. MakeCheckpointConfig checks that
  revision is nonempty and every_frames is positive. At launch,
  Fitzroy.build_recoverable_application verifies that the directory exists, is
  not a symlink, and grants the required file capabilities.
  Fitzroy locks the directory and checks for the files that CheckpointConfig
  lists as reserved for the receiver, committed output or the archive root.
  If it finds any of these files, it stops before it locks the worker file.
  Otherwise it acquires that lock before it releases the directory lock.

  For a committed sink, use the directory and revision from initialization.
  Fitzroy.build_committed_application checks the stored job and lineage.
  Fitzroy.build_committed_pair checks the job, role and cluster ID.
  You can change every_frames on restart. Use the same value on both
  workers in a pair.
  """
  fun apply(
    directory: files.FilePath,
    revision: String,
    every_frames: U64)
    : (CheckpointConfig | CheckpointConfigError)
  =>
    """
    Return a CheckpointConfig when revision is nonempty and every_frames is
    positive, or a CheckpointConfigError otherwise.
    """
    if revision.size() == 0 then return EmptyRevision end
    if every_frames == 0 then return ZeroCheckpointInterval end
    CheckpointConfig._create(directory, revision, every_frames)
