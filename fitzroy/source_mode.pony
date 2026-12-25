primitive Plain
  """
  Source mode for a plain TCP source without checkpointing or recovery.
  """

primitive Replayable
  """
  Source mode for a cooperating replayable TCP source that supports
  checkpointing and recovery.
  """

type SourceMode is (Plain | Replayable)
  """
  Compile-time source mode separating plain TCP pipelines from replayable
  pipelines.
  """
