interface ref _CountEntries is _SlotEntries
  fun ref count_step(position: U64): (USize | _SlotOrderError | None)
