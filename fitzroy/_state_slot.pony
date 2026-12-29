primitive _SlotMissingCodec
primitive _SlotEmptySchema
primitive _SlotEncodeFailed
primitive _SlotTooManyBuffers
primitive _SlotValueTooLarge
primitive _SlotKeyTooLarge
primitive _SlotDecodeFailed
primitive _SlotDuplicateKey
primitive _SlotKeyLimit
primitive _SlotOrderError
primitive _SlotEnd
primitive _SlotSkip

type _SlotSchemaError is (_SlotMissingCodec | _SlotEmptySchema)

type _SlotEntryError is
  ( _SlotKeyTooLarge | _SlotEncodeFailed | _SlotTooManyBuffers
    | _SlotValueTooLarge | _SlotOrderError )

type _SlotLoadError is
  ( _SlotMissingCodec | _SlotOrderError | _SlotKeyTooLarge
    | _SlotValueTooLarge | _SlotDuplicateKey | _SlotKeyLimit
    | _SlotDecodeFailed )

interface ref _SlotEntries
  // Returns a flat 3-tuple to avoid per-entry tuple boxing. Check the
  // third element before reading key or chunks; do not mutate the owning
  // stage while iterating.
  fun ref next()
    : (String, Array[ByteSeq] val,
      (_SlotEntryError | _SlotEnd | _SlotSkip | None))

interface ref _StateSlot
  fun position(): USize
  fun name(): String
  fun limit(): USize
  fun schema(): (String | _SlotSchemaError)
  fun size(): USize
  fun entries(): (_SlotEntries | _SlotMissingCodec)
  // Call only before live processing; callers supply independently backed
  // key and data buffers.
  fun ref load(key: String, data: _Bytes): (_SlotLoadError | None)
