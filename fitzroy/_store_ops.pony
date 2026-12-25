interface ref _StoreOps
  fun ref after_write(): (String | None)
  fun ref after_sync(): (String | None)
  fun ref after_rename(): (String | None)
  fun ref after_publish(): (String | None)
