interface ref _AttemptObserver
  fun ref attempt_writer(fd: _OwnedFD): (_RawWriter | None)
