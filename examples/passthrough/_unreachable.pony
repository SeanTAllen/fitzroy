use @pony_os_stderr[Pointer[U8]]()
use @fprintf[I32](stream: Pointer[U8] tag, fmt: Pointer[U8] tag, ...)
use @exit[None](status: I32)

primitive _Unreachable
  fun apply(loc: SourceLoc = __loc) =>
    @fprintf(
      @pony_os_stderr(),
      ("Fitzroy invariant failed at %s:%s. Report this at " +
        "https://github.com/SeanTAllen/fitzroy/issues\n").cstring(),
      loc.file().cstring(),
      loc.line().string().cstring())
    @exit(1)
