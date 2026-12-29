interface tag _ExtraOwner
  be extra_listened(port: U16)
  be extra_ready()
  be extra_closed()
  be failed(reason: String)
