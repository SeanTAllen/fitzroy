interface tag _Written
  be written()

interface tag _Writer
  be write(output: Array[ByteSeq] val, source: _Written)

interface tag _SinkOwner
  be connected()
  be failed(reason: String)
  be drained()
