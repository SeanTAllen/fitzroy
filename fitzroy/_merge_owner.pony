interface tag _MergeOwner
  be bound(side: _InputSide, port: String)
  be started(side: _InputSide, source: _MergeSource)
  be frame(side: _InputSide, data: _Bytes)
  be ended(side: _InputSide)
  be failed(reason: String)
