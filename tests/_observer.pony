interface tag _Observer
  be output(prefix: String)
  be finished(status: _Status, out: String, err: String, overflow: Bool)
