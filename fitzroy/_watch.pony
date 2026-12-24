use time = "time"

interface tag _Watch
  be expired(timer: time.Timer tag, fired: Bool)
