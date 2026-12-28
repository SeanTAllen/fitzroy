use net = "net"

interface tag _SenderAddress
  be input_listening(source: _ReplaySource, port: U16)

class val _SenderBind
  let auth: net.TCPListenAuth
  let host: String
  let port: U16
  let address: _SenderAddress

  new val create(
    auth': net.TCPListenAuth,
    host': String,
    port': U16,
    address': _SenderAddress)
  =>
    auth = auth'
    host = host'
    port = port'
    address = address'
