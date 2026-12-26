use m = "msgpack"
use net = "net"

type _ReceiverResult is (_ReceiverConfirmed | _ReceiverFailure | String)

interface _ReceiverSocket
  fun ref send(data: (ByteSeq | ByteSeqIter)): net.SendResult
  fun ref close()
  fun ref hard_close()

interface _ReceiverPort
  fun ref socket(): _ReceiverSocket
  fun ref finished(result: _ReceiverResult)

// _Link checks for a suffix after decode. Leave the ledger untouched until
// that check succeeds. The session still checks each message's own limit.
primitive _ReceiverBody is _LinkCodec[Array[ByteSeq] val, _Bytes]
  fun limit(): USize => _ReceiverProtocol.hello()
  fun encode(control: Array[ByteSeq] val): Array[ByteSeq] val => control
  fun decode(data: _Bytes, reader: m.ZeroCopyReader): _Bytes => data
  fun allow_pipelined(message: _Bytes): Bool => false

type _ReceiverLink is _Link[Array[ByteSeq] val, _Bytes]

primitive _AwaitConnection
primitive _AwaitGreeting

type _TransportPhase is
  ( _AwaitConnection
  | _AwaitGreeting
  | _ReceiverWait
  | _ReceiverFailure
  | _ReceiverConfirmed )

primitive _ReceiverDeadline
  fun apply(phase: _TransportPhase): (U64 | None) =>
    match \exhaustive\ phase
    | _AwaitConnection | _AwaitLive => None
    // After YES the worker must save its decision before sending COMMIT.
    | _AwaitCommit => U64(300)
    | _AwaitGreeting | _AwaitDecision | _AwaitConfirmation
    | _ReceiverConfirmed | let _: _ReceiverFailure => U64(30)
    end
