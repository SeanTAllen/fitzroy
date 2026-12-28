use m = "msgpack"
use net = "net"

type _OutputProgress is
  (_OutputReady | _OutputCredited | _OutputPrepared | _OutputCommitted)

// Each event permits one command. Two consecutive credits have the same
// value, so the owner must return the turn itself with the command.
class val _OutputTurn
  let event: _OutputProgress

  new val create(event': _OutputProgress) => event = event'

primitive _OutputFinished
primitive _OutputCancelled

type _OutputResult is
  ( _OutputFinished | _OutputCancelled | _OutputFailure
  | net.ConnectionFailureReason | String )

interface tag _OutputObserver
  be output(client: _OutputClient, turn: _OutputTurn)
  be output_finished(client: _OutputClient, result: _OutputResult)

interface _OutputPort
  fun ref socket(): _ReceiverSocket
  fun ref progress(turn: _OutputTurn)
  fun ref finished(result: _OutputResult)

primitive _OutputBody is _LinkCodec[Array[ByteSeq] val, _Bytes]
  fun limit(): USize => _ReceiverProtocol.reply()
  fun encode(control: Array[ByteSeq] val): Array[ByteSeq] val => control
  fun decode(data: _Bytes, reader: m.ZeroCopyReader): _Bytes => data
  fun allow_pipelined(message: _Bytes): Bool => false

primitive _OutputDeadline
  fun connect_ms(): U64 => 30_000

  // Reconciliation and publication can require several disk syncs.
  fun reply(): U64 => 300
  fun close(): U64 => 30
