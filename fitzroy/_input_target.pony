// Each turn permits at most one request. After the connector validates
// COMMITTED, it grants a new turn at the same position.
class val _InputTurn
  let position: U64

  new val create(position': U64) => position = position'

// Deliver these messages asynchronously. Cancellation requires a final
// settlement even when the sender has yet to connect.
interface _InputTarget
  fun identity(): Any tag
  fun ref completed(turn: _InputTurn)
  fun ref committed(turn: _InputTurn)
  fun ref cancel()
