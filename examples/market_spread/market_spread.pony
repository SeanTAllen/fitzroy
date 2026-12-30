"""
Compare orders with quotes for the same symbol. Send rejected orders
to one TCP sink. The wire format follows Wallaroo's Market Spread.
"""
use buffered = "buffered"
use f = "fitzroy"
use iter = "itertools"
use time = "time"

actor Main
  new create(env: Env) =>
    try
      let status =
        if (env.args.size() == 4) and (env.args(2)? == "status") then
          let text = env.args(3)?
          let number = text.u16()?
          if number.string() != text then error end
          number
        elseif env.args.size() != 2 then error
        end
      let arg = env.args(1)?
      let port = arg.u16()?
      if (port == 0) or (port.string() != arg) then error end
      let orders = f.TCPSourceConfig[Order].u32_be(Orders, "127.0.0.1", 0)
      let quotes = f.TCPSourceConfig[Quote].u32_be(Quotes, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[Rejection](Encode, "127.0.0.1", port)
      let left = f.Fitzroy.source[Order]("Orders", orders).key_by(Orders)
      let right = f.Fitzroy.source[Quote]("Nbbo", quotes).key_by(Quotes)
      let app = left.merge[Quote](right)
        .to[(Rejection | None), SymbolData](CheckMarketData, 4_096)
        .to[Rejection](OnlyRejections, 1)
        .to_sink(output)
      match status
      | let requested: U16 =>
        f.Fitzroy.build_merged_application_with_status(
          env, "Market Spread", app, requested)
      else f.Fitzroy.build_merged_application(env, "Market Spread", app)
      end
    else
      env.err.print("usage: market_spread SINK_PORT [status PORT]")
      env.exitcode(1)
    end

class val Order
  """
  Keep the original side, account, ID, symbol, quantity and price
  bytes for the rejection message.
  """
  let symbol: String
  let fields: Array[U8] val

  new val _create(body: Array[U8] val) =>
    symbol = String.from_array(body.trim(12, 16))
    fields = body.trim(1, 32)

primitive Orders
  """
  Decode orders and select their four-byte symbols.
  """
  fun decode(body: Array[U8] val): Order ? =>
    """
    Check the type, side and size. Keep the original order fields.
    """
    if (body.size() != 53) or (body(0)? != 1) then error end
    let side = body(1)?
    if (side != 1) and (side != 2) then error end
    Order._create(body)

  fun apply(order: Order): String =>
    """
    Select the symbol with its original padding.
    """
    order.symbol

class val Quote
  """
  The bid and offer for one symbol.
  """
  let symbol: String
  let bid: F64
  let offer: F64

  new val _create(symbol': String, bid': F64, offer': F64) =>
    symbol = symbol'
    bid = bid'
    offer = offer'

primitive Quotes
  """
  Decode quotes and select their four-byte symbols.
  """
  fun decode(body: Array[U8] val): Quote ? =>
    """
    Check the type and size. Read the symbol, bid and offer.
    """
    if (body.size() != 42) or (body(0)? != 2) then error end
    let symbol = String.from_array(body.trim(1, 5))
    Quote._create(symbol, _price(body, 26)?, _price(body, 34)?)

  fun _price(body: Array[U8] val, offset: USize): F64 ? =>
    let bits = body.read_u64(offset)?
    F64.from_bits(ifdef littleendian then bits.bswap() else bits end)

  fun apply(quote: Quote): String =>
    """
    Select the symbol with its original padding.
    """
    quote.symbol

class SymbolData
  """
  Reject orders until the first quote arrives.
  """
  var reject: Bool = true
  var bid: F64 = 0
  var offer: F64 = 0

class val Rejection
  """
  The rejected order, last prices and decision time in Unix nanoseconds.
  """
  let order: Order
  let bid: F64
  let offer: F64
  let timestamp: U64

  new val _create(order': Order, bid': F64, offer': F64) =>
    order = order'
    bid = bid'
    offer = offer'
    (let seconds, let nanos) = time.Time.now()
    timestamp = (seconds.u64() * 1_000_000_000) + nanos.u64()

primitive CheckMarketData is
  f.StateComputation[(Order | Quote), (Rejection | None), SymbolData]
  """
  Reject orders when the spread reaches 0.05 or 5% of the midpoint.
  """
  fun name(): String => "Check Market Data"

  fun initial_state(): SymbolData => SymbolData

  fun apply(input: (Order | Quote), state: SymbolData): (Rejection | None) =>
    match \exhaustive\ input
    | let quote: Quote =>
      state.bid = quote.bid
      state.offer = quote.offer
      let spread = quote.offer - quote.bid
      let mid = (quote.bid + quote.offer) / 2
      state.reject = (spread >= 0.05) or ((spread / mid) >= 0.05)
      None
    | let order: Order =>
      if state.reject then Rejection._create(order, state.bid, state.offer) end
    end

primitive OnlyRejections is
  f.StatelessComputation[(Rejection | None), Rejection]
  """
  Skip quotes and accepted orders.
  """
  fun name(): String => "Only Rejections"

  fun apply(input: (Rejection | None)): Iterator[Rejection] =>
    iter.Iter[Rejection].maybe(input)

primitive Encode
  """
  Write a length prefix and a 55-byte rejection body.
  """
  fun apply(result: Rejection, writer: buffered.Writer): Array[ByteSeq] val =>
    """
    Copy the order fields and append both prices and the decision time.
    """
    writer.u32_be(55)
    writer.write(result.order.fields)
    writer.f64_be(result.bid)
    writer.f64_be(result.offer)
    writer.u64_be(result.timestamp)
    writer.done()
