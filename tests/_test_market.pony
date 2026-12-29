use buffered = "buffered"
use market = "../examples/market_spread"
use pt = "pony_test"
use time = "time"

primitive \nodoc\ _MarketBytes
  fun order(): String =>
    "\x01\x02\x00\x00\x01\x02ID1234  AA" +
      "\x40\x00\x00\x00\x00\x00\x00\x00" +
      "\x40\x24\x00\x00\x00\x00\x00\x00" +
      "20160902-16:00:16.000"

  fun quote(bid: F64, offer: F64): String =>
    let writer = buffered.Writer
    writer.write("\x02  AA20160902-16:00:16.000")
    writer.f64_be(bid)
    writer.f64_be(offer)
    String.from_array(_WireBytes(writer.done()))

class \nodoc\ iso _TestMarket is pt.UnitTest
  fun name(): String => "market/decisions"

  fun apply(h: pt.TestHelper) ? =>
    let raw = _MarketBytes.order()
    let buy: String val = "\x01\x01" + raw.trim(2)
    h.assert_eq[String]("  AA", market.Orders.decode(buy.array())?.symbol)
    let invalid: Array[String] val =
      [ raw.trim(0, 52); raw + "x"; "\x02" + raw.trim(1)
        "\x01\x03" + raw.trim(2) ]
    for item in invalid.values() do
      h.assert_error({()? => market.Orders.decode(item.array())? })
    end
    let quote = _MarketBytes.quote(10, 11)
    let malformed: Array[String] val =
      [quote.trim(0, 41); quote + "x"; "\x01" + quote.trim(1)]
    for item in malformed.values() do
      h.assert_error({()? => market.Quotes.decode(item.array())? })
    end
    let order = market.Orders.decode(_MarketBytes.order().array())?
    h.assert_eq[String]("  AA", market.Orders(order))
    let state = market.CheckMarketData.initial_state()
    let unknown = market.CheckMarketData(order, state) as market.Rejection
    h.assert_eq[F64](0, unknown.bid)
    h.assert_eq[F64](0, unknown.offer)
    _quote(h, state, 10, 10.01)?
    h.assert_true(market.CheckMarketData(order, state) is None)
    _quote(h, state, 39.0 / 64, 41.0 / 64)?
    h.assert_true(market.CheckMarketData(order, state) isnt None)
    _quote(h, state, 0.1, 0.12)?
    let relative = market.CheckMarketData(order, state) as market.Rejection
    h.assert_eq[F64](0.12, relative.offer)
    _quote(h, state, 10, 10.0625)?
    let before = time.Time.now()._1.u64()
    let rejected = market.CheckMarketData(order, state) as market.Rejection
    let encoded = _WireBytes(market.Encode(rejected, buffered.Writer))
    let expected: String val =
      "\x00\x00\x00\x37" + _MarketBytes.order().trim(1, 32) +
        "\x40\x24\x00\x00\x00\x00\x00\x00" +
        "\x40\x24\x20\x00\x00\x00\x00\x00"
    h.assert_eq[USize](59, encoded.size())
    h.assert_eq[String](expected, String.from_array(encoded.trim(0, 51)))
    let bits = encoded.read_u64(51)?
    let stamp = ifdef littleendian then bits.bswap() else bits end
    h.assert_eq[U64](rejected.timestamp, stamp)
    let seconds = stamp / 1_000_000_000
    h.assert_true((before <= seconds) and (seconds <= time.Time.now()._1.u64()))
    let one = market.OnlyRejections(rejected)
    h.assert_true(one.next()? is rejected)
    h.assert_false(one.has_next())
    h.assert_false(market.OnlyRejections(None).has_next())

  fun _quote(h: pt.TestHelper, state: market.SymbolData, bid: F64, offer: F64) ?
  =>
    let quote = market.Quotes.decode(_MarketBytes.quote(bid, offer).array())?
    h.assert_eq[String]("  AA", market.Quotes(quote))
    h.assert_true(market.CheckMarketData(quote, state) is None)
