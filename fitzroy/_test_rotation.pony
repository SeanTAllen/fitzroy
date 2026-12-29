use pt = "pony_test"

class \nodoc\ _PaneTrace
  var text: String = ""

primitive \nodoc\ _CollectPanes is Aggregation[String, String, _PaneTrace]
  fun name(): String => "Collect"

  fun initial_accumulator(): _PaneTrace => _PaneTrace

  fun update(input: String, acc: _PaneTrace) =>
    acc.text = acc.text + input

  fun combine(left: _PaneTrace box, right: _PaneTrace box): _PaneTrace =>
    let acc = _PaneTrace
    acc.text = left.text + right.text
    acc

  fun output(key: String, last: U64, acc: _PaneTrace box): String =>
    last.string() + "/" + acc.text

// Keep every pane, including empty ones. Rotate one slide at a time
// to check the sparse implementation against Wallaroo's window order.
class \nodoc\ _DenseWindows
  let _width: U64
  let _slide: U64
  let _pane: U64
  let _span: U64
  embed _starts: Array[U64] = Array[U64]
  embed _values: Array[String] = Array[String]
  var _first: USize = 0

  new create(width: U64, slide: U64, delay: U64, first: U64, offset: U64) =>
    _width = width
    _slide = slide
    var size = slide
    while ((width % size) != 0) or ((slide % size) != 0) do
      size = size - 1
    end
    _pane = size
    var rounded: U64 = 0
    while rounded < delay do rounded = rounded + slide end
    _span = width + rounded
    let origin = first - first.min(rounded + offset)
    var distance: U64 = 0
    while distance < _span do
      _starts.push(origin + distance)
      _values.push("")
      distance = distance + size
    end

  fun ref apply(input: String, event: U64, watermark: U64): Array[String] ? =>
    let results = Array[String]
    let first = _starts(_first)?
    let before = event < (first + _span)
    if before then _place(input, event)? end
    let newest = _starts((_first + (_starts.size() - 1)) % _starts.size())?
    let shift =
      if watermark > (newest + _span) then watermark - (newest + _span)
      else U64(0)
      end
    while (_starts(_first)? + _span) <= watermark do
      let start = _starts(_first)?
      var text: String = ""
      var i: USize = 0
      while (i.u64() * _pane) < _width do
        text = text + _values((_first + i) % _values.size())?
        i = i + 1
      end
      results.push(((start + _width) - 1).string() + "/" + text)
      var moved: U64 = 0
      while moved < _slide do
        _starts(_first)? = start + _span + shift + moved
        _values(_first)? = ""
        _first = (_first + 1) % _starts.size()
        moved = moved + _pane
      end
    end
    if not before then _place(input, event)? end
    results

  fun ref _place(input: String, event: U64) ? =>
    let start = _starts(_first)?
    if event < start then return end
    let index = (_first + ((event - start) / _pane).usize()) % _starts.size()
    _values(index)? = _values(index)? + input

class \nodoc\ iso _TestSlideRotation is pt.UnitTest
  fun name(): String => "windows/sliding/rotation"

  fun apply(h: pt.TestHelper) ? =>
    let events: Array[U64] val =
      [100; 99; 97; 100; 101; 106; 104; 115; 107; 120; 123; 500; 499; 520]
    var width: U64 = 1
    while width <= 11 do
      var slide: U64 = 1
      while slide <= width do
        for delay in [as U64: 0; 1; 10].values() do
          _compare(h, width, slide, delay, events, 0)?
          _compare(h, width, slide, delay, events, width / 2)?
        end
        slide = slide + 1
      end
      width = width + 1
    end

    // The source clock includes the first event in its watermark.
    let jumps = Array[U64]
    jumps.push(4_864)
    var mark: U64 = 4_863
    while mark < 5_563 do
      mark = mark + 25
      jumps.push(mark)
    end
    for next in
      [ as U64: 5_573; 5_583; 5_593; 10_901; 10_907; 10_912
        10_918; 10_924; 10_929; 10_935].values()
    do
      jumps.push(next)
    end
    _compare(h, 50, 25, 3_000, jumps, 0)?

    // Cross the storage cutoff with the same out-of-order events.
    let shuffled = Array[U64]
    shuffled.push(0)
    var i: U64 = 0
    while i < 140 do
      let stamp = (i * 97) % 2_047
      shuffled.push(stamp)
      if (i % 3) == 0 then shuffled.push(stamp) end
      i = i + 1
    end
    for next in [as U64: 2_049; 1_444; 2_500; 4_100; 12_000; 11_999].values() do
      shuffled.push(next)
    end
    _compare(h, 2_048, 1_023, 0, shuffled, 0)?
    _compare(h, 2_049, 1_024, 0, shuffled, 0)?

  fun _compare(
    h: pt.TestHelper,
    width: U64,
    slide: U64,
    delay: U64,
    events: Array[U64] box,
    offset: U64)
    ?
  =>
    var mark = events(0)?
    let reference = _DenseWindows(width, slide, delay, mark, offset)
    let spec = Fitzroy.range_windows(width).with_delay(delay)
      .with_slide(slide).over(_CollectPanes)
    let timing = _WindowTiming(width, slide, delay)
    let state =
      _Sliding[String, String, _PaneTrace]("a", spec, timing, mark, offset)
    let output = _WindowOutput[String](_Write[String](_Text))
    for (index, event) in events.pairs() do
      mark = mark.max(event)
      let input: String val = index.string() + ","
      let expected = reference(input, event, mark)?
      let result = state.receive(input, event, mark, _DropLate, output, 1)
      _SlideResults(h, result, expected)?
    end
    let final = reference("", mark, mark + timing.horizon)?
    _SlideResults(h, state.swept(mark, true, output), final)?

primitive \nodoc\ _WideCount is Aggregation[String, String, Any ref]
  fun name(): String => "WideCount"

  fun initial_accumulator(): Any ref => _PaneTrace

  fun update(input: String, acc: Any ref) =>
    try (acc as _PaneTrace).text = input else _Unreachable() end

  fun combine(left: Any box, right: Any box): Any ref =>
    let total = _PaneTrace
    total.text =
      try (left as _PaneTrace box).text + (right as _PaneTrace box).text
      else "unexpected accumulator"
      end
    total

  fun output(key: String, last: U64, acc: Any box): String =>
    try (acc as _PaneTrace box).text else "unexpected accumulator" end

class \nodoc\ iso _TestSlideWide is pt.UnitTest
  fun name(): String => "windows/sliding/wide-accumulator"

  fun apply(h: pt.TestHelper) =>
    let ring =
      _Ring[String, String, Any ref](_WideCount, _WindowTiming(3, 1, 0))
    ring.update(1, "middle")
    (_, let total) = ring.fold(0, 0, _WideCount.initial_accumulator(), 64)
    h.assert_eq[String]("middle", _WideCount.output("", 2, total))
    h.assert_true(ring.occupied())
