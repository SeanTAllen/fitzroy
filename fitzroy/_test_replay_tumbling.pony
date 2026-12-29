use pt = "pony_test"

class \nodoc\ iso _TestReplayTumbling is pt.UnitTest
  fun name(): String => "windows/replay/tumbling"

  fun apply(h: pt.TestHelper) ? =>
    let policies: Array[LateDataPolicyValue] val =
      [_DropLate; _FireLate; _PlaceLate]
    for policy in policies.values() do
      _compare(h, policy)?
      _jump(h, policy)?
    end
    _delayed(h)?
    _boundary(h)?

  fun _compare(h: pt.TestHelper, policy: LateDataPolicyValue) ? =>
    let windows = Fitzroy.range_windows(10).aligned().over(_WindowCount)
    let plain = _Tumbling[String, String, _Counter]("a", windows, 0, 0)
    let app = _PaneFixture.app(10, 10, policy)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    var live: _Driver = spec.bind()
    var watermark: U64 = 0
    for input in ["0"; "9"; "10"; "11"; "1"; "55"; "54"; "65"].values() do
      let event = input.u64()?
      watermark = watermark.max(event)
      (let closed, let late) = plain(input, event, watermark, policy)
      let expected = Array[String]
      match closed
      | let value: String => expected.push(value)
      end
      match late
      | let value: String => expected.push(value)
      end
      h.assert_array_eq[String](expected, _CollectOutputs(h, live, input)?)
      live = _PaneFixture.restart(h, spec, live)?
    end
    let last = _PaneFixture.flush(h, live)?
    h.assert_eq[String]("a/74/2,", last)
    h.assert_eq[String]((plain.flush() as String) + ",", last)
    let ended = _PaneFixture.restart(h, spec, live)?
    h.assert_true((ended.windows() as _FinalWindow).finalized())

  fun _jump(h: pt.TestHelper, policy: LateDataPolicyValue) ? =>
    let app = _PaneFixture.app(10, 10, policy)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = spec.bind()
    _Drain(h, live, "10", [])?
    _Drain(h, live, "100", [])?
    let next = _PaneFixture.restart(h, spec, live)?
    if policy is _FireLate then
      _Drain(h, next, "1", ["a/19/2"; "a/1/1"])?
    else
      _Drain(h, next, "1", ["a/19/2"])?
    end
    let fresh = _PaneFixture.restart(h, spec, next)?
    let expected =
      if policy is _PlaceLate then "a/109/1,b/109/3,"
      else "b/109/3,"
      end
    h.assert_eq[String](expected, _PaneFixture.flush(h, fresh)?)

  fun _delayed(h: pt.TestHelper) ? =>
    // A one-nanosecond delay rounds up to a full ten-nanosecond slide.
    let app = _PaneFixture.app(10, 10 where delay = 1)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = spec.bind()
    _Drain(h, live, "0", [])?
    _Drain(h, live, "19", [])?
    let next = _PaneFixture.restart(h, spec, live)?
    _Drain(h, next, "9", [])?
    _Drain(h, next, "20", ["a/9/2"])?
    let fresh = _PaneFixture.restart(h, spec, next)?
    h.assert_eq[String]("a/19/2,a/29/2,", _PaneFixture.flush(h, fresh)?)
    let image = _CaptureImage
    _FinishSnap(h, _Checkpoint.snapshot(next, image) as _Snapshot)?
    let other = _PaneFixture.app(10, 5 where delay = 10)
      ._checkpoint_spec("A", "1") as _CheckpointSpec
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _Checkpoint.restore(other, _ReadImage(image.data(), 7)) as String)

  fun _boundary(h: pt.TestHelper) ? =>
    let spec = _PaneFixture.app(10, 10)._checkpoint_spec("A", "1")
      as _CheckpointSpec
    let live: _Driver = spec.bind()
    _Drain(h, live, (U64.max_value() - 10).string(), [])?
    let last = _PaneFixture.restart(h, spec, live)?
    h.assert_eq[String](
      "a/18446744073709551614/20,", _PaneFixture.flush(h, last)?)
    _Drain(
      h,
      live,
      (U64.max_value() - 9).string(),
      [],
      "stage 1 / Count / timestamp out of range")?
