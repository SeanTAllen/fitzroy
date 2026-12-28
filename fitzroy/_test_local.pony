use pt = "pony_test"

class \nodoc\ iso _TestLocal is pt.UnitTest
  fun name(): String => "workers/local"

  fun apply(h: pt.TestHelper) ? =>
    let src = Pipeline[String]._from("Input", _Words())
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let counts = src.local_key_by(_Word).to[String, _Counter](_Count, 1)
    let direct = counts.to_sink(out)._prepare() as _Routes
    h.assert_eq[USize](direct.edges.size() - 1, direct.preferred())
    h.assert_true(direct.one_per_frame(direct.preferred()))
    let left = direct.sender(direct.preferred())?
    let right = _Driver(direct.receiver(direct.preferred())?)
    h.assert_eq[String]("1", _RunFrame(left, "a".array(), right)?)
    h.assert_eq[String]("2", _RunFrame(left, "a".array(), right)?)
    h.assert_eq[String](
      "stage 1 / Count / key limit 1", left.start("b".array()) as String)
    h.assert_eq[U64](2, right.records())

    let first = src.key_by(_Word).to[String, _Counter](_Count, 1)
    let global = first.key_by(_Word).to[String, _Counter](_Count, 1)
    let later = first.local_key_by(_Word).to[String, _Counter](_Count, 1)
    let a = global.to_sink(out)._job("A", "1") as _Job
    let b = later.to_sink(out)._job("A", "1") as _Job
    h.assert_eq[USize](a.routes.preferred(), b.routes.preferred())
    let hello = _Join(_Signals.encode(_Hello, a)?).trim(4)
    h.assert_true(_Signals.decode(hello, b)? is _Mismatch)

    let expanded = counts.to[String](_TwiceOnSecond, 2)
    let grouped = expanded.key_by(_OneGroup).to[String, _Counter](_Count, 1)
    let routes = grouped.to_sink(out)._prepare() as _Routes
    let cut = routes.preferred()
    h.assert_true(routes.edges(cut)?.kind is _Selected)
    h.assert_eq[USize](3, routes.edges(cut)?.position)
    h.assert_false(routes.one_per_frame(cut))
    let sender = routes.sender(cut)?
    let receiver = _Driver(routes.receiver(cut)?)
    h.assert_eq[String]("", _RunFrame(sender, "a".array(), receiver)?)
    h.assert_eq[U64](0, receiver.records())
    h.assert_eq[String]("12", _RunFrame(sender, "a".array(), receiver)?)
    h.assert_eq[U64](2, receiver.records())

    let prefix = src.to[String](_Named("Before"), 1)
    let once = prefix.local_key_by(_Word).to[String, _Counter](_Count, 2)
    let twice = once.local_key_by(_Word).to[String, _Counter](_Count, 2)
    let end_at_sink = twice.to[String](_TwiceOnSecond, 2).to_sink(out)
    let pair = end_at_sink._prepare() as _Routes
    h.assert_eq[USize](pair.edges.size() - 1, pair.preferred())
    let send = pair.sender(pair.preferred())?
    let recv = _Driver(pair.receiver(pair.preferred())?)
    h.assert_eq[String]("", _RunFrame(send, "a".array(), recv)?)
    h.assert_eq[U64](0, recv.records())
    h.assert_eq[String]("ab", _RunFrame(send, "b".array(), recv)?)
    h.assert_eq[U64](2, recv.records())

    let replay = ReplaySourceConfig[String](_Word, "::1", 0, "r")
    let keyed = Fitzroy.replay_source[String]("Input", replay)
      .local_key_by(_Word)
    let error_text =
      "stage 1 / Count / local_key_by requires a plain TCP source"
    let missing = keyed.to[String, _Counter](_Count, 1).to_sink(out)
    let supplied = keyed.to[String, _Counter](_Count, 1, _CounterCodec)
      .to_sink(out)
    h.assert_eq[String](
      error_text, missing._checkpoint_spec("A", "1") as String)
    h.assert_eq[String](
      error_text, supplied._checkpoint_spec("A", "1") as String)

primitive \nodoc\ _OneGroup
  fun apply(input: String): String => "group"

primitive \nodoc\ _TwiceOnSecond
  fun name(): String => "Twice"

  fun apply(input: String): Iterator[String] =>
    let values = Array[String]
    if input == "2" then values .> push("a").push("b") end
    values.values()
