use pt = "pony_test"

class \nodoc\ iso _TestPairCommand is pt.UnitTest
  fun name(): String => "pair/command/init"

  fun apply(h: pt.TestHelper) ? =>
    let src = ReplaySourceConfig[U8](_CutByte, "127.0.0.1", 0, "s")
    let pipe = Fitzroy.replay_source[U8]("Input", src)
    let app =
      Fitzroy.to_committed_sink[U8](pipe, _CutFinal, _TestDeclaration.id())
    let registered = app.with_codec[U8](_CutWire)
    let duplicate = registered.with_codec[U8](_CutWire)
    let single = app._spec("Job", "1") as _CommittedSpec
    let local = duplicate._spec("Job", "1") as _CommittedSpec
    h.assert_eq[String](single.description, local.description)
    let c = _ReceiverFixture.root(h)?
    let l = _ReceiverFixture.root(h)?
    let cmd = _PairCommand
    cmd.provision("Job", app, c, "1", None) as String
    cmd.provision("Job", duplicate, c, "1", None) as String
    let disk = _TestPairFiles(_CoordConnectorRole)?
    disk.verify(c, [], 0)?
    let id = cmd.provision("Job", registered, c, "1", None) as _Bytes
    let text: String = _ReceiverHex(id)
    h.assert_array_eq[U8](
      id, cmd.provision("Job", registered, c, "1", None) as _Bytes)
    for invalid in [""; "bad"; "00000000000000000000000000000000"].values() do
      h.assert_eq[String](
        "config / invalid cluster ID",
        cmd.provision("Job", registered, l, "1", invalid) as String)
    end
    _TestPairFiles(_CoordListenerRole)?.verify(l, [], 0)?
    for i in [as USize: 0; 1].values() do
      h.assert_array_eq[U8](
        id, cmd.provision("Job", registered, l, "1", text) as _Bytes)
    end
    let other: String = _ReceiverHex(_TestWorkerFixture.other())
    h.assert_eq[String](
      "checkpoint / storage / cluster ID mismatch",
      cmd.provision("Job", registered, l, "1", other) as String)
    cmd.provision("Job", registered, c, "1", text) as String
    cmd.provision("Job", registered, l, "1", None) as String
    let job =
      _PairContract(registered where codecs = registered._registrations())?
    let store = _PairStorage.open(c, job, id) as _OpeningPair
    try
      let locked = cmd.provision("Job", registered, c, "1", None)
      h.assert_true(locked is _StoreLocked)
    then store.dispose()
    end

class \nodoc\ iso _TestPairStatus is pt.UnitTest
  fun name(): String => "pair/command/status"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let failed = "worker / stdout / write failed"
    for result in [as _PairResult: 7; "peer / cancelled"].values() do
      let cap = _CommandCapture(root, [2; -1] where role = "worker")?
      try
        let status = _PairStatus(cap.out)
        h.assert_true(status.cancel_after_write(["listening\n"]))
        h.assert_false(status.cancel_after_write(["ready\n"]))
        h.assert_eq[String](failed, status.finish(result) as String)
        h.assert_eq[String]("li", cap.text()?)
        h.assert_eq[I32](-1, cap.fd.fd())
      else error
      then cap.dispose()
      end
    end
    let start = _CommandCapture(root, [4; -1] where role = "worker")?
    try
      let status = _PairStatus(start.out)
      let err = status.announce(1234) as String
      h.assert_eq[String](failed, err)
      h.assert_eq[String](failed, status.finish(err) as String)
      h.assert_eq[String]("stat", start.text()?)
      h.assert_eq[I32](-1, start.fd.fd())
    else error
    then start.dispose()
    end
    let success = _CommandCapture(root, [1; 2] where role = "worker")?
    try
      let status = _PairStatus(success.out)
      h.assert_false(status.cancel_after_write(["ready\n"]))
      h.assert_true(status.finish(0) is None)
      h.assert_eq[String]("ready\nrecords 0\n", success.text()?)
      h.assert_eq[I32](-1, success.fd.fd())
    else error
    then success.dispose()
    end
    let partial = _CommandCapture(root, [3; 0] where role = "worker")?
    try
      let status = _PairStatus(partial.out)
      h.assert_eq[String](failed, status.finish(12) as String)
      h.assert_eq[String]("rec", partial.text()?)
    else error
    then partial.dispose()
    end
    for result in [as _PairResult: 7; "connection lost"].values() do
      let cap = _CommandCapture(root, [], true, "worker")?
      try
        let reason = _PairStatus(cap.out).finish(result) as String
        match result
        | let err: String =>
          h.assert_eq[String](err, reason)
          h.assert_eq[String]("", cap.text()?)
        else
          h.assert_eq[String]("worker / stdout / close failed", reason)
          h.assert_eq[String]("records 7\n", cap.text()?)
        end
      else error
      then cap.dispose()
      end
    end
