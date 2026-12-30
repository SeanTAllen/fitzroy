use files = "files"
use net = "net"
use pt = "pony_test"

actor \nodoc\ Main is pt.TestList
  new create(env: Env) =>
    try
      if env.args(1)? == "--fitzroy-coord-helper" then
        _CoordHelper.run(env)
        return
      end
      if env.args(1)? == "--fitzroy-storage-helper" then
        _StorageHelper.run(env)
        return
      end
    end
    pt.PonyTest(env, this)

  new make() => None

  fun tag observe_locks(env: Env, dir: files.FilePath): Env =>
    let probe = _LockProbe(env, dir)
    Env(env.root, env.input, probe, env.err, env.args, env.vars, env.exitcode)

  fun tag test_seed(vars: Array[String] val): U64 ? =>
    let prefix = "FITZROY_TEST_SEED="
    for entry in vars.values() do
      if entry.at(prefix) then
        let text = entry.trim(prefix.size())
        let seed = text.u64()?
        if seed.string() != text then error end
        return seed
      end
    end
    42

  fun tag coord_epoch(cut: USize, listener: Bool, bytes: String)
    : (String, U64, U64) ?
  =>
    let s = _CoordInspect.spec(cut, listener)?
    let rec =
      _EpochFile.decode(bytes.array(), s.role, s.spec_digest) as _EpochRecord
    (String.from_array(rec.cluster_id), rec.epoch, rec.min_peer_epoch)

  fun tag coord_image(cut: USize, listener: Bool, bytes: String)
    : ((U64, U64, U64), String, String) ?
  =>
    _CoordInspect.image(_CoordInspect.spec(cut, listener)?, bytes.array())?

  fun tag tests(test: pt.PonyTest) =>
    test(_TestFrames)
    test(_TestStatusPhase)
    test(_TestStatusPort)
    test(_TestStatusWire)
    test(_TestPartitions)
    test(_TestEntityCounts)
    test(_TestOutputsProgress)
    test(_TestOutputsBuffers)
    test(_TestOutputsRoute)
    test(_TestOutputsConfig)
    test(_TestOutputsWindow)
    test(_TestMergedStatus)
    test(_TestMergeKeys)
    test(_TestMergePrefix)
    test(_TestMergeTurns)
    test(_TestMergeWorkerBinding)
    test(_TestMergeWorkerConfig)
    test(_TestMergeWorkerExpansion)
    test(_TestMergeWorkerBoundary)
    test(_TestMergeWorkerOutputs)
    test(_TestMergeWorkerProtocol)
    test(_TestMergeBudget)
    test(_TestMergeGate)
    test(_TestMergeConfig)
    test(_TestTumbling)
    test(_TestReplayEphemeral)
    test(_TestReplayEphemeralEdges)
    test(_TestReplayEphemeralClock)
    test(_TestReplayEphemeralConfig)
    test(_TestReplayEphemeralImage)
    test(_TestReplayCount)
    test(_TestReplayCountClock)
    test(_TestReplayCountImage)
    test(_TestReplayCountConfig)
    test(_TestReplayWindow)
    test(_TestCommittedWindows)
    test(_TestCommittedWindowResults)
    test(_TestReplayTumbling)
    test(_TestReplayWindowEnd)
    test(_TestReplayWindowConfig)
    test(_TestReplayWindowImage)
    test(_TestReplayWindowClock)
    test(_TestReplayWindowStages)
    test(_TestReplayWindowBudget)
    test(_TestReplayWindowLate)
    test(_TestReplayWindowCodec)
    test(_TestReplayWindowRevision)
    test(_TestSlideConfig)
    test(_TestSlideDriver)
    test(_TestSlideFlush)
    test(_TestSlideRotation)
    test(_TestSlideWide)
    test(_TestSlideProgress)
    test(_TestSlideSweep)
    test(_TestSlideGroups)
    test(_TestLatePolicy)
    test(_TestLatePlacement)
    test(_TestLateDriver)
    test(_TestLateSuppression)
    test(_TestEphemeral)
    test(_TestEphemeralSweep)
    test(_TestEphemeralDriver)
    test(_TestEphemeralConfig)
    test(_TestEphemeralRemoval)
    test(_TestEphemeralRetention)
    test(_TestWindowConfig)
    test(_TestWindowTime)
    test(_TestWindowDriver)
    test(_TestWindowSchedule)
    test(_TestWindowProgress)
    test(_TestWindowReadBudget)
    test(_TestCountWindows)
    test(_TestCountWatermark)
    test(_TestCountPath)
    test(_TestCustomFrames)
    test(_TestHeaderCalls)
    test(_TestSend)
    test(_TestOutputDeadline)
    test(_TestCodec)
    test(_TestRegistrations)
    test(_TestTypedLookup)
    test(_TestEdgeOrder)
    test(_TestBuiltinCodecs)
    test(_TestSchemaCalls)
    test(_TestTransfer)
    test(_TestBadTransfer)
    test(_TestRoutes)
    test(_TestTopologies)
    test(_TestTopologies(true))
    test(_TestLocal)
    test(_TestCollect)
    test(_TestCollectMerge)
    test(_TestCollectReplay)
    test(_TestCollectCommitted)
    test(_TestCommittedCuts)
    test(_TestPairContract)
    test(_TestPairValidation)
    test(_TestPairRestore)
    test(_TestPairIsolation)
    test(_TestPairProgress)
    test(_TestPairImageCuts)
    test(_TestLivePublication)
    test(_TestPairPublishFaults)
    test(_TestLiveGuards)
    test(_TestLiveSteps)
    test(_TestPairListener)
    test(_TestListenerRestore)
    test(_TestListenerEnd)
    test(_TestListenerProof)
    test(_TestListenerFailure)
    test(_TestListenerGates)
    test(_TestOriginStop)
    test(_TestOriginEvidence)
    test(_TestOriginGates)
    test(_TestOriginGrant)
    test(_TestOriginLive)
    test(_TestOriginRestart)
    test(_TestDestinationSteps)
    test(_TestDestinationLive)
    test(_TestDestinationRestore)
    test(_TestDestinationEvidence)
    test(_TestDestinationStop)
    test(_TestDestinationGates)
    test(_TestPairTurns)
    test(_TestTurnHeartbeat)
    test(_TestTurnDeadlines)
    test(_TestTurnClose)
    test(_TestWireSummary)
    test(_TestPairProof)
    test(_TestPairLink)
    test(_TestPairConnector)
    test(_TestConnectorRestart)
    test(_TestConnectorCredit)
    test(_TestConnectorBarrier)
    test(_TestConnectorEnd)
    test(_TestConnectorCancel)
    test(_TestPairImageFiltered)
    test(_TestPairImageSteps)
    test(_TestPairImageIO)
    test(_TestPairPrepare)
    test(_TestPairDecide)
    test(_TestPairEvidence)
    test(_TestPairFormat)
    test(_TestPairInit)
    test(_TestPairEpoch)
    test(_TestPairInventory)
    test(_TestPairStoreIsolation)
    test(_TestPairLocks)
    test(_TestPairFaults)
    test(_TestPairOpen)
    test(_TestPairOpenInventory)
    test(_TestPairChain)
    test(_TestPairOpenIO)
    test(_TestPairOpenSteps)
    test(_TestEpochBounds)
    test(_TestEpochImages)
    test(_TestEpochAck)
    test(_TestEpochPeer)
    test(_TestEpochIO)
    test(_TestActivationCuts)
    test(_TestActivationActions)
    test(_TestActivationDigest)
    test(_TestActivationIO)
    test(_TestActivationSteps)
    test(_TestReconciliationActions)
    test(_TestReconciliationGates)
    test(_TestReconciliationIO)
    test(_TestCutBinding)
    test(_TestCutCodecs)
    test(_TestCutLimits)
    test(_TestOwnership)
    test(_TestRemoteFailure)
    test(_TestTransferSequence)
    test(_TestWorkerLimits)
    test(_TestJob)
    test(_TestJobCalls)
    test(_TestControl)
    test(_TestBadControl)
    test(_TestExchange)
    test(_TestHeartbeat)
    test(_TestPeerEvents)
    test(_TestPeerReads)
    test(_TestClock)
    test(_TestPeerConfig)
    test(_TestCoordTimers)
    test(_TestLatePeer)
    test(_TestLifecycle)
    test(_TestImage)
    test(_TestImageLimits)
    test(_TestImageFailures)
    test(_TestImageOrder)
    test(_TestState)
    test(_TestStateCalls)
    test(_TestStateSlot)
    test(_TestStateSlotLimits)
    test(_TestStateCodecCalls)
    test(_TestCheckpointDriver)
    test(_TestCheckpointSpec)
    test(_TestCheckpointCallbacks)
    test(_TestCheckpointRoundtrip)
    test(_TestCheckpointFailures)
    test(_TestStorageRoundtrip)
    test(_TestVerifyCheckpoint)
    test(_TestArchive)
    test(_TestArchiveOrder)
    test(_TestStorageFailures)
    test(_TestCheckpointConfig)
    test(_TestReplayWire)
    test(_TestReplayLaunch)
    test(_TestPairedReplay)
    test(_TestSenderBind)
    test(_TestPairCommand)
    test(_TestPairStatus)
    test(_TestPairQueries)
    test(_TestPairStartup)
    test(_TestPairSetup("occupied"))
    test(_TestPairSetup("refused"))
    test(_TestPairSetup("waiting"))
    test(_TestPairTCP(false))
    test(_TestPairTCP(true))
    test(_TestPairTCP.cancel(_CoordConnectorRole))
    test(_TestPairTCP.cancel(_CoordListenerRole))
    test(_TestSenderControl)
    test(_TestSenderLoop(false))
    test(_TestSenderLoop(true))
    test(_TestPairedGrants)
    test(_TestPairedCancel("cancel"))
    test(_TestPairedCancel("early-completed"))
    test(_TestPairedCancel("early-committed"))
    test(_TestReplayPhase)
    test(_TestReplayPhaseErrors)
    test(_TestImageV2)
    test(_TestCoordSpec)
    test(_TestCoordTransfer)
    test(_TestEpochFile)
    test(_TestCoordStorageRoundtrip)
    test(_TestCoordStorageFailures)
    test(_TestRecoveryPlanner)
    test(_TestLedgerBinding)
    test(_TestLedgerRestore)
    test(_TestLedgerRetries)
    test(_TestLedgerRecovery)
    test(_TestLedgerOrder)
    test(_TestLedgerTerminal)
    test(_TestLedgerEndRecovery)
    test(_TestLedgerEndImages)
    test(_TestTerminalIdentity)
    test(_TestLedgerLimits)
    test(_TestManifestBytes)
    test(_TestManifestStates)
    test(_TestManifestInvalid)
    test(_TestSegmentBytes)
    test(_TestSegmentChunks)
    test(_TestSegmentChain)
    test(_TestSegmentAgreement)
    test(_TestSegmentLimits)
    test(_TestSegmentFailures)
    test(_TestWorkerEpoch)
    test(_TestCommittedWire)
    test(_TestCommittedConsistency)
    test(_TestCommittedGuard)
    test(_TestCommittedPause)
    test(_TestCommittedContinuation)
    test(_TestCommittedStream)
    test(_TestCommittedFanout)
    test(_TestCommittedEncoding)
    test(_TestCommittedIds)
    test(_TestCommittedDeclaration)
    test(_TestCommittedCallbacks)
    test(_TestCommittedInitOutput)
    test(_TestCommittedValidation)
    test(_TestCommittedSpec)
    test(_TestWorkerInventory)
    test(_TestWorkerIsolation)
    test(_TestWorkerLocks)
    test(_TestWorkerReservation)
    test(_TestWorkerFaults)
    test(_TestWorkerRecovery)
    test(_TestWorkerOpening)
    test(_TestWorkerRejection)
    test(_TestWorkerReadFaults)
    test(_TestWorkerFrames)
    test(_TestCommittedReplay)
    test(_TestCommittedSettlement)
    test(_TestWorkerAgreement)
    test(_TestWorkerExhaustion)
    test(_TestWorkerAdmission)
    test(_TestWorkerPublication)
    test(_TestWorkerIO)
    test(_TestWorkerRoundtrip)
    test(_TestLedgerIdentity)
    test(_TestLedgerInventory)
    test(_TestLedgerReload)
    test(_TestLedgerIsolation)
    test(_TestLedgerLocks)
    test(_TestLedgerFaults)
    test(_TestSnapshotHistory)
    test(_TestSnapshotAuthority)
    test(_TestSnapshotPublication)
    test(_TestSnapshotIntegrity)
    test(_TestSnapshotPreview)
    test(_TestSnapshotFaults)
    test(_TestSnapshotLifetime)
    test(_TestSnapshotPrefetch)
    test(_TestWriterHistory)
    test(_TestWriterAuthority)
    test(_TestWriterSuccessor)
    test(_TestWriterLocation)
    test(_TestWriterAgreement)
    test(_TestWriterFaults)
    test(_TestWriterLifetime)
    test(_TestLedgerFence)
    test(_TestLedgerReclaim)
    test(_TestLedgerDecision)
    test(_TestResolutionHistory)
    test(_TestResolutionVisibility)
    test(_TestResolutionFaults)
    test(_TestLiveReplay)
    test(_TestLiveRetries)
    test(_TestLiveAuthority)
    test(_TestLiveLimits)
    test(_TestLiveWrite)
    test(_TestLiveFaults)
    test(_TestReceiverWire)
    test(_TestReceiverGrammar)
    test(_TestReceiverFraming)
    test(_TestReceiverLimits)
    test(_TestReceiverAuthority)
    test(_TestReceiverReceipts)
    test(_TestReceiverRecovery)
    test(_TestLiveWire)
    test(_TestLiveWireGrammar)
    test(_TestLiveWireOwner)
    test(_TestLiveWireDrain)
    test(_TestLiveWireLimits)
    test(_TestLiveScatter)
    test(_TestLiveWireHistory)
    test(_TestSessionHistory)
    test(_TestSessionAdmission)
    test(_TestSessionPhases)
    test(_TestSessionLimits)
    test(_TestSessionRestart)
    test(_TestSessionDrain)
    test(_TestTransportTranscript)
    test(_TestTransportFraming)
    test(_TestTransportDeferred)
    test(_TestTransportWrites)
    test(_TestTransportDeadlines)
    test(_TestTransportTermination)
    test(_TestServiceOpen)
    test(_TestServiceBind)
    test(_TestServiceChild)
    test(_TestPeerOrdering)
    test(_TestReceiverArgs)
    test(_TestCommandOutput)
    test(_TestSnapshotPrinter)
    test(_TestPrintFailures)
    test(_TestPrintBytes)
    test(_TestOutputHistory)
    test(_TestOutputRecovery)
    test(_TestOutputDiscard)
    test(_TestOutputLimits)
    test(_TestOutputWait)
    test(_TestOutputAuthority)
    test(_TestOutputRestart)
    test(_TestClientTranscript)
    test(_TestClientWrites)
    test(_TestClientDeadlines)
    test(_TestClientFraming)
    test(_TestClientAuthority)
    test(_TestClientRetirement)
    test(_TestCoordWireV2)
    test(_TestCoordLinkDrain)
    test(_TestCoordStateMachines)
    test(_TestCoordReplay2PC)
    test(_TestCoordLockstep)
    test(_TestSingleResult)
    test(_TestExpansion)
    test(_TestCredit)
    test(_TestExpansionFailure)

class \nodoc\ iso _TestFrames is pt.UnitTest
  fun name(): String => "tcp/frame-boundaries"

  fun apply(h: pt.TestHelper) ? =>
    let stream = "\x00\x00\x00\x02ab\x00\x00\x00\x00\x00\x00\x00\x01c"
    var i: U16 = 0
    while i.usize() <= stream.size() do
      _CheckChunks(h, stream, U16(1) << i)
      i = i + 1
    end
    _CheckChunks(h, stream, U16.max_value())
    h.for_all[U16](recover pt.Generators.u16() end)(
      {(mask, check) => _CheckChunks(check, stream, mask) })?

    let large = _Frames(2)
    large.append("\x00\x00\x00\x03")
    h.assert_true(large.next() is _Oversized)

    let high = _Frames(1_048_576)
    high.append("\x01\x00\x00\x00")
    h.assert_true(high.next() is _Oversized)
    let medium = _Frames(256)
    let body: String val = "b".repeat_str(256)
    medium.append("\x00\x00\x01\x00" + body)
    match medium.next()
    | let bytes: Array[U8] val =>
      h.assert_eq[String](body, String.from_array(bytes))
    else h.fail("missing 256-byte frame")
    end
    h.assert_true(medium.empty())

    let incomplete = _Frames(2)
    incomplete.append("\x00\x00\x00\x02a")
    h.assert_true(incomplete.next() is None)
    h.assert_false(incomplete.empty())

    h.for_all[U8](recover pt.Generators.u8() end)(
      {(value, check) =>
        let decoder = _Frames(1)
        decoder.append("\x00\x00\x00\x01")
        decoder.append(recover val [value] end)
        match decoder.next()
        | let bytes: Array[U8] val => check.assert_array_eq[U8]([value], bytes)
        else check.fail("missing payload")
        end
      })?

primitive \nodoc\ _CheckChunks
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    stream: String,
    mask: U16,
    framing: _Framing = None)
  =>
    let decoder = _Frames(2, framing)
    let actual = Array[String]
    var start: USize = 0
    var i: USize = 0
    while i <= stream.size() do
      if ((mask and (U16(1) << i.u16())) != 0) or (i == stream.size()) then
        let part = recover iso stream.array().slice(start, i) end
        decoder.receive(consume part)
        start = i
        while true do
          match \exhaustive\ decoder.next()
          | let bytes: Array[U8] val =>
            if actual.size() == 3 then
              h.fail("extra frame at " + i.string())
              return
            end
            actual.push(String.from_array(bytes))
          | None => break
          | _Oversized | _InvalidHeader =>
            h.fail("rejected valid stream at " + i.string())
            return
          end
        end
      end
      i = i + 1
    end
    h.assert_array_eq[String](["ab"; ""; "c"], actual, mask.string())
    h.assert_true(decoder.empty())

class \nodoc\ iso _TestSend is pt.UnitTest
  fun name(): String => "tcp/send-lifecycle"

  fun apply(h: pt.TestHelper) =>
    let send: _Send = _Send
    let payload: Array[ByteSeq] val = ["a"; "b"]
    let socket = _ScriptedSender(send, payload)
    h.assert_true(send.offer(payload, socket))
    h.assert_false(send.idle())
    h.assert_eq[USize](1, socket.attempts)
    h.assert_true(send.flush(socket))
    h.assert_false(send.idle())
    h.assert_true(send.flush(socket))
    h.assert_eq[USize](2, socket.attempts)
    h.assert_false(send.sent(2, socket))
    h.assert_false(send.idle())
    h.assert_true(send.sent(1, socket))
    h.assert_true(send.idle())

    socket.inline = true
    h.assert_true(send.offer(payload, socket))
    h.assert_true(send.idle())
    h.assert_true(send.flush(socket))
    h.assert_eq[USize](3, socket.attempts)
    h.assert_eq[USize](1, socket.arms)
    h.assert_eq[USize](1, socket.cancels)
    h.assert_true(send.expired(false) is None)
    h.assert_true(send.close())

    h.assert_true(_CloseReason(_Send, true, None) is None)
    h.assert_true(_CloseReason(_Send, false, None) isnt None)

    let refused: _Send = _Send
    let blocked = _ScriptedSender(refused, payload)
    h.assert_true(refused.offer(payload, blocked))
    h.assert_false(refused.close())
    h.assert_true(refused.flush(blocked))
    h.assert_eq[USize](1, blocked.attempts)

    let disconnected: _Send = _Send
    let lost = _ScriptedSender(disconnected, payload)
    lost.connected = false
    h.assert_false(disconnected.offer(payload, lost))
    h.assert_false(disconnected.close())
    h.assert_true(disconnected.flush(lost))
    h.assert_eq[USize](1, lost.attempts)

    let interrupted: _Send = _Send
    let stalled = _ScriptedSender(interrupted, payload)
    h.assert_true(interrupted.offer(payload, stalled))
    h.assert_true(interrupted.flush(stalled))
    match _CloseReason(interrupted, false, None)
    | let reason: String =>
      h.assert_eq[String]("output / incomplete write", reason)
    else h.fail("closed with unfinished output")
    end
    h.assert_false(interrupted.sent(1, stalled))
    h.assert_false(interrupted.idle())
    h.assert_true(interrupted.flush(stalled))
    h.assert_eq[USize](2, stalled.attempts)

class \nodoc\ iso _TestOutputDeadline is pt.UnitTest
  fun name(): String => "tcp/output-deadline"

  fun apply(h: pt.TestHelper) =>
    let payload: Array[ByteSeq] val = ["a"]
    _expires(h, payload, false, false)
    _expires(h, payload, true, false)
    _expires(h, payload, true, true)

    let retried: _Send = _Send
    let quick = _ScriptedSender(retried, payload)
    quick.inline = true
    h.assert_true(retried.offer(payload, quick))
    h.assert_true(retried.flush(quick))
    h.assert_true(retried.idle())
    h.assert_eq[USize](1, quick.arms)
    h.assert_eq[USize](1, quick.cancels)
    h.assert_true(retried.expired(false) is None)
    match retried.expired(true)
    | let reason: String =>
      h.assert_eq[String]("drain / deadline exceeded", reason)
    else h.fail("missed drain deadline")
    end
    h.assert_true(retried.expired(true) is None)

    let broken: _Send = _Send
    let no_timer = _ScriptedSender(broken, payload)
    no_timer.can_arm = false
    h.assert_false(broken.offer(payload, no_timer))
    h.assert_false(broken.close())

  fun _expires(
    h: pt.TestHelper,
    payload: Array[ByteSeq] val,
    refuse: Bool,
    retry: Bool)
  =>
    let send: _Send = _Send
    let slow = _ScriptedSender(send, payload)
    slow.refuse = refuse
    h.assert_true(send.offer(payload, slow))
    h.assert_eq[USize](1, slow.arms)
    if retry then h.assert_true(send.flush(slow)) end
    h.assert_eq[USize](1, slow.arms)
    match send.expired(false)
    | let reason: String =>
      h.assert_eq[String]("output / deadline exceeded", reason)
    else h.fail("missed output deadline")
    end
    h.assert_true(send.expired(false) is None)
    h.assert_false(send.sent(1, slow))
    h.assert_false(send.idle())

class \nodoc\ _ScriptedSender is _Sender
  let _send: _Send
  let _expected: Array[ByteSeq] val
  var connected: Bool = true
  var refuse: Bool = true
  var can_arm: Bool = true
  var inline: Bool = false
  var arms: USize = 0
  var cancels: USize = 0
  var attempts: USize = 0

  new create(send': _Send, expected: Array[ByteSeq] val) =>
    _send = send'
    _expected = expected

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    attempts = attempts + 1
    if (not connected) or (data isnt _expected) then
      return net.SendErrorNotConnected
    end
    if refuse and (attempts == 1) then return net.SendErrorNotWriteable end
    _send.accepted(1)
    if inline then _send.sent(1, this) end
    net.SendAccepted

  fun ref arm(): Bool =>
    arms = arms + 1
    can_arm

  fun ref cancel() => cancels = cancels + 1
