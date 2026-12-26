primitive \nodoc\ _CheckState
primitive \nodoc\ _CheckVote
primitive \nodoc\ _CheckVisible

type _PeerCheck is (_CheckState | _CheckVote | _CheckVisible | None)

class \nodoc\ val _TestPeerStep
  let request: Array[ByteSeq] val
  let expected: (_Bytes | None)
  let check: _PeerCheck

  new val create(
    request': Array[ByteSeq] val,
    response: (Array[ByteSeq] val | None),
    check': _PeerCheck = None)
  =>
    request = request'
    expected =
      match response
      | let chunks: Array[ByteSeq] val => _Join(chunks).trim(4)
      end
    check = check'

class \nodoc\ _TestPeerScript
  let proof: _TestOutputProof
  let mode: String
  embed steps: Array[_TestPeerStep] = Array[_TestPeerStep]

  new iso create(proof': _TestOutputProof, mode': String) ? =>
    proof = proof'
    mode = mode'
    let b = proof.binding
    let r = proof.receipt
    let restart = (mode == "resolve") or (mode == "reduced")
    let quota: U64 =
      if (mode == "quota") or (mode == "reduced") then 0 else 61 end
    let epoch: U64 = if restart then 4 else 3 end
    let w = _ReceiverWire(b, epoch)?
    let live = _LiveWire(w)
    let hello = w.hello()?
    match mode
    | "early" => return
    | "partial" =>
      steps.push(_TestPeerStep([_Join(hello).trim(0, 3)], None))
      return
    | "stale" =>
      steps.push(_TestPeerStep(hello, w.reject(_LedgerStale)))
      return
    end
    let next = if restart then _LedgerPrepared(r) end
    let saved = _RestoreLedger(b, epoch, None, next) as _LedgerState
    steps.push(_TestPeerStep(hello, w.state(saved, quota)?, _CheckState))
    if mode == "cancel" then return end
    let head = _RestoreLedger(b, epoch, r, None) as _LedgerState
    if restart then
      let d = _WorkerDecision.checkpoint(b, epoch, r)
      steps.push(_TestPeerStep(w.resolve(d)?, w.ready(head)?, _CheckVisible))
    else
      let d = _WorkerDecision.genesis(b, epoch)
      steps.push(_TestPeerStep(w.resolve(d)?, w.ready(saved)?))
      let k = _Live.request(r)
      let first = live.data(k, 1, 2, 1, [])?
      if mode == "quota" then
        steps.push(_TestPeerStep(first, live.reject(_LedgerExhausted)))
        return
      end
      let second = live.data(k, 2, 2, 2, [proof.data])?
      steps.push(_TestPeerStep(first, live.credit(k, 1)?))
      steps.push(_TestPeerStep(second, live.credit(k, 2)?))
      let vote = _TestPeerStep(live.prepare(k, r)?, live.yes(k, r)?, _CheckVote)
      steps.push(vote)
      if mode == "vote" then return end
      steps.push(vote)
      let commit = live.commit(_Live.decision(r)?)?
      steps.push(_TestPeerStep(commit, live.committed(k, r)?, _CheckVisible))
    end
    steps.push(_TestPeerStep(live.finish(head)?, live.drained(head)?))
    steps.push(_TestPeerStep(live.confirm(head)?, None))

  fun verify(check: _PeerCheck) ? =>
    match \exhaustive\ check
    | None => None
    | _CheckState => proof.locked()?
    | _CheckVote =>
      proof.locked()?
      proof.snapshot(false)?
    | _CheckVisible => proof.snapshot(true)?
    end
