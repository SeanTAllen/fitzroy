use a = "../examples/alphabet"
use pt = "pony_test"

class \nodoc\ iso _TestAlphabetOverflow is pt.UnitTest
  fun name(): String => "alphabet/overflow"

  fun apply(h: pt.TestHelper) ? =>
    let state = a.AddVotes.initial_state()
    state.count = U64.max_value() - 1
    let vote = a.Votes('a', 1)
    let last = a.AddVotes(vote, state)?
    h.assert_eq[U64](U64.max_value(), last.count)
    try
      a.AddVotes(vote, state)?
      h.fail("accepted a vote past the largest U64")
    end
