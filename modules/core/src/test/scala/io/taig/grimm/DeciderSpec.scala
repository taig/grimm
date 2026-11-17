package io.taig.grimm

import io.taig.grimm.BankAccount.{Command, Event, Rejection, State}
import zio.Chunk
import zio.test.*

object DeciderSpec extends ZIOSpecDefault:
  val decider: Decider[Command, State, Event, Rejection] = BankAccount.decider

  /** Commands drawn from the whole vocabulary, valid and invalid alike: the replay property below must hold regardless
    * of whether the commands make sense.
    */
  val command: Gen[Any, Command] = Gen.oneOf(
    Gen.const(Command.Open),
    Gen.long(-10, 500).map(Command.Deposit.apply),
    Gen.long(-10, 500).map(Command.Withdraw.apply),
    Gen.const(Command.Close)
  )

  override def spec = suite("Decider")(
    suite("decide")(
      test("rejects a deposit into an account that was never opened"):
        assertTrue(decider.decide(State.NotOpened, Command.Deposit(100)) == Left(Rejection.NotOpen))
      ,
      test("rejects a withdrawal larger than the balance, and records nothing"):
        val result = decider.decide(State.Active(100), Command.Withdraw(200))
        assertTrue(result == Left(Rejection.InsufficientFunds(balance = 100, requested = 200)))
      ,
      test("refuses to close an account that still holds money"):
        assertTrue(decider.decide(State.Active(1), Command.Close) == Left(Rejection.BalanceNotZero(1)))
      ,
      test("closes an account whose balance is zero"):
        assertTrue(decider.decide(State.Active(0), Command.Close) == Right(Chunk(Event.Closed)))
      ,
      test("is a pure function: deciding twice on the same state gives the same answer"):
        val first = decider.decide(State.Active(100), Command.Withdraw(30))
        val second = decider.decide(State.Active(100), Command.Withdraw(30))
        assertTrue(first == second, first == Right(Chunk(Event.Withdrawn(30))))
    ),
    suite("replay")(
      test("rebuilds state by folding the log"):
        val history = Chunk(Event.Opened, Event.Deposited(100), Event.Withdrawn(30))
        assertTrue(decider.replay(history) == State.Active(70))
      ,
      test("an empty log replays to the initial state"):
        assertTrue(decider.replay(Chunk.empty) == State.NotOpened)
    ),
    suite("run")(
      test("decides against the state implied by a history rather than a state handed in"):
        val history = Chunk(Event.Opened, Event.Deposited(50))
        assertTrue(
          decider.run(history, Command.Withdraw(50)) == Right(Chunk(Event.Withdrawn(50))),
          decider.run(history, Command.Withdraw(51)) == Left(Rejection.InsufficientFunds(50, 51))
        )
    ),
    suite("laws")(
      // The invariant the whole approach rests on. If this can be broken, no store, projection or saga built on top can
      // be trusted, because every one of them reconstructs state by replaying.
      test("replaying the emitted log always reproduces the state the commands produced"):
        check(Gen.chunkOfBounded(0, 12)(command)): commands =>
          val (events, state) = accumulate(commands)
          assertTrue(decider.replay(events) == state)
      ,
      test("a rejected command emits no events and leaves the state untouched"):
        check(Gen.chunkOfBounded(0, 8)(command), command): (history, next) =>
          val (events, state) = accumulate(history)
          decider.decideAndEvolve(state, next) match
            case Left(_)                 => assertTrue(decider.replay(events) == state)
            case Right((emitted, after)) => assertTrue(decider.replay(events ++ emitted) == after)
    )
  )

  /** Issue commands one after another, keeping the ones that are accepted and ignoring the rejections, to build a
    * plausible history. Unlike `Decider.runAll` this does not stop at the first rejection, which is what lets the
    * generator above emit nonsense commands freely.
    */
  def accumulate(commands: Chunk[Command]): (Chunk[Event], State) =
    commands.foldLeft((Chunk.empty[Event], decider.initial)):
      case ((acc, state), command) =>
        decider.decideAndEvolve(state, command) match
          case Left(_)               => (acc, state)
          case Right((events, next)) => (acc ++ events, next)
