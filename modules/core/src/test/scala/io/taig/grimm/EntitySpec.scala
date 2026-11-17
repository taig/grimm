package io.taig.grimm

import io.taig.grimm.BankAccount.{Command, Event, Rejection, State}
import zio.{UIO, ZIO}
import zio.test.*

object EntitySpec extends ZIOSpecDefault:
  type Account = Entity[Command, State, Event, Rejection]

  val id: StreamId = StreamId("account-1")

  val entity: UIO[Account] = EventStore.inMemory[Event].map(Entity(BankAccount.decider, _))

  /** Bring an account into existence with a starting balance, so the interesting tests can begin from a known state. */
  def opened(balance: Long): UIO[Account] = entity.tap: entity =>
    (entity.send(id, Command.Open) *> entity.send(id, Command.Deposit(balance))).orDie

  override def spec = suite("Entity")(
    test("a sequence of accepted commands leaves the state they imply"):
      for
        entity <- entity
        _ <- entity.send(id, Command.Open)
        _ <- entity.send(id, Command.Deposit(100))
        result <- entity.send(id, Command.Withdraw(30))
        state <- entity.state(id)
      yield assertTrue(result == Right(State.Active(70)), state == State.Active(70))
    ,
    test("state is derived, not stored: a fresh read rebuilds it from the log"):
      for
        entity <- opened(100)
        state <- entity.state(id)
      yield assertTrue(state == State.Active(100))
    ,
    test("a rejected command writes nothing at all"):
      for
        entity <- opened(50)
        result <- entity.send(id, Command.Withdraw(500))
        state <- entity.state(id)
      yield assertTrue(result == Left(Rejection.InsufficientFunds(50, 500)), state == State.Active(50))
    ,
    test("instances are isolated: commands to one account do not touch another"):
      for
        entity <- opened(100)
        _ <- entity.send(StreamId("account-2"), Command.Open)
        first <- entity.state(id)
        second <- entity.state(StreamId("account-2"))
      yield assertTrue(first == State.Active(100), second == State.Active(0))
    ,
    suite("under concurrency")(
      // Every one of these deposits reads, decides and appends against the same stream, so they race. If a lost race
      // were ignored rather than retried, deposits would silently vanish and the total would come out short.
      test("concurrent deposits are all eventually recorded"):
        for
          entity <- opened(0)
          _ <- ZIO.foreachPar(1 to 50)(_ => entity.send(id, Command.Deposit(1)))
          state <- entity.state(id)
        yield assertTrue(state == State.Active(50))
      ,
      // The test that justifies re-deciding rather than re-appending. Ten withdrawals of 10 race for a balance of 50.
      // Exactly five can succeed. A retry that re-appended its already-computed `Withdrawn(10)` would let all ten
      // through and overdraw the account -- the invariant `decide` exists to protect, broken by the plumbing beneath
      // it. The count is independent of scheduling, so this cannot flake.
      test("concurrent withdrawals cannot overdraw: losers re-decide and are rejected"):
        for
          entity <- opened(50)
          results <- ZIO.foreachPar(1 to 10)(_ => entity.send(id, Command.Withdraw(10)))
          state <- entity.state(id)
        yield assertTrue(
          results.count(_.isRight) == 5,
          results.count(_ == Left(Rejection.InsufficientFunds(0, 10))) == 5,
          state == State.Active(0)
        )
    )
  )
