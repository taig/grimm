package io.taig.grimm

import io.taig.grimm.BankAccount.{Command, Event}
import zio.{UIO, ZIO}
import zio.test.*

object ViewSpec extends ZIOSpecDefault:
  val first: StreamId = StreamId("account-1")
  val second: StreamId = StreamId("account-2")

  /** An entity and a view over the same store: the write side and the read side of one system. */
  val system: UIO[(Entity[Command, ?, Event, ?], View[Event, Map[StreamId, Long]])] =
    for
      store <- EventStore.inMemory[Event]
      view <- View.make(BankAccount.balances, store)
    yield (Entity(BankAccount.decider, store), view)

  override def spec = suite("View")(
    test("starts empty, having read nothing"):
      for
        (_, view) <- system
        model <- view.get
        position <- view.position
      yield assertTrue(model.isEmpty, position == Position.Initial)
    ,
    // Eventual consistency, made visible. The write has committed and is durable; the read model simply has not looked
    // yet. Every CQRS system has this gap -- here it is under test rather than hidden behind a background fiber.
    test("lags the write side until it is told to catch up"):
      for
        (entity, view) <- system
        _ <- entity.send(first, Command.Open)
        _ <- entity.send(first, Command.Deposit(100))
        stale <- view.get
        fresh <- view.catchUp
      yield assertTrue(stale.isEmpty, fresh == Map(first -> 100L))
    ,
    // The question the write model structurally cannot answer: one value spanning two consistency boundaries.
    test("answers across streams, which Entity.state cannot"):
      for
        (entity, view) <- system
        _ <- entity.send(first, Command.Open) *> entity.send(first, Command.Deposit(100))
        _ <- entity.send(second, Command.Open) *> entity.send(second, Command.Deposit(40))
        _ <- entity.send(second, Command.Withdraw(15))
        balances <- view.catchUp
      yield assertTrue(balances == Map(first -> 100L, second -> 25L), balances.values.sum == 125L)
    ,
    test("catching up twice with nothing new in between changes nothing"):
      for
        (entity, view) <- system
        _ <- entity.send(first, Command.Open) *> entity.send(first, Command.Deposit(100))
        once <- view.catchUp
        position <- view.position
        twice <- view.catchUp
        unmoved <- view.position
      yield assertTrue(once == twice, position == unmoved, position == Position.of(2))
    ,
    test("resumes where it left off instead of refolding the whole log"):
      for
        (entity, view) <- system
        _ <- entity.send(first, Command.Open) *> entity.send(first, Command.Deposit(100))
        _ <- view.catchUp
        _ <- entity.send(first, Command.Deposit(5))
        // A catch-up that ignored the stored position would refold all three events onto the model it already had,
        // reaching 205 rather than 105. Resuming is not an optimisation here: applying an event twice is a wrong
        // answer, and this is the same hazard the concurrency test below guards from the other side.
        balances <- view.catchUp
        position <- view.position
      yield assertTrue(balances == Map(first -> 105L), position == Position.of(3))
    ,
    // A projection that applied an event twice would double the balance. `Ref.Synchronized` is what stops it.
    test("concurrent catch-ups apply each event exactly once"):
      for
        (entity, view) <- system
        _ <- entity.send(first, Command.Open) *> entity.send(first, Command.Deposit(100))
        _ <- ZIO.foreachPar(1 to 20)(_ => view.catchUp)
        balances <- view.get
      yield assertTrue(balances == Map(first -> 100L))
  )
