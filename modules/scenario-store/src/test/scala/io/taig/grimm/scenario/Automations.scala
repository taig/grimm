package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Emitted
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.given
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Metadata
import io.taig.grimm.Noticing.*
import io.taig.grimm.Position
import io.taig.grimm.Reaction
import io.taig.grimm.automation
import io.taig.grimm.scenario.Conformance.*
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.otter.JsonCirce
import zio.Cause
import zio.Exit
import zio.Ref
import zio.Task
import zio.ZIO
import zio.durationInt
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestClock
import zio.test.TestResult
import zio.test.assertNever
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean

/** The part of the conformance suite about automations: the fixture's reaction scenarios on a store, and how an
  * automation's checkpoint is registered, kept and moved across deploys, failures and crashes.
  */
object Automations:
  /** The event model without its automations, as a deploy that removed them declares it. */
  val removed = EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple)

  /** `NoticeLoans` changed: it reads nothing, notices every loan and drops nothing. */
  val noticeEveryLoan = automation("NoticeLoans")
    .triggeredBy(io.taig.grimm.Fixture.borrowed)
    .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
    .metadata(_ => automaton)

  val changed = EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple, noticeEveryLoan)

  def apply(database: Database): Spec[Any, Throwable] =
    val runner = StoreRunner(model, store(database, model))
    val ringer = StoreRunner(bells, store(database, bells))
    val snapping = StoreRunner(broken, store(database, broken))

    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Automations")(
      suite("The fixture's reactions on a store")(
        NoticingScenarios.reactions.map(scenario =>
          test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
        )*
      ),
      suite("The bell's reactions on a store, its port answered from the port table")(
        NoticingScenarios.rings.map(scenario =>
          test(scenario.title)(ringer.run(scenario).map(result => assertTrue(result == Result.Passed)))
        )*
      ),
      test("a scenario whose automation throws is unreactable on a store, by the class of what it threw"):
        snapping
          .run(NoticingScenarios.unreactable)
          .map(result => assertTrue(result == Result.Unreactable("RingBroken", "java.lang.IllegalStateException")))
      ,
      test("what an automation's command throws fails the run as it is on a store, as in a command scenario"):
        snapping
          .run(NoticingScenarios.snapped)
          .exit
          .map(exit =>
            assertTrue(exit match
              case Exit.Failure(Cause.Fail(thrown: IllegalStateException, _)) =>
                thrown.getMessage == "The notice's pen snapped"
              case _ => false)
          )
      ,
      on("an automation ignores the events appended before it was first registered"): factory =>
        for
          _ <- Store[Task](removed, factory).use:
            _.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
          reaction <- Store[Task](model, factory).use(_.step(noticeLoans))
          head <- factory.backend.use(_.head)
          at <- checkpoint(factory)
        yield assertTrue(reaction == Reaction.Idle, at == Some(head)),
      on("a changed declaration keeps its checkpoint, so it handles what was appended before the change"): factory =>
        for
          _ <- Store[Task](model, factory).use(_.seed(automaton)(joined(Joined(alice)), lend(alice, "1")))
          reaction <- Store[Task](changed, factory).use(_.step(noticeEveryLoan))
        yield assertTrue(reaction match
          case Reaction.Issued(None, List(event)) => event.eventType == "Noticed"
          case _                                  => false),
      on("an automation removed and added again starts at the head"): factory =>
        for
          _ <- Store[Task](model, factory).use:
            _.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
          _ <- Store[Task](removed, factory).use_
          removedAt <- checkpoint(factory)
          reaction <- Store[Task](model, factory).use(_.step(noticeLoans))
        yield assertTrue(removedAt.isEmpty, reaction == Reaction.Idle),
      on("a rejection an automation doesn't drop sets the event aside, and the next step goes on after it"): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed(automaton)(lend(bob, "1"), lend(bob, "2"))
            first <- store.step(noticeLoans)
            second <- store.step(noticeLoans)
            idle <- store.step(noticeLoans)
            at <- checkpoint(factory)
            head <- factory.backend.use(_.head)
            // Bob joins, so the notices that were refused are accepted once they are due again
            _ <- store.seed(automaton)(joined(Joined(bob)))
            _ <- TestClock.adjust(1.second)
            again <- store.step(noticeLoans)
          yield assertTrue(
            undropped(first).contains("NoMember"),
            undropped(second).contains("NoMember"),
            idle == Reaction.Idle,
            at == Some(head),
            again match
              case Reaction.Issued(None, List(event)) => noticeOf(event).book == BookId("1")
              case _                                  => false
          ),
      on("a step moves the checkpoint past the event it handled, and to the head once nothing triggers it"): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), joined(Joined(bob)))
            skipped <- store.step(noticeLoans)
            past <- checkpoint(factory)
            idle <- store.step(noticeLoans)
            head <- factory.backend.use(_.head)
            at <- checkpoint(factory)
          yield assertTrue(
            skipped == Reaction.Skipped(None),
            past.exists(_ < head),
            idle == Reaction.Idle,
            at == Some(head)
          ),
      test("an event handled again mints the same ids for the command it issues, derived from the event's id"):
        def issued(trigger: UUID): Task[Option[UUID]] =
          database.flatMap: factory =>
            // The history comes before the automation is registered, which acquiring then does at the head
            Store[Task](removed, factory).use(_.seed(automaton)(joined(Joined(alice)), lend(alice, "1"))) *>
              Store[Task](model, factory).use: store =>
                for
                  _ <- store.seed(List(stored(lend(alice, "2"), trigger)))
                  reaction <- store.step(noticeLoans)
                yield reaction match
                  case Reaction.Issued(None, List(event)) => Some(noticeOf(event).id)
                  case _                                  => None
        for
          first <- issued(UUID(7, 7))
          again <- issued(UUID(7, 7))
          other <- issued(UUID(7, 8))
        yield assertTrue(first.isDefined, first == again, first != other, first != Some(UUID(7, 7)))
      ,
      on("an event handled again after its command appended, but before its entry was deleted, issues it again"):
        factory =>
          val failing = AtomicBoolean(true)
          val crashing: Backend.Factory[Task] =
            factory.map: backend =>
              new Forwarding(backend):
                override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                  backend.transaction: transaction =>
                    body:
                      new Forwarding.Transaction(transaction):
                        // The first event to be done with crashes
                        override def deleteEntry(runner: RunnerId, taken: Backend.Entry.Taken) =
                          if failing.getAndSet(false) then ZIO.fail(IllegalStateException("crashed"))
                          else transaction.deleteEntry(runner, taken)
          Store[Task](model, crashing).use: store =>
            for
              _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
              crashed <- store.step(noticeLoans).exit
              again <- store.step(noticeLoans)
              notices <- noticesIn(factory)
            yield assertTrue(crashed.isFailure, again == Reaction.Dropped(None, AlreadyNoticed), notices == 1)
      ,
      on("a step reports what it skips and what it drops, by the automation's name, the event and the outcome"):
        factory =>
          for
            recorded <- Ref.make(List.empty[Signal])
            reported <- Store[Task](model, factory, signals = signal => recorded.update(_ :+ signal)).use: store =>
              for
                _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"))
                skipped <- store.step(noticeLoans)
                first <- checkpoint(factory)
                _ <- store.seed(automaton)(noticed(Noticed(id, alice, BookId("2"))), lend(alice, "2"))
                dropped <- store.step(noticeLoans)
                second <- checkpoint(factory)
                signals <- recorded.get
              yield (skipped, dropped, first, second, signals.collect { case signal: Signal.Automation => signal })
          yield reported match
            case (Reaction.Skipped(None), Reaction.Dropped(None, _), Some(first), Some(second), signals) =>
              assertTrue(
                signals == List(
                  Signal.Automation.Skipped("NoticeLoans", first),
                  Signal.Automation.Dropped("NoticeLoans", second, "AlreadyNoticed")
                )
              )
            case other => assertNever(s"Unexpected $other")
    )

  /** The checkpoint of `NoticeLoans` in the database `factory` opens, if it is registered. */
  def checkpoint(factory: Backend.Factory[Task]): Task[Option[Position]] =
    factory.backend.use(_.registry).map(_.get(RunnerId.Automation("NoticeLoans")).map(_.checkpoint))

  /** How many notices the database `factory` opens holds. */
  def noticesIn(factory: Backend.Factory[Task]): Task[Int] =
    factory.backend
      .use: backend =>
        backend.head.flatMap(head => backend.read(query(item("Noticed")()), Position.start, head).compile.count)
      .map(_.toInt)

  /** The name of the rejection an automation didn't drop, if `reaction` is one it didn't drop. */
  def undropped(reaction: Reaction[?, ?]): Option[String] = reaction match
    case Reaction.Undropped(_, rejected) => Some(rejected.rejection.name)
    case _                               => None

  /** `event` as a release of the application stored it, with the id `id`, recorded by the automaton. */
  def stored(event: Emitted[String], id: UUID): Store.Stored =
    Store.Stored(
      event.eventType.name,
      event.eventType.version,
      JsonCirce.encoder(event.eventType.schema)(event.data),
      JsonCirce.encoder(summon[Metadata[io.taig.grimm.Fixture.Author]].schema)(automaton),
      id,
      Instant.EPOCH
    )

  /** The notice `event` holds, which the automation's command emits as its only event. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def noticeOf(event: io.taig.grimm.Event[Any, ?]): Noticed =
    // `Notice` only emits `Noticed`, whose data the store decoded through its schema
    event.data.asInstanceOf[Noticed]
