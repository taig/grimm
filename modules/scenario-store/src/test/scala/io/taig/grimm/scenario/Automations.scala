package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Conflict
import io.taig.grimm.Emitted
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.given
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Metadata
import io.taig.grimm.Noticing.*
import io.taig.grimm.Position
import io.taig.grimm.automation
import io.taig.grimm.scenario.Conformance.*
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Step
import io.taig.grimm.store.Store
import io.taig.otter.JsonCirce
import zio.Exit
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertNever
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean

/** The part of the conformance suite about automations: the fixture's reaction scenarios on a store, and how an
  * automation's checkpoint is registered, kept and moved across deploys, failures and redelivery.
  */
object Automations:
  /** The event model without its automations, as a deploy that removed them declares it. */
  val removed = EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple)

  /** `NoticeLoans` changed: it reads nothing, notices every loan and drops conflicts alone. */
  val noticeEveryLoan = automation("NoticeLoans")
    .triggeredBy(io.taig.grimm.Fixture.borrowed)
    .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
    .drops(Conflict)
    .metadata(_ => automaton)

  val changed = EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple, noticeEveryLoan)

  def apply(database: Database): Spec[Any, Throwable] =
    val runner = StoreRunner(model, store(database, model))
    val ringer = StoreRunner(bells, store(database, bells))

    def on(name: String)(f: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(f))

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
      on("an automation ignores the events appended before it was first registered"): factory =>
        for
          _ <- Store[Task](removed, factory).use:
            _.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
          step <- Store[Task](model, factory).use(_.step(noticeLoans))
          head <- factory.backend.use(_.head)
          at <- checkpoint(factory)
        yield assertTrue(step == Step.Idle, at == Some(head)),
      on("a changed declaration keeps its checkpoint, so it handles what was appended before the change"): factory =>
        for
          _ <- Store[Task](model, factory).use(_.seed(automaton)(joined(Joined(alice)), lend(alice, "1")))
          step <- Store[Task](changed, factory).use(_.step(noticeEveryLoan))
        yield assertTrue(step match
          case Step.Issued(List(event)) => event.eventType == "Noticed"
          case _                        => false),
      on("an automation removed and added again starts at the head"): factory =>
        for
          _ <- Store[Task](model, factory).use:
            _.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
          _ <- Store[Task](removed, factory).use_
          removedAt <- checkpoint(factory)
          step <- Store[Task](model, factory).use(_.step(noticeLoans))
        yield assertTrue(removedAt.isEmpty, step == Step.Idle),
      on("a rejection an automation doesn't drop stops it at the event, keeping its checkpoint"): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed(automaton)(lend(bob, "1"), lend(bob, "2"))
            before <- checkpoint(factory)
            first <- store.step(noticeLoans).exit
            second <- store.step(noticeLoans).exit
            after <- checkpoint(factory)
          yield assertTrue(
            first == second,
            undropped(first).contains("NoMember"),
            before == Some(Position.start),
            after == before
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
          yield assertTrue(skipped == Step.Skipped, past.exists(_ < head), idle == Step.Idle, at == Some(head)),
      test("an event delivered again mints the same ids for the command it issues, derived from the event's id"):
        def issued(trigger: UUID): Task[Option[UUID]] =
          database.flatMap: factory =>
            Store[Task](model, factory).use: store =>
              for
                _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"))
                _ <- store.reregister(noticeLoans)
                _ <- store.seed(List(stored(lend(alice, "2"), trigger)))
                step <- store.step(noticeLoans)
              yield step match
                case Step.Issued(List(event)) => Some(noticeOf(event).id)
                case _                        => None
        for
          first <- issued(UUID(7, 7))
          again <- issued(UUID(7, 7))
          other <- issued(UUID(7, 8))
        yield assertTrue(first.isDefined, first == again, first != other, first != Some(UUID(7, 7)))
      ,
      on("an event delivered again after its command appended, but before its checkpoint moved, issues it again"):
        factory =>
          val failing = AtomicBoolean(true)
          val crashing: Backend.Factory[Task] =
            factory.map: backend =>
              new Forwarding(backend):
                override def advanceAutomation(name: String, from: Position, to: Position): Task[Boolean] =
                  if failing.getAndSet(false) then ZIO.fail(IllegalStateException("crashed"))
                  else backend.advanceAutomation(name, from, to)
          Store[Task](model, crashing).use: store =>
            for
              _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
              crashed <- store.step(noticeLoans).exit
              again <- store.step(noticeLoans)
              notices <- noticesIn(factory)
            yield assertTrue(crashed.isFailure, again == Step.Dropped(AlreadyNoticed), notices == 1)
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
            case (Step.Skipped, Step.Dropped(_), Some(first), Some(second), signals) =>
              assertTrue(
                signals == List(
                  Signal.Automation.Skipped("NoticeLoans", first),
                  Signal.Automation.Dropped("NoticeLoans", second, "AlreadyNoticed")
                )
              )
            case other => assertNever(s"Unexpected $other")
      ,
      on("a stopped automation backs off and shows so in status, then resumes once the event succeeds"): factory =>
        for
          recorded <- Ref.make(List.empty[Signal])
          record = (signal: Signal) => recorded.update(_ :+ signal)
          runner = RunnerId.Automation("NoticeLoans")
          (registered, (stopped, notices), resumed) <- Store[Task](model, factory, quick, record).use: store =>
            for
              registered <- store.status
              _ <- store.seed(automaton)(lend(bob, "1"), lend(bob, "2"))
              stopped <- store.runners.surround:
                for
                  stopped <- store.status.repeatUntil(_.runners.exists(_.state != Status.State.Running))
                  // Bob joins, so the notice the automation stopped at is accepted when it tries again
                  _ <- store.seed(automaton)(joined(Joined(bob)))
                  _ <- recorded.get.repeatUntil(_.contains(Signal.Runner.Resumed(runner)))
                  // Both loans, the one it stopped at and the one after it
                  notices <- noticesIn(factory).repeatUntil(_ == 2)
                yield (stopped, notices)
              resumed <- store.status
            yield (registered, stopped, resumed)
          signals <- recorded.get
        yield assertTrue(
          registered.runners.filterNot(_.runner == RunnerId.Erasure) == List(
            Status.Runner(runner, Position.start, oldestPending = None, Status.State.Running),
            Status.Runner(RunnerId.Automation("NoticeRareGifts"), Position.start, None, Status.State.Running)
          ),
          stopped.runners.find(_.runner == runner).map(_.state) match
            case Some(Status.State.BackingOff(position, exception)) =>
              // The first loan, past the checkpoint at which the automation was registered
              position > Position.start && exception == classOf[Defect.Undropped].getName
            case _ => false
          ,
          signals.exists:
            case Signal.Runner.BackingOff(`runner`, Some(_), exception, _) =>
              exception == classOf[Defect.Undropped].getName
            case _ => false
          ,
          resumed.runners.forall(_.state == Status.State.Running),
          notices == 2
        ),
      on("the runners run every automation to the head"): factory =>
        Store[Task](model, factory, quick).use: store =>
          store.runners.surround:
            for
              _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
              notices <- noticesIn(factory).repeatUntil(_ == 2)
            yield assertTrue(notices == 2)
    ) @@ TestAspect.withLiveClock

  /** The checkpoint of `NoticeLoans` in the database `factory` opens, if it is registered. */
  def checkpoint(factory: Backend.Factory[Task]): Task[Option[Position]] =
    factory.backend.use(_.automations).map(_.find(_.name == "NoticeLoans").map(_.checkpoint))

  /** How many notices the database `factory` opens holds. */
  def noticesIn(factory: Backend.Factory[Task]): Task[Int] =
    factory.backend
      .use: backend =>
        backend.head.flatMap(head => backend.read(query(item("Noticed")()), Position.start, head).compile.count)
      .map(_.toInt)

  /** The name of the outcome an automation didn't drop, if `exit` failed on one. */
  def undropped(exit: Exit[Throwable, ?]): Option[String] = exit match
    case Exit.Failure(cause) => cause.failureOption.collect { case Defect.Undropped(_, _, outcome) => outcome }
    case Exit.Success(_)     => None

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
