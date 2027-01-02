package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Fixture
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Noticing.automaton
import io.taig.grimm.Port
import io.taig.grimm.Position
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.Handovers.eventually
import io.taig.grimm.scenario.NoticingScenarios.lend
import io.taig.grimm.scenario.Ports.Broken
import io.taig.grimm.scenario.Ports.noticing
import io.taig.grimm.scenario.Ports.ringing
import io.taig.grimm.scenario.SettingAside.advance
import io.taig.grimm.scenario.SettingAside.setAside
import io.taig.grimm.scenario.Statuses.bellOf
import io.taig.grimm.scenario.Statuses.jobOf
import io.taig.grimm.scenario.WishingScenarios.alice
import io.taig.grimm.scenario.WorkingOff.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Crashed
import io.taig.grimm.store.ErasureRunner
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import zio.Clock
import zio.Promise
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import scala.concurrent.duration.*

/** The part of the conformance suite about since when something fails or pauses, as the status shows it (ADR 0075). The
  * node's clock is the test's, which stands still unless a test moves it.
  */
object Lasting:
  /** The failures of the rows that the job of `status` tries again, and then of those that it gives up. */
  private def failures(status: Status): List[Status.Failure] =
    jobOf(status).toList.flatMap(job => List(job.attempts, job.givingUp).flatMap(_.setAside.most.map(_.failure)))

  private val closed = (_: BookId) => ZIO.fail(Closed())

  private val snapped = (_: BookId) => ZIO.fail(Broken())

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Lasting")(
      on("a row says since when it has failed, which no further failure changes, also once the job gives it up"):
        factory =>
          // Alice never joined, so the last command is refused
          Store[Task](WorkingOff.ordering, factory, pausing(job = "OrderBooks")).use: store =>
            for
              _ <- store.seed(automaton)(wishes("1")) *> advance(10.seconds)
              shown <- List(1.second, 2.seconds, 4.seconds).traverse: pause =>
                store.settle((Supplier = closed)) *> store.status.map(failures) <* advance(pause)
            yield assertTrue(
              shown.flatten.map(failure => failure.since -> failure.times) ==
                List(1, 2, 4).map(after(10.seconds) -> _)
            )
      ,
      on("an event says since when it has failed, which no further failure changes"): factory =>
        Store[Task](ringing, factory, SettingAside.pausing()).use: store =>
          for
            _ <- store.seed(automaton)(lend(alice, "1")) *> advance(10.seconds)
            shown <- List(1.second, 2.seconds, 4.seconds).traverse: pause =>
              store.settle((Bell = snapped)) *> store.status.map(setAside) <* advance(pause)
          yield assertTrue(
            shown.flatten.map(_.failure).map(failure => failure.since -> failure.times) ==
              List(1, 2, 3).map(after(10.seconds) -> _)
          ),
      on("the time that the job paused or was switched off counts, before a row failed first and after that"):
        factory =>
          val refusing = (until: FiniteDuration) => (_: BookId) => ZIO.fail(Port.NotNow(Some(after(until))))
          for
            (first, second) <- Store[Task](tireless, factory, pausing()).use: store =>
              for
                _ <- store.seed(automaton)(wishes("1"))
                _ <- store.settle((Supplier = refusing(1.hour))) *> advance(1.hour)
                _ <- store.settle((Supplier = closed)) *> advance(1.second)
                first <- store.status.map(failures)
                _ <- store.settle((Supplier = refusing(2.hours))) *> advance(1.hour)
                _ <- store.settle((Supplier = closed))
                second <- store.status.map(failures)
              yield (first, second)
            off <- Store[Task](tireless, factory, pausing(enabled = false)).use: store =>
              advance(1.day) *> store.settle((Supplier = closed)) *> store.status.map(failures)
            third <- Store[Task](tireless, factory, pausing()).use: store =>
              store.settle((Supplier = closed)) *> store.status.map(failures)
          yield assertTrue(
            List(first, second, off, third).flatten.map(failure => failure.since -> failure.times) ==
              List(1, 2, 2, 3).map(after(1.hour) -> _)
          )
      ,
      on("a row that an event changed has only failed since it was tried as it is now"): factory =>
        Store[Task](placings, factory, pausing()).use: store =>
          for
            _ <- store.seed(automaton)(wishes("1"))
            _ <- store.settle((Supplier = closed)) *> advance(1.second) *> store.settle((Supplier = closed))
            before <- store.status.map(failures)
            _ <- advance(1.second) *> store.seed(automaton)(wishes("1", book = Some("better")))
            _ <- store.settle((Supplier = closed))
            changed <- store.status.map(failures)
          yield assertTrue(
            before.map(failure => failure.since -> failure.times) == List(after(0.seconds) -> 2),
            changed.map(failure => failure.since -> failure.times) == List(after(2.seconds) -> 1)
          ),
      on("a row that crashed has failed since the attempt began, however late that is noticed"): factory =>
        (Store[Task](placings, factory), Store[Task](placings, factory, pausing())).tupled.use: (dead, store) =>
          for
            _ <- dead.seed(automaton)(wishes("1")) *> advance(10.seconds)
            counted <- dying(supply => dead.settle((Supplier = supply))):
              advance(1.hour) *> store.settle((Supplier = closed)) *> store.status.map(failures)
            _ <- advance(1.second) *> store.settle((Supplier = closed))
            again <- store.status.map(failures)
          yield assertTrue(
            counted == List(Status.Failure(after(10.seconds), times = 1, classOf[Crashed].getName)),
            again == List(Status.Failure(after(10.seconds), times = 2, classOf[Closed].getName))
          ),
      on("every node says since when an event has failed, also after a restart and another version's takeover"):
        factory =>
          for
            (here, there) <- (Store[Task](ringing, factory), Store[Task](ringing, factory)).tupled.use:
              (store, other) =>
                store.seed(automaton)(lend(alice, "1")) *> advance(10.seconds) *> store.settle((Bell = snapped)) *>
                  (store.status.map(setAside), other.status.map(setAside)).tupled
            restarted <- Store[Task](ringing, factory).use(store => advance(1.hour) *> store.status.map(setAside))
            replaced <- Store[Task](noticing, factory).use: store =>
              store.settle((Bell = snapped)) *> store.status.map(setAside)
          yield assertTrue(
            here.map(_.failure) == List(Status.Failure(after(10.seconds), times = 1, classOf[Broken].getName)),
            there == here,
            restarted == here,
            replaced.map(_.failure) == here.map(_.failure.copy(times = 2))
          )
      ,
      on("an automation pauses since its port first asked to be left alone, until the port answers and asks anew"):
        factory =>
          Store[Task](ringing, factory, SettingAside.pausing()).use: store =>
            /** What the status shows once the `bell` was to be rung, before `pause` passes. */
            def rung(bell: BookId => Task[Unit], pause: FiniteDuration): Task[Option[Status.State]] =
              store.settle((Bell = bell)) *> store.status.map(Ports.state) <* advance(pause)
            val refusing = (_: BookId) => ZIO.fail(Port.NotNow())
            for
              _ <- store.seed(automaton)(lend(alice, "1")) *> advance(10.seconds)
              first <- rung(refusing, pause = 1.minute)
              second <- rung(refusing, pause = 2.minutes)
              // No answer either, although it asks for nothing
              _ <- rung(snapped, pause = 1.second)
              third <- rung(refusing, pause = 4.minutes)
              answered <- rung(_ => ZIO.unit, pause = 1.second)
              _ <- store.seed(automaton)(lend(alice, "2"))
              anew <- rung(refusing, pause = 1.minute)
            yield assertTrue(
              List(first, second, third).flatten == List(70.seconds, 190.seconds, 431.seconds)
                .map(until => Status.State.Paused(since = after(10.seconds), until = after(until))),
              answered == Some(Status.State.Running),
              anew == Some(Status.State.Paused(since = after(432.seconds), until = after(492.seconds)))
            )
      ,
      on("every node says since when a job pauses, also after a restart, and once it was switched off and on again"):
        factory =>
          val refusing = (_: BookId) => ZIO.fail(Port.NotNow())
          for
            (here, there) <- (Store[Task](placings, factory), Store[Task](placings, factory)).tupled.use:
              (store, other) =>
                store.seed(automaton)(wishes("1")) *> advance(10.seconds) *> store.settle((Supplier = refusing)) *>
                  (store.status.map(jobOf), other.status.map(jobOf)).tupled
            _ <- Store[Task](placings, factory, pausing(enabled = false)).use: store =>
              advance(1.minute) *> store.settle((Supplier = refusing))
            again <- Store[Task](placings, factory).use: store =>
              store.settle((Supplier = refusing)) *> store.status.map(jobOf)
          yield assertTrue(
            here.map(_.state) == Some(Status.State.Paused(since = after(10.seconds), until = after(70.seconds))),
            there == here,
            again.map(_.state) == Some(Status.State.Paused(since = after(10.seconds), until = after(190.seconds)))
          )
      ,
      on("an answer to a call from before a pause doesn't end it, but starts the time over, as the port did answer"):
        factory =>
          Store[Task](ringing, factory, Ports.bell(concurrency = 2)).use: store =>
            val state = store.status.map(Ports.state)
            val refusing = (_: BookId) => ZIO.fail(Port.NotNow())
            for
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2")) *> advance(10.seconds)
              both <- Pauses.gathering(2)
              _ <- store.settle((Bell = (book: BookId) => both *> refusing(book)))
              first <- state
              _ <- advance(1.minute)
              again <- Pauses.gathering(2)
              // Both are called after the first pause, and one of them is refused before the other one is answered
              late = state.repeatUntil(state => state != first && !state.contains(Status.State.Running)).unit
              _ <- store.settle(
                (Bell = (book: BookId) => again *> (if book == BookId("1") then refusing(book) else late))
              )
              second <- state
              _ <- advance(2.minutes) *> store.settle((Bell = refusing))
              third <- state
            yield assertTrue(
              first == Some(Status.State.Paused(since = after(10.seconds), until = after(70.seconds))),
              second == Some(Status.State.Paused(since = after(70.seconds), until = after(190.seconds))),
              third == Some(Status.State.Paused(since = after(70.seconds), until = after(430.seconds)))
            )
      ,
      on("an automation that the store fails backs off since the first time, also as it takes the next event"):
        factory =>
          for
            down <- Ref.make(false)
            (record, recorded) <- Conformance.recording
            rung <- Ref.make(List.empty[(BookId, Option[Status.State])])
            stores = (
              Store[Task](ringing, breaking(factory, down.get), signals = record),
              Store[Task](ringing, factory)
            )
            (during, again, anew) <- stores.tupled.use: (store, other) =>
              val bell = other.status.map(bellOf)
              val state = bell.map(_.map(_.state))
              val ring = (book: BookId) => state.flatMap(state => rung.update(_ :+ (book, state)))
              // Nothing is left to do, so nothing else fails than what comes next
              val done = bell.map:
                _.exists: bell =>
                  bell.state == Status.State.Running && bell.attempts == Status.Attempts.none &&
                    bell.progress.oldestPending.isEmpty
              other.seed(automaton)(lend(alice, "1"), lend(alice, "2")) *> down.set(true) *> advance(10.seconds) *>
                store
                  .runners((Bell = ring))
                  .surround:
                    for
                      _ <- failing(recorded, Ports.runner, times = 5)
                      during <- rung.get
                      _ <- down.set(false) *> eventually(advance(1.second) *> done)
                      again <- down.set(true) *> Clock.instant
                      _ <- other.seed(automaton)(lend(alice, "3"))
                      _ <- eventually(state.map(!_.contains(Status.State.Running)))
                      anew <- state
                    yield (during, again, anew)
          yield assertTrue(
            // Every call but the first one is made while the automation backs off, among them that for the next event
            during.headOption == Some(BookId("1") -> Some(Status.State.Running)),
            during.drop(1).map((_, state) => state).distinct ==
              List(Some(Status.State.BackingOff(since = after(10.seconds), broken))),
            during.drop(1).exists((book, _) => book == BookId("2")),
            again.isAfter(after(10.seconds)),
            anew == Some(Status.State.BackingOff(since = again, broken))
          )
      ,
      on("every node says since when the store fails a job, also after a restart and once another node runs it"):
        factory =>
          val supply = (_: BookId) => ZIO.succeed(7)
          for
            down <- Ref.make(false)
            (record, recorded) <- Conformance.recording
            placing = Store[Task](placings, breaking(factory, down.get), signals = record)
            first <- placing.use: store =>
              store.seed(automaton)(wishes("1")) *> down.set(true) *> advance(10.seconds) *>
                store
                  .runners((Supplier = supply))
                  .surround(failing(recorded, runner, times = 2) *> store.status.map(jobOf))
            (next, others) <- (placing, Store[Task](placings, factory)).tupled.use: (store, other) =>
              for
                _ <- advance(1.hour)
                before <- other.status.map(jobOf)
                (here, there) <- store
                  .runners((Supplier = supply))
                  .surround:
                    recorded.map(timesFailed(_, runner)).flatMap(past => failing(recorded, runner, times = past + 3)) *>
                      (store.status.map(jobOf), other.status.map(jobOf)).tupled
              yield (here, List(before, there))
          yield assertTrue(
            (first :: next :: others).map(_.map(_.state)).distinct ==
              List(Some(Status.State.BackingOff(since = after(10.seconds), broken)))
          )
      ,
      on("a job has failed since the first time, also if its node was killed and the next one counts a crash"):
        factory =>
          val supply = (_: BookId) => ZIO.succeed(7)
          for
            down <- Ref.make(false)
            killed <- Ref.make(false)
            (record, recorded) <- Conformance.recording
            // Once it is killed, it can't take back what it began
            dead = breaking(factory, down.get).map: backend =>
              new Forwarding(backend):
                override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                  ZIO.whenZIO(killed.get)(ZIO.fail(IllegalStateException("The node is gone"))) *>
                    backend.transaction(body)
            _ <- Store[Task](placings, dead, signals = record).use: store =>
              store.seed(automaton)(wishes("1")) *> down.set(true) *> advance(10.seconds) *>
                store
                  .runners((Supplier = supply))
                  .surround(failing(recorded, runner, times = 2) *> killed.set(true))
            (signal, signals) <- Conformance.recording
            state <- Store[Task](placings, breaking(factory, down.get), signals = signal).use: store =>
              // The crash sets the row aside, so the clock has to move on before the store fails it again
              store
                .runners((Supplier = supply))
                .surround:
                  eventually(advance(1.second) *> signals.map(timesFailed(_, runner) >= 2)) *> store.status.map(jobOf)
            crashed <- signals.map(_.count { case _: Signal.Job.Crashed => true; case _ => false })
          yield assertTrue(
            crashed == 1,
            state.map(_.state) == Some(Status.State.BackingOff(since = after(10.seconds), broken))
          )
      ,
      on("a job has failed since the first time, also if its port refused it or failed in between"): factory =>
        for
          down <- Ref.make(false)
          (record, recorded) <- Conformance.recording
          // What the supplier says at each call in turn
          answers <- Ref.make(List(ZIO.succeed(7), ZIO.fail(Port.NotNow()), ZIO.fail(Closed())))
          supply = (_: BookId) =>
            answers.modify(answers => (answers.headOption.getOrElse(ZIO.succeed(7)), answers.drop(1))).flatten
          (paused, set, state) <- Store[Task](placings, breaking(factory, down.get), pausing(), record).use: store =>
            val job = store.status.map(jobOf)
            store.seed(automaton)(wishes("1")) *> down.set(true) *> advance(10.seconds) *> store
              .runners((Supplier = supply))
              .surround:
                for
                  _ <- eventually(recorded.map(timesFailed(_, runner) >= 1))
                  _ <- eventually(advance(1.second) *> job.map(_.exists(pauses)))
                  paused <- job
                  _ <- advance(1.minute) *> eventually(job.map(_.exists(_.attempts.setAside.count == 1)))
                  set <- job
                  _ <- eventually(advance(1.second) *> recorded.map(timesFailed(_, runner) >= 3))
                  state <- job
                yield (paused, set, state)
        yield assertTrue(
          paused.map(_.attempts) == Some(Status.Attempts.none),
          set.map(_.state) == Some(Status.State.Running),
          state.map(_.state) == Some(Status.State.BackingOff(since = after(10.seconds), broken))
        ),
      on("what ends well while the runner backs off ends its failure, also if it began before that"): factory =>
        for
          _ <- Store[Task](ringing, factory).use(_.seed(automaton)(lend(alice, "1"), lend(alice, "2")))
          loan <- Ports.loans(factory).map(_.head)
          (record, recorded) <- Conformance.recording
          answered <- Promise.make[Nothing, Unit]
          ring = (book: BookId) => answered.await.when(book == BookId("2")).unit
          stuck = breaking(factory, ZIO.succeed(true), of = _.position == loan)
          (before, anew) <- Store[Task](ringing, stuck, Ports.bell(concurrency = 2), record).use: store =>
            val bell = store.status.map(bellOf)
            val state = bell.map(_.map(_.state))
            advance(10.seconds) *> store
              .runners((Bell = ring))
              .surround:
                for
                  _ <- eventually(bell.map(_.exists(_.attempts.running.size == 2)))
                  _ <- failing(recorded, Ports.runner, times = 3)
                  before <- state
                  _ <- answered.succeed(()) *> eventually(bell.map(_.exists(_.attempts.running.size == 1)))
                  failed <- recorded.map(timesFailed(_, Ports.runner))
                  _ <- eventually(advance(1.second) *> recorded.map(timesFailed(_, Ports.runner) >= failed + 2))
                  anew <- state
                yield (before, anew)
        yield assertTrue(
          before == Some(Status.State.BackingOff(since = after(10.seconds), broken)),
          anew.exists:
            case Status.State.BackingOff(since, _) => since.isAfter(after(10.seconds))
            case _                                 => false
        ),
      on("a failure that a node records although another one runs the runners by then ends with its next success"):
        factory =>
          Store[Task](ringing, factory).use: store =>
            val bell = store.status.map(bellOf)
            val done = (position: Position) =>
              bell.map(_.exists(bell => bell.progress.checkpoint == position && bell.attempts == Status.Attempts.none))
            store
              .runners((Bell = (_: BookId) => ZIO.unit))
              .surround:
                for
                  _ <- store.seed(automaton)(lend(alice, "1")) *> head(factory).flatMap(head => eventually(done(head)))
                  recorded <- recording(factory, Ports.runner)
                  stale <- bell.map(_.map(_.state))
                  _ <- store.seed(automaton)(lend(alice, "2")) *> head(factory).flatMap(head => eventually(done(head)))
                  _ <- eventually(bell.map(_.exists(_.state == Status.State.Running)))
                yield assertTrue(recorded, stale == Some(Status.State.BackingOff(since = after(10.seconds), broken)))
      ,
      on("an automation and a job that the store failed don't show so anymore once settling got everything done"):
        factory =>
          for
            (bellBefore, bellAfter) <- Store[Task](ringing, factory).use: store =>
              val state = store.status.map(Ports.state)
              store.seed(automaton)(lend(alice, "1")) *> recording(factory, Ports.runner) *>
                (state <* store.settle((Bell = (_: BookId) => ZIO.unit)), state).tupled
            (jobBefore, jobAfter) <- Store[Task](placings, factory).use: store =>
              val state = store.status.map(jobOf(_).map(_.state))
              store.seed(automaton)(wishes("1")) *> recording(factory, runner) *>
                (state <* store.settle((Supplier = (_: BookId) => ZIO.succeed(7))), state).tupled
          yield assertTrue(
            List(bellBefore, jobBefore).flatten ==
              List.fill(2)(Status.State.BackingOff(since = after(10.seconds), broken)),
            List(bellAfter, jobAfter).flatten == List.fill(2)(Status.State.Running)
          )
      ,
      on("an async read model backs off since it first failed at an event, until it folds it"): factory =>
        val fragility = Fragility()
        val fragile = RunnerId.ReadModel(fragility.Fragile.id)
        for
          (record, recorded) <- Conformance.recording
          (position, during, over) <- Store[Task](fragility.model, factory, signals = record).use: store =>
            val state = store.status.map(_.runners.find(_.runner == fragile).map(_.state))
            for
              _ <- ZIO.succeed(fragility.failing.set(true))
              _ <- store.seed(Deliveries.author)(
                Fixture.bookMoved(Fixture.BookMoved(BookId("1"), Deliveries.back, Deliveries.front))
              )
              position <- head(factory)
              _ <- advance(10.seconds)
              (during, over) <- store.runners.surround:
                for
                  _ <- failing(recorded, fragile, times = 4)
                  during <- state
                  _ <- ZIO.succeed(fragility.failing.set(false))
                  _ <- eventually(advance(1.second) *> state.map(_ != during))
                  over <- state
                yield (during, over)
            yield (position, during, over)
        yield assertTrue(
          during == Some(Status.State.BackingOffAt(since = after(10.seconds), position, broken)),
          over == Some(Status.State.Running)
        )
      ,
      on("the erasure runner has failed for as long, also if a takeover has it erase everything again"): factory =>
        val erasing = ErasureRunner.id(Takeovers.model.erasing)
        for
          _ <- Store[Task](Takeovers.model, factory).use(_.seed("ada")(Takeovers.borrowed))
          // It doesn't keep the guestbook, so no erasure reaches that until a version does again
          _ <- Store[Task](Takeovers.Changed.readModels, factory).use: store =>
            store.seed("ada")(Takeovers.forgotten(Takeovers.Forgotten("ada"))) *> store.settle
          failed <- recording(factory, erasing)
          erasure <- Store[Task](Takeovers.model, factory).use: store =>
            store.status.map(_.runners.collectFirst { case erasure: Status.Runner.Erasure => erasure })
        yield assertTrue(
          failed,
          erasure.map(_.progress.checkpoint) == Some(Position.start),
          erasure.map(_.state) == Some(Status.State.BackingOffAt(since = after(10.seconds), Position.start, broken))
        )
    ) @@ TestAspect.timeout(Handovers.limit)

  /** The class of what fails a runner here, be it a store of [[breaking]], a [[Fragility]] or what is [[recording]]. */
  private val broken = classOf[IllegalStateException].getName

  /** Whether `job` pauses by now. */
  private def pauses(job: Status.Runner.Job): Boolean = job.state match
    case _: Status.State.Paused => true
    case _                      => false

  /** Records in the database that `factory` opens that `runner` has failed for long. */
  private def recording(factory: Backend.Factory[Task], runner: RunnerId): Task[Boolean] =
    val failure = Backend.Failure(since = after(10.seconds), Position.start, broken)
    factory.backend.use: backend =>
      backend.registry
        .map(_.get(runner))
        .flatMap: registration =>
          backend.swap(runner, registration, registration.map(_.copy(failure = Some(failure))))

  /** `factory`, whose stores can't append anything while they are `down`, nor delete the entry `of` what they did. */
  private def breaking(
      factory: Backend.Factory[Task],
      down: Task[Boolean],
      of: Backend.Entry.Taken => Boolean = _ => true
  ): Backend.Factory[Task] =
    val unlessDown = ZIO.whenZIO(down)(ZIO.fail(IllegalStateException("The disk is full")))
    factory.map: backend =>
      new Forwarding(backend):
        override def appending[A](body: Backend.Appending[Task] => Task[A]) = unlessDown *> backend.appending(body)

        override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
          backend.transaction: transaction =>
            body:
              new Forwarding.Transaction(transaction):
                override def deleteEntry(runner: RunnerId, taken: Backend.Entry.Taken) =
                  unlessDown.when(of(taken)) *> transaction.deleteEntry(runner, taken)

  /** How often `runner` backed off, as `signals` say. */
  private def timesFailed(signals: List[Signal], runner: RunnerId): Int = signals.count:
    case Signal.Runner.BackingOff(`runner`, _, _, _) => true
    case _                                           => false

  /** Moves the clock on from the first failure of `runner` that is `recorded`, until it backed off `times` times in
    * all. A failure is written down after it is reported, so all but the last one are by then.
    */
  private def failing(recorded: Task[List[Signal]], runner: RunnerId, times: Int): Task[Unit] =
    val failures = recorded.map(timesFailed(_, runner))
    eventually(failures.map(_ > 0)) *> eventually(advance(1.second) *> failures.map(_ >= times))
