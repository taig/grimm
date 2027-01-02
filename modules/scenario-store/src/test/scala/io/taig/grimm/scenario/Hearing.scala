package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.scenario.Conformance.event
import io.taig.grimm.scenario.RunnerLocks.named
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Import
import io.taig.grimm.store.Imported
import io.taig.grimm.store.NewEvent
import zio.Fiber
import zio.Ref
import zio.Task
import zio.UIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant

/** The part of the conformance suite about what wakes the runners: a node is told of every append, whoever made it (ADR
  * 0067). What a node is told that lost its connection is up to each backend, as only it knows how to cut one.
  */
object Hearing:
  import Handovers.eventually
  import Handovers.opened
  import Takeovers.*

  /** What a node was told, as long as it is there.
    *
    * @param heads
    *   the head of the store each time that the node was told of an append, in order
    * @param telling
    *   ends once nothing is told anymore
    */
  final case class Told(heads: UIO[List[Position]], telling: Fiber[Throwable, Unit])

  /** Notes what `node` of `backend` is told from now on. */
  def told(backend: Backend[Task], node: Backend.Node[Task]): Task[Told] =
    for
      heads <- Ref.make(List.empty[Position])
      telling <- node.appended.evalMap(_ => backend.head.flatMap(head => heads.update(_ :+ head))).compile.drain.fork
    yield Told(heads.get, telling)

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    /** Appends `events` through `backend`, and answers with the head after them. */
    def append(backend: Backend[Task])(events: NonEmptyList[NewEvent]): Task[Position] =
      backend.appending(_.insert(events, condition = None)) *> backend.head

    /** Waits until `told` was told of an append and found the head at `position` then. */
    def reaches(told: Told, position: Position): Task[Unit] =
      eventually(told.heads.map(_.lastOption.contains(position)))

    suite("Hearing of appends")(
      on("a node is told at first, and then of what anybody appends, which the head shows by then"): factory =>
        factory.backend
          .mproduct(_.named("ada"))
          .use: (backend, ada) =>
            factory.backend.use: other =>
              for
                before <- append(other)(NonEmptyList.of(event(1, "A")))
                told <- told(backend, ada)
                _ <- reaches(told, before)
                _ <- append(other)(NonEmptyList.of(event(2, "A"), event(3, "B"))).flatMap(reaches(told, _))
                _ <- append(backend)(NonEmptyList.of(event(4, "A"))).flatMap(reaches(told, _))
                heads <- told.heads
                _ <- told.telling.interrupt
              yield assertTrue(heads.headOption.contains(before)),
      on("a node is told of a history that is imported"): factory =>
        factory.backend
          .mproduct(_.named("ada"))
          .use: (backend, ada) =>
            val history = Stream(List(Imported(borrowed, recorded = Instant.EPOCH, metadata = "ada")))
            for
              told <- told(backend, ada)
              _ <- reaches(told, Position.start)
              _ <- Import[Task](model, factory, since = Instant.EPOCH)(history)
              imported <- backend.head
              _ <- reaches(told, imported)
              _ <- told.telling.interrupt
            yield assertTrue(imported > Position.start)
      ,
      on("a node that is gone is told nothing anymore"): factory =>
        factory.backend.use: backend =>
          for
            ada <- opened(backend.named("ada"))
            told <- told(backend, ada.store)
            _ <- eventually(told.heads.map(_.nonEmpty))
            telling <- Handovers.pending(told.telling)
            _ <- ada.close
            ended <- told.telling.await
          yield assertTrue(telling, ended.isSuccess)
    ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(Handovers.limit)
