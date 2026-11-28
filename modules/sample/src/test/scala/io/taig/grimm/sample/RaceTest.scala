package io.taig.grimm.sample

import cats.data.NonEmptyList
import cats.effect.Resource
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Conflict
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

/** Two users race for the last seat of a session: grace's registration lands between ada's read and her append. */
object RaceTest extends ZIOSpecDefault:
  import RegistrationScenarios.*

  /** An in-memory backend that runs what `interleave` holds, once, right before the next append. */
  def interleaved(interleave: Ref[Task[Unit]]): Resource[Task, Backend[Task]] =
    Resource
      .eval(MemoryBackend[Task])
      .map: backend =>
        new Backend[Task]:
          override def head = backend.head
          override def read(query: Query, after: Position, upTo: Position) = backend.read(query, after, upTo)
          override def append(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]) =
            interleave.getAndSet(ZIO.unit).flatten *> backend.append(events, condition)

  /** Ada registers for the keynote's only seat, while grace takes it between ada's read and her append. */
  def race(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      result <- Store[Task](conference, interleaved(interleave), settings).use: store =>
        for
          _ <- store.seed(byAda)(
            conferencePublished(ConferencePublished(devconf)),
            sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 1))
          )
          _ <- interleave.set(
            store.execute(registerForSession)(RegisterForSession(grace, keynote, devconf), byAda).unit
          )
          result <- store.execute(registerForSession)(register, byAda)
        yield result
    yield result

  override def spec: Spec[TestEnvironment, Any] = suite("RaceTest")(
    test("the race's loser is decided again and finds the session full"):
      race(Store.Settings.default).map(result => assertTrue(result == Left(SessionFull)))
    ,
    test("without retries, the loser's lost race is a conflict after one attempt"):
      race(Store.Settings(retries = 0)).map(result => assertTrue(result == Left(Conflict(1))))
  )
