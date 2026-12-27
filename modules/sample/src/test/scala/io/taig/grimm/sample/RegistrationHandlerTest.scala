package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.scenario.Forwarding
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

import scala.collection.immutable.SortedMap

/** The registration handler answers with the agenda as the registration it made left it: read-your-writes on the inline
  * My agenda, on either store. A registration that races another one is answered like any other.
  */
object RegistrationHandlerTest extends ZIOSpecDefault:
  import RegistrationScenarios.*

  def handler(acquire: Resource[Task, Store[Task, conferenceModel.type]]): Spec[Any, Throwable] =
    suite("handleRegistration")(
      test("answers with the agenda that already holds the new registration"):
        acquire.use: store =>
          for
            _ <- store.seed(byAda)(
              conferencePublished(ConferencePublished(devconf)),
              sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10)),
              sessionScheduled(
                SessionScheduled(workshop, devconf, TimeSlot(morning.end, lateMorning.end), capacity = 10)
              )
            )
            first <- handleRegistration(store)(ada, keynote, devconf)
            second <- handleRegistration(store)(ada, workshop, devconf)
          yield (first, second) match
            case (RegistrationResponse.Created(_, before), RegistrationResponse.Created(_, after)) =>
              assertTrue(
                before == SortedMap(keynote -> morning),
                after == SortedMap(keynote -> morning, workshop -> TimeSlot(morning.end, lateMorning.end))
              )
            case other => assertNever(s"Unexpected $other")
      ,
      test("answers a refusal with the rejection's name"):
        acquire.use: store =>
          for
            _ <- store.seed(byAda)(
              conferencePublished(ConferencePublished(devconf)),
              sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 1))
            )
            _ <- handleRegistration(store)(grace, keynote, devconf)
            response <- handleRegistration(store)(ada, keynote, devconf)
          yield assertTrue(response == RegistrationResponse.Refused("SessionFull"))
    )

  /** Grace takes the last seat between the read and the append of the registration the handler executes. */
  val lostRace: Task[RegistrationResponse] =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      factory <- RaceTest.interleaved(interleave)
      response <- Store[Task](conferenceModel, factory).use: store =>
        for
          _ <- store.seed(byAda)(
            conferencePublished(ConferencePublished(devconf)),
            sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 1))
          )
          _ <- interleave.set(
            store.execute(registerForSession)(RegisterForSession(grace, keynote, devconf), Author(Some(grace))).unit
          )
          response <- handleRegistration(store)(ada, keynote, devconf)
        yield response
    yield response

  /** The chair cancels the session right after the registration that the handler executes was appended. Gives what the
    * handler answers, and the user's agenda once it did.
    */
  val cancelledSince: Task[(RegistrationResponse, SortedMap[SessionId, TimeSlot])] =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      database <- MemoryDatabase.empty[Task]
      interleaved = database.factory.map: backend =>
        new Forwarding(backend):
          override def appending[A](body: Backend.Appending[Task] => Task[A]) =
            backend.appending(body) <* interleave.getAndSet(ZIO.unit).flatten
      result <- Store[Task](conferenceModel, interleaved).use: store =>
        for
          _ <- store.seed(byAda)(
            conferenceCreated(ConferenceScenarios.created),
            chairAppointed(ChairAppointed(devconf, ada)),
            conferencePublished(ConferencePublished(devconf)),
            sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 1))
          )
          _ <- interleave.set(store.execute(cancelSession)(CancelSession(keynote), byAda).unit)
          response <- handleRegistration(store)(ada, keynote, devconf)
          page <- store.get(MyAgenda, ada)
        yield (response, page.sessions)
    yield result

  override val spec: Spec[TestEnvironment, Any] = suite("RegistrationHandlerTest")(
    suite("memory")(
      handler(Store.memory[Task](conferenceModel)),
      test("answers a lost race for the last seat as a full session"):
        lostRace.map(response => assertTrue(response == RegistrationResponse.Refused("SessionFull")))
      ,
      test("answers with the agenda that the registration left, also if the session is cancelled right after it"):
        cancelledSince.map:
          case (RegistrationResponse.Created(_, agenda), now) =>
            assertTrue(agenda == SortedMap(keynote -> morning), now.isEmpty)
          case (other, _) => assertNever(s"Unexpected $other")
    ),
    suite("postgres")(handler(Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](conferenceModel, _))))
      @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
  )
