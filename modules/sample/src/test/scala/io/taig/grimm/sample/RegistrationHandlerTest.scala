package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

import scala.collection.immutable.SortedMap

/** The registration handler answers with the agenda that already holds the registration it made: read-your-writes on
  * the inline My agenda, on either store. It answers a rejection and a lost race differently: the user can't have the
  * seat, or may try again.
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

  /** Grace takes a seat between the read and the append of the registration the handler executes, with no retries left.
    */
  val lostRace: Task[RegistrationResponse] =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      factory <- RaceTest.interleaved(interleave)
      response <- Store[Task](conferenceModel, factory, Store.Settings(retries = 0)).use: store =>
        for
          _ <- store.seed(byAda)(
            conferencePublished(ConferencePublished(devconf)),
            sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10))
          )
          _ <- interleave.set(
            store.execute(registerForSession)(RegisterForSession(grace, keynote, devconf), Author(Some(grace))).unit
          )
          response <- handleRegistration(store)(ada, keynote, devconf)
        yield response
    yield response

  override def spec: Spec[TestEnvironment, Any] = suite("RegistrationHandlerTest")(
    suite("memory")(
      handler(Store.memory[Task](conferenceModel)),
      test("answers a lost race as busy, not as a refusal, so the user can try again"):
        lostRace.map(response => assertTrue(response == RegistrationResponse.Busy))
    ),
    suite("postgres")(handler(Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](conferenceModel, _))))
      @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
  )
