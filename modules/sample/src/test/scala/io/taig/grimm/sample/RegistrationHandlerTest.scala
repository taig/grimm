package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Task
import zio.interop.catz.*
import zio.test.*

import scala.collection.immutable.SortedMap

/** The registration handler answers with the agenda that already holds the registration it made: read-your-writes on
  * the inline My agenda, on either store.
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

  override def spec: Spec[TestEnvironment, Any] = suite("RegistrationHandlerTest")(
    suite("memory")(handler(Store.memory[Task](conferenceModel))),
    suite("postgres")(handler(Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](conferenceModel, _))))
      @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
  )
