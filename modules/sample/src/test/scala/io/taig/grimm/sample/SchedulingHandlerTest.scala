package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

import scala.concurrent.duration.*

/** The scheduling handler answers with the conference's schedule that already holds the new session: it awaits the
  * async Public schedule before it looks the schedule up, on either store, while the runners run.
  */
object SchedulingHandlerTest extends ZIOSpecDefault:
  import RegistrationScenarios.{ada, devconf, grace, keynote, morning}
  import ScheduleScenarios.early

  /** Runners that look at the store every few milliseconds. */
  val settings: Store.Settings = Store.Settings(poll = 10.milliseconds)

  def handler(acquire: Resource[Task, Store[Task, conferenceModel.type]]): Spec[Any, Throwable] =
    suite("handleScheduling")(
      test("answers with the conference's schedule that already holds the new session, in the order of their slots"):
        acquire.use: store =>
          runners(
            store,
            translate = request => ZIO.succeed(Translation(request.text)),
            mail = _ => ZIO.unit,
            transcribe = request => ZIO.succeed(Transcript(request.address))
          ).surround:
            for
              _ <- store.seed(RegistrationScenarios.byAda)(
                conferenceCreated(ConferenceScenarios.created),
                chairAppointed(ChairAppointed(devconf, ada)),
                sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10))
              )
              response <- handleScheduling(store)(ada, devconf, early, capacity = 10)
            yield response match
              case SchedulingResponse.Scheduled(session, schedule) => assertTrue(schedule == List(session, keynote))
              case other                                           => assertNever(s"Unexpected $other")
      ,
      test("answers a refusal with the rejection's name"):
        acquire.use: store =>
          for
            _ <- store.seed(RegistrationScenarios.byAda)(
              conferenceCreated(ConferenceScenarios.created),
              chairAppointed(ChairAppointed(devconf, ada))
            )
            response <- handleScheduling(store)(grace, devconf, early, capacity = 10)
          yield assertTrue(response == SchedulingResponse.Refused("NotChair"))
    )

  override val spec: Spec[TestEnvironment, Any] = suite("SchedulingHandlerTest")(
    suite("memory")(handler(Store.memory[Task](conferenceModel, settings))),
    suite("postgres")(
      handler(Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](conferenceModel, _, settings)))
    ) @@ TestAspect.tag("postgres")
  ) @@ TestAspect.withLiveClock
