package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

/** The agenda handler answers with every session the user holds a seat in as the async Public schedule shows it, on
  * either store.
  */
object AgendaHandlerTest extends ZIOSpecDefault:
  import RegistrationScenarios.{ada, byAda, devconf, grace, keynote, lateMorning, morning, workshop}
  import ScheduleScenarios.{early, opening, speaking, withLinus}

  val translate: Translator.Handler[Task] = request => ZIO.succeed(Translation(request.text))
  val mail: Mailer.Handler[Task] = _ => ZIO.unit
  val transcribe: Transcriber.Handler[Task] = request => ZIO.succeed(Transcript(request.address))

  def handler(acquire: Resource[Task, Store[Task, conferenceModel.type]]): Spec[Any, Throwable] =
    suite("handleAgenda")(
      test("answers with the user's sessions as the schedule shows them, and those it doesn't show yet without a slot"):
        acquire.use: store =>
          for
            _ <- store.seed(byAda)(
              conferencePublished(ConferencePublished(devconf)),
              sessionScheduled(withLinus),
              sessionScheduled(SessionScheduled(workshop, devconf, lateMorning, capacity = 20))
            )
            settled <- store.settle((Translator = translate, Mailer = mail, Transcriber = transcribe))
            _ <- store.seed(byAda)(sessionScheduled(SessionScheduled(opening, devconf, early, capacity = 20)))
            _ <- handleRegistration(store)(ada, keynote, devconf)
            _ <- handleRegistration(store)(ada, opening, devconf)
            _ <- handleRegistration(store)(grace, workshop, devconf)
            agenda <- handleAgenda(store)(ada)
          yield assertTrue(
            agenda == Map(
              keynote -> ScheduleEntry(
                Some(devconf),
                Some(morning),
                Some(speaking(Revealed(SessionScenarios.linus, SessionScenarios.details.name)))
              ),
              opening -> ScheduleEntry(conference = None, slot = None)
            ),
            settled == Settled(Nil)
          )
      ,
      test("answers a user without a registration with an empty agenda"):
        acquire.use(store => handleAgenda(store)(ada).map(agenda => assertTrue(agenda.isEmpty)))
    )

  override val spec: Spec[TestEnvironment, Any] = suite("AgendaHandlerTest")(
    suite("memory")(handler(Store.memory[Task](conferenceModel))),
    suite("postgres")(handler(Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](conferenceModel, _))))
      @@ TestAspect.tag("postgres")
  ) @@ TestAspect.withLiveClock
