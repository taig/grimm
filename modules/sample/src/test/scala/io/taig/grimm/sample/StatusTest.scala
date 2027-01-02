package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.*
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Schedule
import zio.Task
import zio.ZIO
import zio.durationInt
import zio.interop.catz.*
import zio.test.*

import scala.concurrent.duration.*

/** A release whose new version of the public schedule is broken: its fold throws on every session scheduled. The store
  * reports it backing off at that session, and the other runners go on: the confirmation of a registration made after
  * it is mailed all the same.
  */
object StatusTest extends ZIOSpecDefault:
  import AgendaScenarios.adaSignedUp
  import AutomationTest.{recording, unexpected}
  import RegistrationScenarios.*

  // A fold that throws is what this version is for
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val BrokenSchedule = projection("Schedule", by = Session)(ScheduleEntry(conference = None, slot = None))
    .on(sessionScheduled)((_, _) => throw IllegalStateException("The schedule is broken"))

  /** The public schedule's next version, which never builds a row. */
  val BrokenPublicSchedule = readModel(BrokenSchedule, scheduleEntry, version = 3, Async)

  /** The conference as the broken release declares it, without publishing it and announcing its cancellations, which
    * read the schedule that works.
    */
  val broken = EventModel("Conference")(
    events,
    constraints = (UserIdentity, LastAdministrator, ConferenceSlug, Chair, VoucherCodes),
    commands = (
      signIn,
      grantAdministrator,
      revokeAdministrator,
      eraseUser,
      createConference,
      renameConference,
      handOverChair,
      issueVoucher,
      scheduleSession,
      cancelSession,
      eraseSpeaker,
      registerForSession,
      submitAbstract,
      recordTranslation
    ),
    readModels = (MyAgenda, ConferenceDirectory, BrokenPublicSchedule),
    automations = (translateAbstract, confirmRegistration)
  )

  /** Runners that look at the store every few milliseconds. */
  val settings: Store.Settings = Store.Settings(poll = 10.milliseconds)

  /** What `read` answers once `done` holds for it, looking every few milliseconds, or a failure after half a minute. */
  def until[A](read: Task[A])(done: A => Boolean): Task[A] =
    read
      .repeat((Schedule.recurUntil(done) && Schedule.spaced(10.millis)).map(_._1))
      .timeoutFail(IllegalStateException("It never came to hold"))(30.seconds)

  def backsOff(acquire: Resource[Task, Store[Task, broken.type]]): Task[TestResult] =
    val schedule = RunnerId.ReadModel(BrokenPublicSchedule.id)
    val confirmations = RunnerId.Automation(confirmRegistration.name)
    acquire.use: store =>
      for
        (mails, mail) <- recording[Mail, Unit](_ => ZIO.unit)
        _ <- store.seed(byAda)(
          userSignedUp(adaSignedUp),
          conferencePublished(ConferencePublished(devconf)),
          sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10))
        )
        scheduled <- store.status.map(_.head)
        _ <- store.execute(registerForSession)(register, byAda)
        status <- store
          .runners((Translator = unexpected[TranslationRequest, Translation]("Translator"), Mailer = mail))
          .surround:
            // The checkpoint moves past the registration as it is taken, so that alone doesn't say that the mail went out
            until(mails.get)(_.nonEmpty) *> until(store.status): status =>
              status.runners.forall:
                case Status.Runner.ReadModel(`schedule`, _, state) => state != Status.State.Running
                case Status.Runner.ReadModel(_, progress, _)       => progress.checkpoint == status.head
                case Status.Runner.Erasure(_, progress, _)         => progress.checkpoint == status.head
                case Status.Runner.Automation(_, progress, _, _)   => progress.checkpoint == status.head
                case _: Status.Runner.Job                          => true
        sent <- mails.get
      yield assertTrue(
        status.runners.collect:
          case Status.Runner.ReadModel(`schedule`, progress, Status.State.BackingOffAt(_, position, exception)) =>
            (position, exception, progress.checkpoint.value < scheduled.value)
        == List((scheduled, classOf[IllegalStateException].getName, true)),
        status.runners.collect { case Status.Runner.Automation(`confirmations`, _, state, attempts) =>
          (state, attempts.setAside)
        } == List((Status.State.Running, Status.SetAside.nothing)),
        status.runners.collect { case Status.Runner.Erasure(_, _, state) => state } == List(Status.State.Running),
        sent.map(_.to) == List("ada@example.com")
      )

  override val spec: Spec[TestEnvironment, Any] = suite("StatusTest")(
    test("a broken async read model version backs off at the event it fails on, on the memory store"):
      backsOff(Store.memory[Task](broken, settings))
    ,
    test("a broken async read model version backs off at the event it fails on, on the Postgres store"):
      backsOff(Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](broken, _, settings)))
    @@ TestAspect.tag("postgres")
  ) @@ TestAspect.withLiveClock
