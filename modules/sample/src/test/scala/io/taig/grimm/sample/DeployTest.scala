package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.EventModel
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Ref
import zio.Task
import zio.interop.catz.*
import zio.test.*

import scala.collection.immutable.SortedMap

/** A deploy that adds My agenda to a conference that already has registrations: acquiring the store builds it from the
  * events before it serves, so the first fetch already holds every registration made before it existed.
  */
object DeployTest extends ZIOSpecDefault:
  import RegistrationScenarios.*

  /** The conference as the release before My agenda declared it. */
  val yesterday = EventModel("Conference")(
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
      registerForSession
    )
  )

  val afternoon: TimeSlot = TimeSlot(morning.end, lateMorning.end)

  def deploy(
      before: Resource[Task, Store[Task, yesterday.type]],
      after: (Signal => Task[Unit]) => Resource[Task, Store[Task, conferenceModel.type]]
  ): Task[TestResult] =
    for
      registered <- before.use: store =>
        for
          _ <- store.seed(byAda)(
            conferencePublished(ConferencePublished(devconf)),
            sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10)),
            sessionScheduled(SessionScheduled(workshop, devconf, afternoon, capacity = 10))
          )
          first <- store.execute(registerForSession)(RegisterForSession(ada, keynote, devconf), byAda)
          second <- store.execute(registerForSession)(RegisterForSession(ada, workshop, devconf), byAda)
        yield first.isRight && second.isRight
      signals <- Ref.make(List.empty[Signal])
      agenda <- after(signal => signals.update(_ :+ signal)).use(_.get(MyAgenda, ada))
      reported <- signals.get
    yield assertTrue(
      registered,
      agenda.sessions == SortedMap(keynote -> morning, workshop -> afternoon),
      reported.contains(Signal.Startup.Built(MyAgenda.id))
    )

  override val spec: Spec[TestEnvironment, Any] = suite("DeployTest")(
    test("a read model added over existing events is built when the store is acquired, on the memory store"):
      MemoryDatabase
        .empty[Task]
        .flatMap(database =>
          deploy(database.store(yesterday), signals => database.store(conferenceModel, signals = signals))
        )
    ,
    test("a read model added over existing events is built when the store is acquired, on the Postgres store"):
      TestPostgres.fresh.flatMap: config =>
        deploy(
          Store.postgres[Task](yesterday, config),
          signals => Store.postgres[Task](conferenceModel, config, signals = signals)
        )
    @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
  )
