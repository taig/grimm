// SKETCH — does not compile. Behaviour as scenarios (data), run on the pure interpreter and on both stores.

package sample

import io.taig.grimm.*
import io.taig.grimm.scenario.*
import io.taig.grimm.scenario.ziotest.Scenarios
import io.taig.grimm.store.*
import zio.*
import zio.test.*

object Fixtures:
  val devconf = ConferenceId(uuid"…c0f1")
  val keynote = SessionId(uuid"…005a")
  val ada = UserId(uuid"…00a1")
  val grace = UserId(uuid"…00a2")
  val linus = SpeakerId(uuid"…0051")
  val r1 = RegistrationId(uuid"…00e1")
  val morning = TimeSlot(instant"2026-05-04T09:00:00Z", instant"2026-05-04T10:00:00Z")
  val byAda = Author(Some(ada))
  val created = conferenceCreated(ConferenceCreated(devconf, Slug(BaseSlug("devconf"), 0), "DevConf", Point(52.52, 13.40)))
  val published = conferencePublished(ConferencePublished(devconf))
  val keynoteScheduled = sessionScheduled(
    SessionScheduled(keynote, devconf, morning, capacity = 1, SpeakerDetails(linus, Revealed(linus, "Linus")))
  )

import Fixtures.*

// ─── Scenarios: given events, when something happens, then an outcome. Plain values, serializable as JSON. ──────────

val scenarios: List[Scenario] = List(
  scenario(registerForSession, "A user takes the last free seat")
    .givenEvents(created, published, keynoteScheduled)
    .when(RegisterForSession(ada, keynote, devconf, voucher = None), byAda, (registration = r1))
    .thenAccepted(List(registered(Registered(r1, ada, keynote, devconf, morning, None))), r1),
  scenario(registerForSession, "A full session rejects the registration")
    .givenEvents(created, published, keynoteScheduled, registered(Registered(r0, grace, keynote, devconf, morning, None)))
    .when(RegisterForSession(ada, keynote, devconf, None), byAda, (registration = r1))
    .thenRejected(SessionFull),
  scenario(signIn, "A known identity finds its user and appends nothing")
    .givenEvents(userSignedUp(UserSignedUp(ada, IdentityId("google|1"), Revealed(ada, "Ada"), Revealed(ada, "ada@example.com"))))
    .when(SignIn(IdentityId("google|1"), "Ada L.", "ada@example.com"), Author(None), (user = grace))
    .thenAccepted(Nil, ada),
  scenario(createConference, "The next free slug is picked")
    .givenEvents(created, conferenceCreated(ConferenceCreated(otherconf, Slug(BaseSlug("devconf"), 1), "DevConf II", berlin)))
    .when(CreateConference("DevConf III", BaseSlug("devconf"), berlin), byAda, (conference = thirdconf))
    .thenAccepted(
      List(
        conferenceCreated(ConferenceCreated(thirdconf, Slug(BaseSlug("devconf"), 2), "DevConf III", berlin)),
        chairAppointed(ChairAppointed(thirdconf, ada))
      ),
      thirdconf
    ),
  scenario(eraseUser, "The last administrator can't be erased")
    .givenEvents(administratorGranted(AdministratorGranted(ada)))
    .when(EraseUser(ada), byAda)
    .thenRejected(LastAdministrator.rejected(value = Administrator, holder = ada)),
  scenario(PublicSchedule.bySpeaker, "An erased speaker's name reads Shredded, the session stays listed")
    .givenEvents(created, published, keynoteScheduled, speakerErased(SpeakerErased(linus)))
    .thenRows(linus)(scheduleEntryFor(keynote).copy(speakerName = Some(Shredded(linus)))),
  scenario(translateAbstract, "An abstract that changed before the paid call is skipped")
    .givenEvents(abstractSubmitted(AbstractSubmitted(keynote, "v1", "h1")), abstractSubmitted(AbstractSubmitted(keynote, "v2", "h2")))
    .whenTriggeredBy(abstractSubmitted(AbstractSubmitted(keynote, "v1", "h1")))
    .thenSkipped,
  scenario(sessionScheduled, "A v1 slot of start and minutes upcasts to a TimeSlot")
    .givenStored(version = 1, json"""{"session": "…", "conference": "…", "start": "2026-05-04T09:00:00Z", "minutes": 60, …}""")
    .thenDecodes(SessionScheduled(keynote, devconf, morning, 1, SpeakerDetails(linus, Revealed(linus, "Linus"))))
)

// ─── One suite, three targets: the pure interpreter, the in-memory store and Postgres ───────────────────────────────
//
// Goal 3: the in-memory store runs every scenario the Postgres store runs, in milliseconds. Postgres runs the same list
// in CI to prove they still agree.

object ConferenceSpec extends ZIOSpecDefault:
  def spec = suite("Conference")(
    Scenarios.pure(conference, scenarios), // decisions only, no effects, also on Scala.js
    Scenarios.store(conference, Store.memory(_), scenarios),
    Scenarios.store(conference, PostgresContainer.store(_), scenarios) @@ TestAspect.tag("postgres"),
    test("A registration mails exactly one confirmation") {
      ZIO.scoped:
        for
          store <- Store.memory(conference)
          mailer <- Recording(Mailer)(respond = _ => ())
          _ <- store.seed(created, published, keynoteScheduled, userSignedUp(…ada…))
          _ <- store.execute(registerForSession)(RegisterForSession(ada, keynote, devconf, None), byAda)
          // ✂️ New, from the spatz review: run every runner and automation until idle, on a controlled clock
          _ <- store.settle(Mailer -> mailer, Translator -> Recording.unused)
          sent <- mailer.requests
        yield assertTrue(sent.map(_.to) == List("ada@example.com"))
    }
  )

// ✂️ Gone: the event model export, its golden file and SPEC_* specifications. `conference` is already data; encoding it
// as JSON later is additive.
