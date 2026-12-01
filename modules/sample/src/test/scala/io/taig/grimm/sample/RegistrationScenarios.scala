package io.taig.grimm.sample

import io.circe.Json
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.time.Instant
import java.util.UUID

/** Examples of registering for a session. */
object RegistrationScenarios:
  val devconf: ConferenceId = ConferenceId(UUID.fromString("00000000-0000-0000-0000-00000000c0f1"))
  val otherconf: ConferenceId = ConferenceId(UUID.fromString("00000000-0000-0000-0000-00000000c0f2"))
  val keynote: SessionId = SessionId(UUID.fromString("00000000-0000-0000-0000-00000000005a"))
  val workshop: SessionId = SessionId(UUID.fromString("00000000-0000-0000-0000-00000000005b"))
  val ada: UserId = UserId(UUID.fromString("00000000-0000-0000-0000-0000000000a1"))
  val grace: UserId = UserId(UUID.fromString("00000000-0000-0000-0000-0000000000a2"))
  val registration: RegistrationId = RegistrationId(UUID.fromString("00000000-0000-0000-0000-0000000000e1"))
  val earlier: RegistrationId = RegistrationId(UUID.fromString("00000000-0000-0000-0000-0000000000e0"))

  val morning: TimeSlot = TimeSlot(Instant.parse("2026-05-04T09:00:00Z"), Instant.parse("2026-05-04T10:00:00Z"))
  val lateMorning: TimeSlot = TimeSlot(Instant.parse("2026-05-04T09:30:00Z"), Instant.parse("2026-05-04T11:00:00Z"))

  val byAda: Author = Author(user = Some(ada))

  val register: RegisterForSession = RegisterForSession(ada, keynote, devconf)

  /** `session` of `conference` as version 1 stored it: a slot of a start and its length in minutes. */
  def scheduledV1(session: SessionId, conference: ConferenceId, start: String, minutes: Int, capacity: Int): Json =
    Json.obj(
      "session" -> Json.fromString(session.toString),
      "conference" -> Json.fromString(conference.toString),
      "start" -> Json.fromString(start),
      "minutes" -> Json.fromInt(minutes),
      "capacity" -> Json.fromInt(capacity)
    )

  val commands: List[Scenario.Command] = List(
    scenario(registerForSession, "A user takes a free seat in a session of a published conference")
      .givenEvents(
        conferencePublished(ConferencePublished(devconf)),
        sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 1))
      )
      .when(register, byAda, (registration = registration))
      .thenAccepted(List(registered(Registered(registration, ada, keynote, devconf, morning))), registration),
    scenario(registerForSession, "A full session rejects the registration")
      .givenEvents(
        conferencePublished(ConferencePublished(devconf)),
        sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 1)),
        registered(Registered(earlier, grace, keynote, devconf, morning))
      )
      .when(register, byAda, (registration = registration))
      .thenRejected(SessionFull),
    scenario(registerForSession, "A user can't hold seats in two sessions whose slots overlap")
      .givenEvents(
        conferencePublished(ConferencePublished(devconf)),
        sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10)),
        sessionScheduled(SessionScheduled(workshop, devconf, lateMorning, capacity = 10)),
        registered(Registered(earlier, ada, workshop, devconf, lateMorning))
      )
      .when(register, byAda, (registration = registration))
      .thenRejected(ScheduleOverlap(workshop)),
    scenario(registerForSession, "Nobody registers before the conference is published")
      .givenEvents(sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10)))
      .when(register, byAda, (registration = registration))
      .thenRejected(ConferenceNotPublished),
    scenario(registerForSession, "A session of another conference isn't found")
      .givenEvents(
        conferencePublished(ConferencePublished(devconf)),
        sessionScheduled(SessionScheduled(keynote, otherconf, morning, capacity = 10))
      )
      .when(register, byAda, (registration = registration))
      .thenRejected(SessionNotFound),
    scenario(registerForSession, "A session scheduled before slots had an end registers with the slot it upcasts to")
      .givenEvents(conferencePublished(ConferencePublished(devconf)))
      .givenStored(
        sessionScheduled,
        version = 1,
        scheduledV1(keynote, devconf, "2026-05-04T09:00:00Z", 60, capacity = 1)
      )
      .when(register, byAda, (registration = registration))
      .thenAccepted(List(registered(Registered(registration, ada, keynote, devconf, morning))), registration),
    scenario(registerForSession, "A slot upcast from version 1 overlaps like any other")
      .givenEvents(conferencePublished(ConferencePublished(devconf)))
      .givenStored(
        sessionScheduled,
        version = 1,
        scheduledV1(keynote, devconf, "2026-05-04T09:00:00Z", 60, capacity = 10)
      )
      .givenEvents(
        sessionScheduled(SessionScheduled(workshop, devconf, lateMorning, capacity = 10)),
        registered(Registered(earlier, ada, workshop, devconf, lateMorning))
      )
      .when(register, byAda, (registration = registration))
      .thenRejected(ScheduleOverlap(workshop))
  )

  /** Ada's registration as version 1 stored it, before vouchers. */
  val registeredV1: Json = Json.obj(
    "registration" -> Json.fromString(registration.toString),
    "user" -> Json.fromString(ada.toString),
    "session" -> Json.fromString(keynote.toString),
    "conference" -> Json.fromString(devconf.toString),
    "slot" -> Json.obj(
      "start" -> Json.fromString("2026-05-04T09:00:00Z"),
      "end" -> Json.fromString("2026-05-04T10:00:00Z")
    )
  )

  val decodes: List[Scenario.Decode] = List(
    scenario(registered, "A version 1 registration, from before vouchers, decodes as one that redeemed none")
      .givenStored(version = 1, registeredV1, byAda)
      .thenDecodes(Registered(registration, ada, keynote, devconf, morning, voucher = None)),
    scenario(sessionScheduled, "A version 1 slot of a start and minutes upcasts to a time slot")
      .givenStored(version = 1, scheduledV1(keynote, devconf, "2026-05-04T09:00:00Z", 60, capacity = 1), byAda)
      .thenDecodes(SessionScheduled(keynote, devconf, morning, capacity = 1)),
    scenario(sessionScheduled, "A version 1 slot of no minutes is empty, starting and ending at once")
      .givenStored(version = 1, scheduledV1(keynote, devconf, "2026-05-04T09:00:00Z", 0, capacity = 1), byAda)
      .thenDecodes(SessionScheduled(keynote, devconf, TimeSlot(morning.start, morning.start), capacity = 1))
  )

  val all: List[Scenario.Command | Scenario.Decode] = commands ++ decodes

  /** The registration of Ada's seat in the keynote. */
  val adaRegistered: Registered = Registered(registration, ada, keynote, devconf, morning)

  val reactions: List[Scenario.Reaction] = List(
    scenario(confirmRegistration, "A registration is confirmed by mail, to the address the user signed up with")
      .givenEvents(userSignedUp(AgendaScenarios.adaSignedUp))
      .when(registered(adaRegistered), byAda)
      .answering(Mail("ada@example.com", "You're registered", s"Your seat: $registration"), ())
      .thenCalled(Mail("ada@example.com", "You're registered", s"Your seat: $registration")),
    scenario(
      confirmRegistration,
      "A user erased before the mail goes out is sent nothing, as their address is shredded"
    )
      .givenEvents(userSignedUp(AgendaScenarios.adaSignedUp), userErased(UserErased(ada)))
      .when(registered(adaRegistered), byAda)
      .thenSkipped
  )
