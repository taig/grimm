package io.taig.grimm.sample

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

  val all: List[Scenario] = List(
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
      .thenRejected(SessionNotFound)
  )
