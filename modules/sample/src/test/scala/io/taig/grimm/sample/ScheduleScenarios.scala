package io.taig.grimm.sample

import io.taig.grimm.Bounds
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.time.Instant
import java.util.UUID

/** Examples of finding what is happening at a conference, at an instant or during a span of time. */
object ScheduleScenarios:
  import RegistrationScenarios.{ada, byAda, devconf, keynote, lateMorning, morning, otherconf, workshop}

  val byGrace: Author = Author(user = Some(RegistrationScenarios.grace))

  val panel: SessionId = SessionId(UUID.fromString("00000000-0000-0000-0000-00000000005c"))

  /** Opens DevConf, before every other session, though its id sorts after theirs. */
  val opening: SessionId = SessionId(UUID.fromString("00000000-0000-0000-0000-00000000005d"))

  val early: TimeSlot = TimeSlot(Instant.parse("2026-05-04T08:00:00Z"), Instant.parse("2026-05-04T08:30:00Z"))

  val organizing: List[io.taig.grimm.Emitted[String]] = List(
    conferenceCreated(ConferenceScenarios.created),
    chairAppointed(ChairAppointed(devconf, ada))
  )

  /** The keynote at DevConf, with Linus speaking. */
  val withLinus: SessionScheduled = SessionScheduled(
    keynote,
    devconf,
    morning,
    capacity = 100,
    Some(SessionSpeaker(SessionScenarios.linus, Revealed(SessionScenarios.linus, SessionScenarios.details)))
  )

  /** Linus as the schedule shows him, with his name as `name`. */
  def speaking(name: io.taig.grimm.Personal[SpeakerId, String]): ScheduledSpeaker =
    ScheduledSpeaker(SessionScenarios.linus, name)

  val commands: List[Scenario.Command] = List(
    scenario(scheduleSession, "The chair schedules a session of their conference")
      .givenEvents(organizing*)
      .when(ScheduleSession(devconf, early, capacity = 100), byAda, (session = opening))
      .thenAccepted(List(sessionScheduled(SessionScheduled(opening, devconf, early, capacity = 100))), opening),
    scenario(scheduleSession, "Only the chair schedules a session")
      .givenEvents(organizing*)
      .when(ScheduleSession(devconf, early, capacity = 100), byGrace, (session = opening))
      .thenRejected(Chairing.NotChair),
    scenario(eraseSpeaker, "A speaker is erased at their request")
      .givenEvents(sessionScheduled(withLinus))
      .when(SpeakerErased(SessionScenarios.linus), byAda)
      .thenAccepted(List(speakerErased(SpeakerErased(SessionScenarios.linus))))
  )

  /** The keynote and the workshop at DevConf, and a panel at the same time at another conference. */
  val scheduled: List[io.taig.grimm.Emitted[String]] = List(
    sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 100)),
    sessionScheduled(SessionScheduled(workshop, devconf, lateMorning, capacity = 20)),
    sessionScheduled(SessionScheduled(panel, otherconf, morning, capacity = 50))
  )

  val reads: List[Scenario.Read] = List(
    scenario(PublicSchedule, "A conference's schedule lists its sessions by the start of their slots")
      .givenEvents(byAda)((scheduled :+ sessionScheduled(SessionScheduled(opening, devconf, early, capacity = 100)))*)
      .thenFound(PublicSchedule.byConference)(
        devconf,
        List(
          ScheduleEntry(Some(devconf), Some(early)),
          ScheduleEntry(Some(devconf), Some(morning)),
          ScheduleEntry(Some(devconf), Some(lateMorning))
        )
      ),
    scenario(PublicSchedule, "A conference's sessions are counted, and those of another one aren't among them")
      .givenEvents(byAda)(scheduled*)
      .thenCounted(PublicSchedule.byConference)(devconf, 2),
    scenario(PublicSchedule, "What is happening at an instant are the sessions of the conference whose slot holds it")
      .givenEvents(byAda)(scheduled*)
      .thenFound(PublicSchedule.happeningAt)(
        (devconf, Bounds.at(Instant.parse("2026-05-04T09:45:00Z"))),
        List(ScheduleEntry(Some(devconf), Some(morning)), ScheduleEntry(Some(devconf), Some(lateMorning)))
      ),
    scenario(PublicSchedule, "The schedule names the speaker of each session that has one")
      .givenEvents(byAda)(sessionScheduled(withLinus))
      .thenFound(PublicSchedule.byConference)(
        devconf,
        List(ScheduleEntry(Some(devconf), Some(morning), Some(speaking(Revealed(SessionScenarios.linus, "Linus")))))
      ),
    scenario(PublicSchedule, "Erasing a speaker shreds their name on the schedule, and their session stays")
      .givenEvents(byAda)(sessionScheduled(withLinus), speakerErased(SpeakerErased(SessionScenarios.linus)))
      .thenFound(PublicSchedule.byConference)(
        devconf,
        List(ScheduleEntry(Some(devconf), Some(morning), Some(speaking(Shredded(SessionScenarios.linus)))))
      ),
    scenario(PublicSchedule, "A speaker's sessions are found by the speaker, at any conference")
      .givenEvents(byAda)((sessionScheduled(withLinus) :: scheduled.tail)*)
      .thenFound(PublicSchedule.bySpeaker)(
        SessionScenarios.linus,
        List(ScheduleEntry(Some(devconf), Some(morning), Some(speaking(Revealed(SessionScenarios.linus, "Linus")))))
      ),
    scenario(PublicSchedule, "A cancelled session stays on the schedule, marked cancelled")
      .givenEvents(byAda)(
        sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 100)),
        sessionCancelled(CancellationScenarios.cancelled)
      )
      .thenFound(PublicSchedule.byConference)(
        devconf,
        List(ScheduleEntry(Some(devconf), Some(morning), cancelled = true))
      ),
    scenario(PublicSchedule, "A session is no longer happening at the instant its slot ends")
      .givenEvents(byAda)(scheduled*)
      .thenFound(PublicSchedule.happeningAt)(
        (devconf, Bounds.at(Instant.parse("2026-05-04T10:00:00Z"))),
        List(ScheduleEntry(Some(devconf), Some(lateMorning)))
      ),
    scenario(PublicSchedule, "What is happening during a span of time are the sessions whose slot overlaps it")
      .givenEvents(byAda)(scheduled*)
      .thenFound(PublicSchedule.happeningAt)(
        (devconf, Bounds.between(Instant.parse("2026-05-04T08:00:00Z"), Instant.parse("2026-05-04T09:00:00Z"))),
        Nil
      )
  )
