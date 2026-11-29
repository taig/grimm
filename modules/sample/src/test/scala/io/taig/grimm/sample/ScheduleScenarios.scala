package io.taig.grimm.sample

import io.taig.grimm.Bounds
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.time.Instant
import java.util.UUID

/** Examples of finding what is happening at a conference, at an instant or during a span of time. */
object ScheduleScenarios:
  import RegistrationScenarios.{byAda, devconf, keynote, lateMorning, morning, otherconf, workshop}

  val panel: SessionId = SessionId(UUID.fromString("00000000-0000-0000-0000-00000000005c"))

  /** The keynote and the workshop at DevConf, and a panel at the same time at another conference. */
  val scheduled: List[io.taig.grimm.Emitted[String]] = List(
    sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 100)),
    sessionScheduled(SessionScheduled(workshop, devconf, lateMorning, capacity = 20)),
    sessionScheduled(SessionScheduled(panel, otherconf, morning, capacity = 50))
  )

  val reads: List[Scenario.Read] = List(
    scenario(PublicSchedule, "What is happening at an instant are the sessions of the conference whose slot holds it")
      .givenEvents(byAda)(scheduled*)
      .thenFound(PublicSchedule.happeningAt)(
        (devconf, Bounds.at(Instant.parse("2026-05-04T09:45:00Z"))),
        List(ScheduleEntry(Some(devconf), Some(morning)), ScheduleEntry(Some(devconf), Some(lateMorning)))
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
