package io.taig.grimm.sample

import io.circe.Json
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.util.UUID

/** Examples of scheduling sessions, whose speakers' details are personal, nested inside the session. */
object SessionScenarios:
  import ConferenceScenarios.{byGrace, created}
  import RegistrationScenarios.{ada, byAda, devconf, keynote, morning}

  val linus: SpeakerId = SpeakerId(UUID.fromString("00000000-0000-0000-0000-0000000005e1"))

  val details: SpeakerDetails = SpeakerDetails("Linus", "Writes kernels and version control systems.")

  /** DevConf, chaired by ada. */
  val organized: List[io.taig.grimm.Emitted[String]] =
    List(conferenceCreated(created), chairAppointed(ChairAppointed(devconf, ada)))

  val withLinus: ScheduleSession =
    ScheduleSession(devconf, morning, capacity = 100, Some(InvitedSpeaker(linus, details.name, details.bio)))

  /** The keynote as version 2 stored it, its speaker's details in their plaintext form. */
  val storedV2: Json = Json.obj(
    "session" -> Json.fromString(keynote.toString),
    "conference" -> Json.fromString(devconf.toString),
    "slot" -> Json.obj(
      "start" -> Json.fromString("2026-05-04T09:00:00Z"),
      "end" -> Json.fromString("2026-05-04T10:00:00Z")
    ),
    "capacity" -> Json.fromInt(100),
    "speaker" -> Json.obj(
      "speaker" -> Json.fromString(linus.toString),
      "details" -> Json.obj("$personal" -> Json.obj("subject" -> Json.fromString(s"Speaker:$linus")))
    )
  )

  val commands: List[Scenario.Command] = List(
    scenario(scheduleSession, "The chair schedules a session with its speaker, whose details are personal")
      .givenEvents(organized*)
      .when(withLinus, byAda, (session = keynote))
      .thenAccepted(
        List(
          sessionScheduled(
            SessionScheduled(keynote, devconf, morning, 100, Some(SessionSpeaker(linus, Revealed(linus, details))))
          )
        ),
        keynote
      ),
    scenario(scheduleSession, "A session without a speaker holds no personal value")
      .givenEvents(organized*)
      .when(withLinus.copy(speaker = None), byAda, (session = keynote))
      .thenAccepted(List(sessionScheduled(SessionScheduled(keynote, devconf, morning, 100))), keynote),
    scenario(scheduleSession, "Only the chair schedules a session")
      .givenEvents(organized*)
      .when(withLinus, byGrace, (session = keynote))
      .thenRejected(NotChair)
  )

  val decodes: List[Scenario.Decode] = List(
    scenario(sessionScheduled, "A session whose speaker is erased decodes with the speaker's details shredded")
      .givenStored(version = 2, storedV2, byAda)
      .thenDecodes(SessionScheduled(keynote, devconf, morning, 100, Some(SessionSpeaker(linus, Shredded(linus)))))
  )
