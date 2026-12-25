package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

/** Examples of publishing a conference, which its program has to be ready for. */
object PublishingScenarios:
  import CancellationScenarios.cancelled
  import RegistrationScenarios.{byAda, devconf, keynote, lateMorning, workshop}
  import ScheduleScenarios.{byGrace, organizing, withLinus}
  import SessionScenarios.linus

  /** DevConf, chaired by ada, with the keynote that Linus gives and a workshop without a speaker. */
  val planned: List[io.taig.grimm.Emitted[String]] = organizing ++ List(
    sessionScheduled(withLinus),
    sessionScheduled(SessionScheduled(workshop, devconf, lateMorning, capacity = 20))
  )

  val publish: ConferencePublished = ConferencePublished(devconf)

  val commands: List[Scenario.Command] = List(
    scenario(publishConference, "The chair publishes a conference, whose sessions have a speaker or need none")
      .givenEvents(planned*)
      .when(publish, byAda)
      .thenAccepted(List(conferencePublished(publish))),
    scenario(publishConference, "A session whose speaker was erased has nobody to announce, so its conference waits")
      .givenEvents(planned*)
      .givenEvents(speakerErased(SpeakerErased(linus)))
      .when(publish, byAda)
      .thenRejected(SpeakerMissing(keynote)),
    scenario(publishConference, "Once the session without its speaker is cancelled, the conference is published")
      .givenEvents(planned*)
      .givenEvents(speakerErased(SpeakerErased(linus)), sessionCancelled(cancelled))
      .when(publish, byAda)
      .thenAccepted(List(conferencePublished(publish))),
    scenario(publishConference, "A conference published already isn't published again")
      .givenEvents(planned*)
      .givenEvents(conferencePublished(publish))
      .when(publish, byAda)
      .thenAccepted(Nil),
    scenario(publishConference, "Only the chair publishes a conference")
      .givenEvents(planned*)
      .when(publish, byGrace)
      .thenRejected(Chairing.NotChair)
  )
