package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.grimm.sample.json.*

// Publishing: the chair opens a conference for registrations, once its program can be announced. In a file of its own,
// because it reads both the conferences and the sessions, which each declare what the other needs.

/** The sessions of a conference that take place: the ones scheduled and not cancelled. */
final case class ProgramState(sessions: Set[SessionId])

val Program = projection("Program", by = Conference)(ProgramState(Set.empty))
  .on(sessionScheduled)((program, event) => ProgramState(program.sessions + event.data.session))
  .on(sessionCancelled)((program, event) => ProgramState(program.sessions - event.data.session))

/** Whether a speaker asked to be erased. */
val SpeakerGone = projection("SpeakerGone", by = Speaker)(false).on(speakerErased)((_, _) => true)

/** The speaker of `session` was erased, so there is nobody to announce: the chair cancels the session first. */
val SpeakerMissing = rejection("SpeakerMissing", SessionId.schema)

/** The chair publishes their conference, unless a session of its program lost its speaker. Publishing one that is
  * published already records nothing.
  *
  * The conference names its sessions, each session its speaker, if it has one, and only the speaker says whether they
  * were erased: three steps, each reading by what the one before it found. A speaker who is erased in the meantime
  * makes the chair's command decide again.
  */
val publishConference =
  command("PublishConference", input = field("conference", ConferenceId.schema).toRecord.to[ConferencePublished])
    .reads(input =>
      (
        status = ConferenceStatus.of(input.conference),
        chair = Chair.holder.of(input.conference),
        program = Program.of(input.conference)
      )
    )
    .thenReads(state => (sessions = Schedule.of(state.program.sessions)))
    .thenReads(state => (gone = SpeakerGone.of(state.sessions.each.speaker.each.speaker)))
    .emits(conferencePublished)
    .rejects(ConferenceNotFound, NotChair, SpeakerMissing)
    .decide: (input, state, _, author) =>
      for
        _ <- chairing((status = state.status, chair = state.chair), author)
        _ <- state.sessions
          .collectFirst {
            case (session, entry) if entry.speaker.exists(speaker => state.gone(speaker.speaker)) => session
          }
          .map(SpeakerMissing(_))
          .toLeft(())
      yield Accept(if state.status.published then Nil else List(conferencePublished(input)), ())
