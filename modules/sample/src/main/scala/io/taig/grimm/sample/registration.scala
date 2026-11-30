package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent

import java.time.Instant
import scala.collection.immutable.SortedMap

// A conference: organizers schedule sessions with a limited number of seats, and users register for them.
//
// The sample's own terms:
//   - Conference: the event everything else belongs to, named by a unique slug and organized by one chair. Nobody can
//     register before it is published.
//   - Session: a talk at a conference, in a time slot, with a capacity of seats.
//   - Registration: a user's seat in a session. A user can't hold two registrations whose slots overlap.

object json extends JsonComponent, JavaTimeComponent[Json.Primitive.Text.Schema]

import json.*

/** A span of time, from its start up to but excluding its end. */
final case class TimeSlot(start: Instant, end: Instant):
  def overlaps(other: TimeSlot): Boolean = start.isBefore(other.end) && other.start.isBefore(end)

val timeSlot: Json.Record[TimeSlot] = (field("start", instant) :* field("end", instant)).to[TimeSlot]

/** Who caused an event: a user, or nobody when the system acted on its own. */
final case class Author(user: Option[UserId])

given Metadata[Author] = metadata(field("user", UserId.schema).nullable.toRecord.to[Author])

val Conference = tagType("Conference", ConferenceId.schema)
val Session = tagType("Session", SessionId.schema)

/** A user, who signs in: a data subject. */
val User = subject("User", UserId.schema)

/** A speaker, who has no account: a data subject too. */
val Speaker = subject("Speaker", SpeakerId.schema)

/** What a speaker tells the conference about themself, all of it personal. */
final case class SpeakerDetails(name: String, bio: String)

/** Who speaks at a session: the speaker, and their details, nested in the session. */
final case class SessionSpeaker(speaker: SpeakerId, details: Personal[SpeakerId, SpeakerDetails])

final case class SessionScheduled(
    session: SessionId,
    conference: ConferenceId,
    slot: TimeSlot,
    capacity: Int,
    speaker: Option[SessionSpeaker] = None
)

/** A session as version 1 scheduled it: a slot of a start and its length in minutes. */
final case class SessionScheduledV1(
    session: SessionId,
    conference: ConferenceId,
    start: Instant,
    minutes: Int,
    capacity: Int
)

/** A registration copies the session's slot, which never changes once scheduled, so a user's agenda can be checked for
  * overlaps without reading every session they registered for.
  */
final case class Registered(
    registration: RegistrationId,
    user: UserId,
    session: SessionId,
    conference: ConferenceId,
    slot: TimeSlot
)

val sessionScheduledV1: Json.Reader[SessionScheduledV1] =
  (field("session", SessionId.schema) :*
    field("conference", ConferenceId.schema) :*
    field("start", instant) :*
    field("minutes", int) :*
    field("capacity", int)).to[SessionScheduledV1]

val speakerDetails: Json.Record[SpeakerDetails] = (field("name", string) :* field("bio", string)).to[SpeakerDetails]

val sessionSpeaker: Json.Record[SessionSpeaker] =
  (field("speaker", SpeakerId.schema) :* field("details", personal(Speaker, speakerDetails))).to[SessionSpeaker]

val sessionScheduled = event("SessionScheduled", version = 2)(
  (field("session", SessionId.schema) :*
    field("conference", ConferenceId.schema) :*
    field("slot", timeSlot) :*
    field("capacity", int) :*
    field("speaker", sessionSpeaker).nullable).to[SessionScheduled]
).tags(e => (Session.of(e.session), Conference.of(e.conference), Speaker.optional(e.speaker.present.speaker)))
  // Old events stay as they were written; they are only read differently. Version 1 knew no speakers
  .upcastFrom(1, sessionScheduledV1): v1 =>
    SessionScheduled(v1.session, v1.conference, TimeSlot(v1.start, v1.start.plusSeconds(v1.minutes * 60L)), v1.capacity)

val registered = event("Registered")(
  (field("registration", RegistrationId.schema) :*
    field("user", UserId.schema) :*
    field("session", SessionId.schema) :*
    field("conference", ConferenceId.schema) :*
    field("slot", timeSlot)).to[Registered]
).tags(e => (User.of(e.user), Session.of(e.session), Conference.of(e.conference)))

final case class SpeakerErased(speaker: SpeakerId)

/** Erases the speaker: their details read shredded from then on, while the sessions they spoke at stay. */
val speakerErased = event("SpeakerErased")(field("speaker", SpeakerId.schema).toRecord.to[SpeakerErased])
  .tags(e => Speaker.of(e.speaker))
  .erases(Speaker)

/** Erases the speaker, at their request. */
val eraseSpeaker = command("EraseSpeaker", input = field("speaker", SpeakerId.schema).toRecord.to[SpeakerErased])
  .emits(speakerErased)
  .decide((input, _, _, _) => Right(Accept(List(speakerErased(input)), ())))

/** A speaker as the chair invites them to a session: who, and the details they gave. */
final case class InvitedSpeaker(speaker: SpeakerId, name: String, bio: String)

/** A session of `conference` to schedule, in `slot`, with `capacity` seats, and its speaker, if it has one. */
final case class ScheduleSession(
    conference: ConferenceId,
    slot: TimeSlot,
    capacity: Int,
    speaker: Option[InvitedSpeaker] = None
)

val invitedSpeaker: Json.Record[InvitedSpeaker] =
  (field("speaker", SpeakerId.schema) :* field("name", string) :* field("bio", string)).to[InvitedSpeaker]

/** The chair schedules a session of their conference, with its speaker, if it has one, whose details are personal.
  * Replies with the new session's id.
  */
val scheduleSession = command(
  "ScheduleSession",
  input = (field("conference", ConferenceId.schema) :*
    field("slot", timeSlot) :*
    field("capacity", int) :*
    field("speaker", invitedSpeaker).nullable).to[ScheduleSession],
  reply = SessionId.schema
)
  .reads(Organizing)(i => (conference = i.conference))
  .emits(sessionScheduled)
  .rejects(ConferenceNotFound, NotChair)
  .supplies((session = fresh(SessionId.schema)))
  .decide: (input, state, supplied, author) =>
    chairing(state, author).map: _ =>
      val speaker = input.speaker.map: invited =>
        SessionSpeaker(invited.speaker, Personal.Revealed(invited.speaker, SpeakerDetails(invited.name, invited.bio)))
      val scheduled = SessionScheduled(supplied.session, input.conference, input.slot, input.capacity, speaker)
      Accept(List(sessionScheduled(scheduled)), supplied.session)

/** A session's seats: where and when it takes place, how many seats it has and how many are taken. */
final case class SeatsState(conference: Option[ConferenceId], slot: Option[TimeSlot], capacity: Int, taken: Int)

val Seats = projection("Seats", by = Session)(SeatsState(conference = None, slot = None, capacity = 0, taken = 0))
  .on(sessionScheduled): (state, event) =>
    state.copy(conference = Some(event.data.conference), slot = Some(event.data.slot), capacity = event.data.capacity)
  .on(registered)((state, _) => state.copy(taken = state.taken + 1))

/** The slots of the sessions a user registered for. */
val Agenda = projection("Agenda", by = User)(SortedMap.empty[SessionId, TimeSlot])
  .on(registered)((agenda, event) => agenda.updated(event.data.session, event.data.slot))

/** A session as the public schedule shows it: the conference it belongs to, its slot and its speaker's name, if it has
  * a speaker. Erasing the speaker shreds the name, and the session stays.
  */
final case class ScheduleEntry(
    conference: Option[ConferenceId],
    slot: Option[TimeSlot],
    speaker: Option[Personal[SpeakerId, String]] = None
)

val Schedule = projection("Schedule", by = Session)(ScheduleEntry(conference = None, slot = None))
  .on(sessionScheduled): (_, event) =>
    val speaker = event.data.speaker.map(_.details.map(_.name))
    ScheduleEntry(Some(event.data.conference), Some(event.data.slot), speaker)

val scheduleEntry: Json.Record[ScheduleEntry] =
  (field("conference", ConferenceId.schema).nullable :*
    field("slot", timeSlot).nullable :*
    field("speaker", personal(Speaker, string)).nullable).to[ScheduleEntry]

/** Every session, found by its conference, in the order of their slots, or by what is happening at a conference at an
  * instant or during a span of time: the sessions whose slot overlaps it. Async: scheduling a session doesn't wait for
  * the schedule, and a caller that wants to read the session it scheduled awaits it.
  */
val PublicSchedule = readModel(Schedule, scheduleEntry, version = 1, Async)
  .lookup("byConference")(entry =>
    (Equal(entry.conference, ConferenceId.schema), Ascending(entry.slot.present.start, instant))
  )
  .list
  .lookup("happeningAt")(entry => (Equal(entry.conference, ConferenceId.schema), Overlaps(entry.slot)(_.start, _.end)))
  .list

/** What deciding a registration needs: the session's seats, the user's agenda and whether the conference is open. */
val Registration = decisionModel("Registration", (session = Session, user = User, conference = Conference))
  .reads(p => (seats = Seats.of(p.session), agenda = Agenda.of(p.user), conference = ConferenceStatus.of(p.conference)))

val SessionNotFound = rejection("SessionNotFound")
val ConferenceNotPublished = rejection("ConferenceNotPublished")
val SessionFull = rejection("SessionFull")

/** The user already holds a seat in `session`, whose slot overlaps. */
val ScheduleOverlap = rejection("ScheduleOverlap", SessionId.schema)

final case class RegisterForSession(user: UserId, session: SessionId, conference: ConferenceId)

/** Takes a seat in a session of a published conference, if one is free and the user is free at that time. Replies with
  * the new registration's id.
  */
val registerForSession = command(
  "RegisterForSession",
  input =
    (field("user", UserId.schema) :* field("session", SessionId.schema) :* field("conference", ConferenceId.schema))
      .to[RegisterForSession],
  reply = RegistrationId.schema
)
  .reads(Registration)(i => (session = i.session, user = i.user, conference = i.conference))
  .emits(registered)
  .rejects(SessionNotFound, ConferenceNotPublished, SessionFull, ScheduleOverlap)
  .supplies((registration = fresh(RegistrationId.schema)))
  .decide: (input, state, supplied, _) =>
    for
      // The input carries the conference, so the decision checks that the session belongs to it
      slot <- state.seats.slot.filter(_ => state.seats.conference.contains(input.conference)).toRight(SessionNotFound)
      _ <- Either.cond(state.conference.published, (), ConferenceNotPublished)
      _ <- Either.cond(state.seats.taken < state.seats.capacity, (), SessionFull)
      _ <- state.agenda
        .collectFirst { case (other, booked) if booked.overlaps(slot) => ScheduleOverlap(other) }
        .toLeft(())
    yield Accept(
      List(registered(Registered(supplied.registration, input.user, input.session, input.conference, slot))),
      supplied.registration
    )
