package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent

import java.time.Instant
import java.util.UUID

// A conference: organizers schedule sessions with a limited number of seats, and users register for them.
//
// The sample's own terms:
//   - Conference: the event everything else belongs to. Nobody can register before it is published.
//   - Session: a talk at a conference, in a time slot, with a capacity of seats.
//   - Registration: a user's seat in a session. A user can't hold two registrations whose slots overlap.

object json extends JsonComponent, JavaTimeComponent[Json.Primitive.Text.Schema]

import json.*

final case class ConferenceId(value: UUID)
final case class SessionId(value: UUID)
final case class UserId(value: UUID)
final case class RegistrationId(value: UUID)

val conferenceId: Json.Primitive.Text[ConferenceId] = uuid.to[ConferenceId]
val sessionId: Json.Primitive.Text[SessionId] = uuid.to[SessionId]
val userId: Json.Primitive.Text[UserId] = uuid.to[UserId]
val registrationId: Json.Primitive.Text[RegistrationId] = uuid.to[RegistrationId]

/** A span of time, from its start up to but excluding its end. */
final case class TimeSlot(start: Instant, end: Instant):
  def overlaps(other: TimeSlot): Boolean = start.isBefore(other.end) && other.start.isBefore(end)

val timeSlot: Json.Record[TimeSlot] = (field("start", instant) :* field("end", instant)).to[TimeSlot]

/** Who caused an event: a user, or nobody when the system acted on its own. */
final case class Author(user: Option[UserId])

given Metadata[Author] = metadata(field("user", userId).nullable.toRecord.to[Author])

val Conference = tagType("Conference", conferenceId)
val Session = tagType("Session", sessionId)
val User = tagType("User", userId)

final case class ConferencePublished(conference: ConferenceId)

final case class SessionScheduled(session: SessionId, conference: ConferenceId, slot: TimeSlot, capacity: Int)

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

val conferencePublished = event("ConferencePublished")(
  field("conference", conferenceId).toRecord.to[ConferencePublished]
).tags(e => Conference.of(e.conference))

val sessionScheduled = event("SessionScheduled")(
  (field("session", sessionId) :*
    field("conference", conferenceId) :*
    field("slot", timeSlot) :*
    field("capacity", int)).to[SessionScheduled]
).tags(e => (Session.of(e.session), Conference.of(e.conference)))

val registered = event("Registered")(
  (field("registration", registrationId) :*
    field("user", userId) :*
    field("session", sessionId) :*
    field("conference", conferenceId) :*
    field("slot", timeSlot)).to[Registered]
).tags(e => (User.of(e.user), Session.of(e.session), Conference.of(e.conference)))

val events = Events(conferencePublished, sessionScheduled, registered)

/** A session's seats: where and when it takes place, how many seats it has and how many are taken. */
final case class SeatsState(conference: Option[ConferenceId], slot: Option[TimeSlot], capacity: Int, taken: Int)

val Seats = projection("Seats", by = Session)(SeatsState(conference = None, slot = None, capacity = 0, taken = 0))
  .on(sessionScheduled): (state, event) =>
    state.copy(conference = Some(event.data.conference), slot = Some(event.data.slot), capacity = event.data.capacity)
  .on(registered)((state, _) => state.copy(taken = state.taken + 1))

/** The slots of the sessions a user registered for. */
val Agenda = projection("Agenda", by = User)(Map.empty[SessionId, TimeSlot])
  .on(registered)((agenda, event) => agenda.updated(event.data.session, event.data.slot))

final case class ConferenceStatusState(published: Boolean)

val ConferenceStatus = projection("ConferenceStatus", by = Conference)(ConferenceStatusState(published = false))
  .on(conferencePublished)((_, _) => ConferenceStatusState(published = true))

/** What deciding a registration needs: the session's seats, the user's agenda and whether the conference is open. */
val Registration = decisionModel("Registration", (session = Session, user = User, conference = Conference))
  .reads(p => (seats = Seats.of(p.session), agenda = Agenda.of(p.user), conference = ConferenceStatus.of(p.conference)))

val SessionNotFound = rejection("SessionNotFound")
val ConferenceNotPublished = rejection("ConferenceNotPublished")
val SessionFull = rejection("SessionFull")

/** The user already holds a seat in `session`, whose slot overlaps. */
val ScheduleOverlap = rejection("ScheduleOverlap", sessionId)

final case class RegisterForSession(user: UserId, session: SessionId, conference: ConferenceId)

/** Takes a seat in a session of a published conference, if one is free and the user is free at that time. Replies with
  * the new registration's id.
  */
val registerForSession = command(
  "RegisterForSession",
  input = (field("user", userId) :* field("session", sessionId) :* field("conference", conferenceId))
    .to[RegisterForSession],
  reply = registrationId
)
  .reads(Registration(i => (session = i.session, user = i.user, conference = i.conference)))
  .emits(registered)
  .rejects(SessionNotFound, ConferenceNotPublished, SessionFull, ScheduleOverlap)
  .supplies((registration = fresh(registrationId)))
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
