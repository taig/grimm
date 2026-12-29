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
//   - Registration: a user's seat in a session, possibly redeeming a voucher of the conference. A user can't hold two
//     registrations whose slots overlap. Cancelling the session ends every registration in it.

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
val Registration = tagType("Registration", RegistrationId.schema)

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
  * overlaps without reading every session they registered for. It names the voucher it redeemed, if any.
  */
final case class Registered(
    registration: RegistrationId,
    user: UserId,
    session: SessionId,
    conference: ConferenceId,
    slot: TimeSlot,
    voucher: Option[VoucherId] = None
)

/** A registration as version 1 recorded it, before vouchers. */
final case class RegisteredV1(
    registration: RegistrationId,
    user: UserId,
    session: SessionId,
    conference: ConferenceId,
    slot: TimeSlot
)

/** The session is cancelled, at the instant `cancelled`: nobody can register for it any more. */
final case class SessionCancelled(session: SessionId, conference: ConferenceId, cancelled: Instant)

/** The registration ended, and the user's seat in the session is free again. */
final case class RegistrationEnded(registration: RegistrationId, user: UserId, session: SessionId)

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
).tags(event =>
  (Session.of(event.session), Conference.of(event.conference), Speaker.optional(event.speaker.present.speaker))
)
  // Old events stay as they were written; they are only read differently. Version 1 knew no speakers
  .upcastFrom(1, sessionScheduledV1): version1 =>
    SessionScheduled(
      version1.session,
      version1.conference,
      TimeSlot(version1.start, version1.start.plusSeconds(version1.minutes * 60L)),
      version1.capacity
    )

val registeredV1: Json.Reader[RegisteredV1] =
  (field("registration", RegistrationId.schema) :*
    field("user", UserId.schema) :*
    field("session", SessionId.schema) :*
    field("conference", ConferenceId.schema) :*
    field("slot", timeSlot)).to[RegisteredV1]

val registered = event("Registered", version = 2)(
  (field("registration", RegistrationId.schema) :*
    field("user", UserId.schema) :*
    field("session", SessionId.schema) :*
    field("conference", ConferenceId.schema) :*
    field("slot", timeSlot) :*
    field("voucher", VoucherId.schema).nullable).to[Registered]
).tags(event =>
  (
    Registration.of(event.registration),
    User.of(event.user),
    Session.of(event.session),
    Conference.of(event.conference),
    Voucher.optional(event.voucher)
  )
)
  // Version 1 knew no vouchers, and was stored with the tags it had then: no registration and no voucher
  .upcastFrom(1, registeredV1): version1 =>
    Registered(version1.registration, version1.user, version1.session, version1.conference, version1.slot)

val sessionCancelled = event("SessionCancelled")(
  (field("session", SessionId.schema) :* field("conference", ConferenceId.schema) :* field("cancelled", instant))
    .to[SessionCancelled]
).tags(event => (Session.of(event.session), Conference.of(event.conference)))

val registrationEnded = event("RegistrationEnded")(
  (field("registration", RegistrationId.schema) :* field("user", UserId.schema) :* field("session", SessionId.schema))
    .to[RegistrationEnded]
).tags(event => (Registration.of(event.registration), User.of(event.user), Session.of(event.session)))

final case class SpeakerErased(speaker: SpeakerId)

/** Erases the speaker: their details read shredded from then on, while the sessions they spoke at stay. */
val speakerErased = event("SpeakerErased")(field("speaker", SpeakerId.schema).toRecord.to[SpeakerErased])
  .tags(event => Speaker.of(event.speaker))
  .erases(Speaker)

/** Erases the speaker, at their request. */
val eraseSpeaker = command[SpeakerErased]("EraseSpeaker")
  .emits(speakerErased)
  .decide((input, _, _, _) => Right(Accept(List(speakerErased(input)), ())))
  .schemas(input = field("speaker", SpeakerId.schema).toRecord.to[SpeakerErased])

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
val scheduleSession = command[ScheduleSession]("ScheduleSession")
  .reads(Organizing)(input => (conference = input.conference))
  .emits(sessionScheduled)
  .rejects(Chairing.refusals)
  .supplies((session = fresh(SessionId.schema)))
  .decide: (input, state, supplied, author) =>
    Chairing
      .check(state, author)
      .map: _ =>
        val speaker = input.speaker.map: invited =>
          SessionSpeaker(invited.speaker, Personal.Revealed(invited.speaker, SpeakerDetails(invited.name, invited.bio)))
        val scheduled = SessionScheduled(supplied.session, input.conference, input.slot, input.capacity, speaker)
        Accept(List(sessionScheduled(scheduled)), supplied.session)
  .schemas(
    input = (field("conference", ConferenceId.schema) :*
      field("slot", timeSlot) :*
      field("capacity", int) :*
      field("speaker", invitedSpeaker).nullable).to[ScheduleSession],
    reply = SessionId.schema
  )

/** A seat taken in a session: the registration that took it, and the user it is for. */
final case class Seat(registration: RegistrationId, user: UserId)

/** A session's seats: where and when it takes place, how many seats it has, whether it is cancelled, and the seats
  * taken, in the order the registrations were made.
  */
final case class SeatsState(
    conference: Option[ConferenceId],
    slot: Option[TimeSlot],
    capacity: Int,
    cancelled: Boolean,
    taken: List[Seat]
):
  /** Whether the session is one of `conference`'s, and not cancelled. */
  def open(conference: ConferenceId): Boolean = this.conference.contains(conference) && !cancelled

val Seats = projection("Seats", by = Session)(
  SeatsState(conference = None, slot = None, capacity = 0, cancelled = false, taken = Nil)
)
  .on(sessionScheduled): (state, event) =>
    state.copy(conference = Some(event.data.conference), slot = Some(event.data.slot), capacity = event.data.capacity)
  .on(registered)((state, event) => state.copy(taken = state.taken :+ Seat(event.data.registration, event.data.user)))
  .on(sessionCancelled)((state, _) => state.copy(cancelled = true))
  .on(registrationEnded): (state, event) =>
    state.copy(taken = state.taken.filterNot(_.registration == event.data.registration))

/** The slots of the sessions a user registered for. */
val Agenda = projection("Agenda", by = User)(SortedMap.empty[SessionId, TimeSlot])
  .on(registered)((agenda, event) => agenda.updated(event.data.session, event.data.slot))
  .on(registrationEnded)((agenda, event) => agenda - event.data.session)

/** Who speaks at a session as the public schedule shows it: the speaker, and their name. */
final case class ScheduledSpeaker(speaker: SpeakerId, name: Personal[SpeakerId, String])

/** A session as the public schedule shows it: the conference it belongs to, its slot, its speaker, if it has one, and
  * whether it is cancelled. Erasing the speaker shreds the name, and the session stays.
  */
final case class ScheduleEntry(
    conference: Option[ConferenceId],
    slot: Option[TimeSlot],
    speaker: Option[ScheduledSpeaker] = None,
    cancelled: Boolean = false
)

val Schedule = projection("Schedule", by = Session)(ScheduleEntry(conference = None, slot = None))
  .on(sessionScheduled): (_, event) =>
    val speaker = event.data.speaker.map(speaker => ScheduledSpeaker(speaker.speaker, speaker.details.map(_.name)))
    ScheduleEntry(Some(event.data.conference), Some(event.data.slot), speaker)
  .on(sessionCancelled)((entry, _) => entry.copy(cancelled = true))

val scheduledSpeaker: Json.Record[ScheduledSpeaker] =
  (field("speaker", SpeakerId.schema) :* field("name", personal(Speaker, string))).to[ScheduledSpeaker]

val scheduleEntry: Json.Record[ScheduleEntry] =
  (field("conference", ConferenceId.schema).nullable :*
    field("slot", timeSlot).nullable :*
    field("speaker", scheduledSpeaker).nullable :*
    field("cancelled", boolean)).to[ScheduleEntry]

/** Every session, found by its conference, in the order of their slots, by its speaker, or by what is happening at a
  * conference at an instant or during a span of time: the sessions whose slot overlaps it. Cancelled sessions stay,
  * marked cancelled. Version 2 added the speaker's id, the lookup by speaker and cancellations. Async: scheduling a
  * session doesn't wait for the schedule, and a caller that wants to read the session it scheduled awaits it.
  */
object PublicSchedule extends ReadModel(Schedule, scheduleEntry, version = 2, Async):
  val byConference =
    lookup(entry => (Equal(entry.conference, ConferenceId.schema), Ascending(entry.slot.present.start, instant))).list
  val bySpeaker = lookup(entry => Equal(entry.speaker.present.speaker, SpeakerId.schema)).list
  val happeningAt =
    lookup(entry => (Equal(entry.conference, ConferenceId.schema), Overlaps(entry.slot)(_.start, _.end))).list

/** What deciding a registration needs: the session's seats, the user's agenda, whether the conference is open, and the
  * terms of the voucher the user redeems, only if they redeem one.
  */
val Registering = decisionModel(
  "Registering",
  (session = Session, user = User, conference = Conference, voucher = Voucher.optional)
).reads(parameters =>
  (
    seats = Seats.of(parameters.session),
    agenda = Agenda.of(parameters.user),
    conference = ConferenceStatus.of(parameters.conference),
    voucher = VoucherTerms.of(parameters.voucher)
  )
)

val SessionNotFound = rejection("SessionNotFound")
val ConferenceNotPublished = rejection("ConferenceNotPublished")
val SessionFull = rejection("SessionFull")

/** The user already holds a seat in `session`, whose slot overlaps. */
val ScheduleOverlap = rejection("ScheduleOverlap", SessionId.schema)

/** The voucher redeemed wasn't issued for the conference. */
val VoucherInvalid = rejection("VoucherInvalid")

final case class RegisterForSession(
    user: UserId,
    session: SessionId,
    conference: ConferenceId,
    voucher: Option[VoucherId] = None
)

/** Takes a seat in a session of a published conference, if one is free and the user is free at that time, redeeming the
  * voucher of the conference they name, if any. Replies with the new registration's id.
  */
val registerForSession = command[RegisterForSession]("RegisterForSession")
  .reads(Registering)(input =>
    (session = input.session, user = input.user, conference = input.conference, voucher = input.voucher)
  )
  .emits(registered)
  .rejects(SessionNotFound, ConferenceNotPublished, SessionFull, ScheduleOverlap, VoucherInvalid)
  .supplies((registration = fresh(RegistrationId.schema)))
  .decide: (input, state, supplied, _) =>
    for
      // The input carries the conference, so the decision checks that the session belongs to it
      slot <- state.seats.slot.filter(_ => state.seats.open(input.conference)).toRight(SessionNotFound)
      _ <- Either.cond(state.conference.published, (), ConferenceNotPublished)
      _ <- Either.cond(state.seats.taken.size < state.seats.capacity, (), SessionFull)
      _ <- state.agenda
        .collectFirst { case (other, booked) if booked.overlaps(slot) => ScheduleOverlap(other) }
        .toLeft(())
      _ <- Either.cond(state.voucher.forall(_.contains(input.conference)), (), VoucherInvalid)
    yield
      val registration =
        Registered(supplied.registration, input.user, input.session, input.conference, slot, input.voucher)
      Accept(List(registered(registration)), supplied.registration)
  .schemas(
    input = (field("user", UserId.schema) :*
      field("session", SessionId.schema) :*
      field("conference", ConferenceId.schema) :*
      field("voucher", VoucherId.schema).nullable).to[RegisterForSession],
    reply = RegistrationId.schema
  )

/** What an organizer's command needs about a session: its seats, and then the organizer's view of the conference that
  * the seats name, if the session was ever scheduled.
  */
val SessionPlanning = decisionModel("SessionPlanning", (session = Session))
  .reads(parameters => (seats = Seats.of(parameters.session)))
  .thenReads(state => (organizing = Organizing((conference = state.seats.conference))))

final case class CancelSession(session: SessionId)

/** The chair cancels a session of their conference, which ends every registration in it in the same append. The
  * cancellation records when it happened, at the instant the store supplies.
  */
val cancelSession = command[CancelSession]("CancelSession")
  .reads(SessionPlanning)(input => (session = input.session))
  .emits(sessionCancelled, registrationEnded)
  .rejects(Chairing.refusals, SessionNotFound)
  .supplies((now = now))
  .decide: (input, state, supplied, author) =>
    for
      organizing <- state.organizing.toRight(SessionNotFound)
      _ <- Chairing.check(organizing, author)
      conference <- state.seats.conference.filter(state.seats.open).toRight(SessionNotFound)
    yield
      val ended = state.seats.taken.map: seat =>
        registrationEnded(RegistrationEnded(seat.registration, seat.user, input.session))
      Accept(sessionCancelled(SessionCancelled(input.session, conference, supplied.now)) :: ended, ())
  .schemas(input = field("session", SessionId.schema).toRecord.to[CancelSession])
