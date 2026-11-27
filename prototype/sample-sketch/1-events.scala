// SKETCH — does not compile. The conference sample written against the slimmed-down v0 API (see README.md).
// Markers: ❓ = open point to discuss, ⚠️ = a problem found while writing this, ✂️ = differs from spec #27.

package sample

import io.taig.grimm.*
import io.taig.otter.Json
import json.*

import java.time.Instant
import java.util.UUID

// ─── Identifiers ────────────────────────────────────────────────────────────────────────────────────────────────────

final case class ConferenceId(value: UUID)
final case class SessionId(value: UUID)
final case class UserId(value: UUID)
final case class SpeakerId(value: UUID)
final case class RegistrationId(value: UUID)
final case class VoucherId(value: UUID)

val conferenceId = uuid.to[ConferenceId]
val sessionId = uuid.to[SessionId]
val userId = uuid.to[UserId]
val speakerId = uuid.to[SpeakerId]
val registrationId = uuid.to[RegistrationId]
val voucherId = uuid.to[VoucherId]

/** `devconf`, `devconf-2`, … The base never ends in `-<digits>`, otherwise `Slug("devconf-2", 0)` and
  * `Slug("devconf", 2)` would print the same tag value (red-team finding 8). `Slug.parse` enforces it.
  */
final case class Slug(base: String, ordinal: Int):
  def print: String = if ordinal == 0 then base else s"$base-$ordinal"

val slug: Json.Primitive.Text[Slug] = text.emap(Slug.parse)(_.print)

final case class TimeSlot(start: Instant, end: Instant):
  def overlaps(other: TimeSlot): Boolean = start.isBefore(other.end) && other.start.isBefore(end)

val timeSlot = (field("start", instant) :* field("end", instant)).to[TimeSlot]

// ─── Metadata: who caused an event ──────────────────────────────────────────────────────────────────────────────────

final case class Author(user: Option[UserId])
given Metadata[Author] = metadata(field("user", userId).nullable.toRecord.to[Author])

// ─── Tag types ──────────────────────────────────────────────────────────────────────────────────────────────────────

val Conference = tagType("Conference", conferenceId)
val Session = tagType("Session", sessionId)
val Registration = tagType("Registration", registrationId)
val Voucher = tagType("Voucher", voucherId)
val VoucherCode = tagType("VoucherCode", text)
val SlugTag = tagType("Slug", slug)

/** The slug without its ordinal, so the application can find the next free one (✂️ replaces the spec's `nextFree`). */
val SlugBase = tagType("SlugBase", text)

/** A data subject: every user gets their own encryption key, destroyed on erasure. */
val User = subject("User", userId)
val Speaker = subject("Speaker", speakerId)

/** The identity provider's subject, `google|1234`. Used for create-or-find on sign-in.
  *
  * A tag is a namespace plus an identifier, never personal data (README, decision A). Building the event set refuses a
  * tag selector whose path goes into a `Personal` value.
  */
val Identity = tagType("Identity", text)

/** Bare tag: marks events that concern an administrator, so "the last administrator" can be one global constraint. */
val Administrator = tagType("Administrator")

// ─── Users ──────────────────────────────────────────────────────────────────────────────────────────────────────────

final case class UserSignedUp(
    user: UserId,
    identity: String,
    name: Personal[UserId, String], // encrypted with the user's key, reads back as Revealed | Shredded
    email: Personal[UserId, String]
)

val userSignedUp = event("UserSignedUp")(
  (field("user", userId) :*
    field("identity", text) :*
    field("name", personal(User, text)) :*
    field("email", personal(User, text))).to[UserSignedUp]
).tags(e => (User.of(e.user), Identity.of(e.identity)))

final case class UserErased(user: UserId)

/** Appending this destroys the user's key. Grimm's erasure runner then rebuilds every read model row that held the
  * user's personal values.
  */
val userErased = event("UserErased")(field("user", userId).toRecord.to[UserErased])
  .tags(e => User.of(e.user))
  .erases(User)

final case class SpeakerErased(speaker: SpeakerId)

/** Speakers have no account: they are erased on request, like spatz/api's scraped people. */
val speakerErased = event("SpeakerErased")(field("speaker", speakerId).toRecord.to[SpeakerErased])
  .tags(e => Speaker.of(e.speaker))
  .erases(Speaker)

final case class AdministratorGranted(user: UserId)
final case class AdministratorRevoked(user: UserId)

val administratorGranted = event("AdministratorGranted")(field("user", userId).toRecord.to[AdministratorGranted])
  .tags(e => (User.of(e.user), Administrator.always))

val administratorRevoked = event("AdministratorRevoked")(field("user", userId).toRecord.to[AdministratorRevoked])
  .tags(e => (User.of(e.user), Administrator.always))

// ─── Conferences ────────────────────────────────────────────────────────────────────────────────────────────────────

final case class ConferenceCreated(conference: ConferenceId, slug: Slug, title: String, location: Point)
final case class ConferenceRenamed(conference: ConferenceId, from: Slug, to: Slug)
final case class ConferencePublished(conference: ConferenceId)

val conferenceCreated = event("ConferenceCreated")(
  (field("conference", conferenceId) :*
    field("slug", slug) :*
    field("title", text) :*
    field("location", point)).to[ConferenceCreated]
).tags(e => (Conference.of(e.conference), SlugTag.of(e.slug), SlugBase.of(e.slug.base)))

/** One event both releases the old slug and claims the new one, so a rename is atomic. */
val conferenceRenamed = event("ConferenceRenamed")(
  (field("conference", conferenceId) :* field("from", slug) :* field("to", slug)).to[ConferenceRenamed]
).tags(e =>
  (Conference.of(e.conference), SlugTag.of(e.from), SlugTag.of(e.to), SlugBase.of(e.from.base), SlugBase.of(e.to.base))
)

val conferencePublished = event("ConferencePublished")(field("conference", conferenceId).toRecord.to[ConferencePublished])
  .tags(e => Conference.of(e.conference))

final case class ChairAppointed(conference: ConferenceId, user: UserId)
final case class ChairHandedOver(conference: ConferenceId, from: UserId, to: UserId)

val chairAppointed = event("ChairAppointed")(
  (field("conference", conferenceId) :* field("user", userId)).to[ChairAppointed]
).tags(e => (Conference.of(e.conference), User.of(e.user)))

val chairHandedOver = event("ChairHandedOver")(
  (field("conference", conferenceId) :* field("from", userId) :* field("to", userId)).to[ChairHandedOver]
).tags(e => (Conference.of(e.conference), User.of(e.from), User.of(e.to)))

final case class VoucherIssued(voucher: VoucherId, conference: ConferenceId, code: String, discount: Int)

val voucherIssued = event("VoucherIssued")(
  (field("voucher", voucherId) :*
    field("conference", conferenceId) :*
    field("code", text) :*
    field("discount", int)).to[VoucherIssued]
).tags(e => (Voucher.of(e.voucher), Conference.of(e.conference), VoucherCode.of(e.code)))

// ─── Sessions: a schema evolution ───────────────────────────────────────────────────────────────────────────────────

/** Personal data nested in a payload: the speaker's name is encrypted with the speaker's key. */
final case class SpeakerDetails(speaker: SpeakerId, name: Personal[SpeakerId, String])
val speakerDetails = (field("speaker", speakerId) :* field("name", personal(Speaker, text))).to[SpeakerDetails]

/** v2: the slot is a `TimeSlot`. v1 stored `start` and `minutes`. */
final case class SessionScheduled(
    session: SessionId,
    conference: ConferenceId,
    slot: TimeSlot,
    capacity: Int,
    speaker: SpeakerDetails
)

final case class SessionScheduledV1(
    session: SessionId,
    conference: ConferenceId,
    start: Instant,
    minutes: Int,
    capacity: Int,
    speaker: SpeakerDetails
)

val sessionScheduled = event("SessionScheduled", version = 2)(
  (field("session", sessionId) :*
    field("conference", conferenceId) :*
    field("slot", timeSlot) :*
    field("capacity", int) :*
    field("speaker", speakerDetails)).to[SessionScheduled]
)
  .tags(e => (Session.of(e.session), Conference.of(e.conference), Speaker.of(e.speaker.speaker)))
  // Old events stay as they were written (goal 1); they are only read differently
  .upcastFrom(1, sessionScheduledV1Reader): v1 =>
    SessionScheduled(
      v1.session,
      v1.conference,
      TimeSlot(v1.start, v1.start.plusSeconds(v1.minutes * 60L)),
      v1.capacity,
      v1.speaker
    )

final case class SessionCancelled(session: SessionId, conference: ConferenceId)

val sessionCancelled = event("SessionCancelled")(
  (field("session", sessionId) :* field("conference", conferenceId)).to[SessionCancelled]
).tags(e => (Session.of(e.session), Conference.of(e.conference)))

final case class AbstractSubmitted(session: SessionId, text: String, hash: String)
final case class AbstractTranslated(session: SessionId, hash: String, language: String, text: String)

val abstractSubmitted = event("AbstractSubmitted")(
  (field("session", sessionId) :* field("text", text) :* field("hash", text)).to[AbstractSubmitted]
).tags(e => Session.of(e.session))

val abstractTranslated = event("AbstractTranslated")(
  (field("session", sessionId) :* field("hash", text) :* field("language", text) :* field("text", text))
    .to[AbstractTranslated]
).tags(e => Session.of(e.session))

// ─── Registrations ──────────────────────────────────────────────────────────────────────────────────────────────────

final case class Registered(
    registration: RegistrationId,
    user: UserId,
    session: SessionId,
    conference: ConferenceId,
    slot: TimeSlot,
    voucher: Option[VoucherId]
)

val registered = event("Registered")(
  (field("registration", registrationId) :*
    field("user", userId) :*
    field("session", sessionId) :*
    field("conference", conferenceId) :*
    field("slot", timeSlot) :*
    field("voucher", voucherId).nullable).to[Registered]
).tags(e =>
  (
    Registration.of(e.registration),
    User.of(e.user),
    Session.of(e.session),
    Conference.of(e.conference),
    Voucher.optional(e.voucher)
  )
)

final case class RegistrationEnded(registration: RegistrationId, user: UserId, session: SessionId)

val registrationEnded = event("RegistrationEnded")(
  (field("registration", registrationId) :* field("user", userId) :* field("session", sessionId))
    .to[RegistrationEnded]
).tags(e => (Registration.of(e.registration), User.of(e.user), Session.of(e.session)))

// ─── The closed set of event types ──────────────────────────────────────────────────────────────────────────────────

val events = Events(
  userSignedUp,
  userErased,
  speakerErased,
  administratorGranted,
  administratorRevoked,
  conferenceCreated,
  conferenceRenamed,
  conferencePublished,
  chairAppointed,
  chairHandedOver,
  voucherIssued,
  sessionScheduled,
  sessionCancelled,
  abstractSubmitted,
  abstractTranslated,
  registered,
  registrationEnded
)
