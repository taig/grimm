// SKETCH — does not compile. Constraints, projections, decision models and commands.

package sample

import io.taig.grimm.*
import json.*

// ─── Constraints: invariants no command can forget ──────────────────────────────────────────────────────────────────
//
// Grimm runs every constraint after `decide` on the events the command emitted, reads what it needs at the same head
// and adds its query items to the append condition. A concurrent claim therefore becomes a Conflict (retried), never a
// silently broken invariant. Semantics (✂️ red-team fix 4): fold all claims and releases of the append into the set of
// holders, then check the bound once.

/** A slug names one conference at a time. Renaming releases the old slug, so it can be taken again. */
val ConferenceSlug = unique("ConferenceSlug", value = SlugTag, holder = Conference)
  .claimedBy(conferenceCreated)(value = _.slug, holder = _.conference)
  .claimedBy(conferenceRenamed)(value = _.to, holder = _.conference)
  .releasedBy(conferenceRenamed)(value = _.from, holder = _.conference)
  .rejects("SlugTaken")

/** A voucher code is never issued twice within a conference, not even after the voucher expires: no release.
  *
  * ❓ The holder has to be the voucher, not the conference: re-claiming a value you already hold is allowed, so with
  * holder = Conference a conference could issue the same code twice. Is "holder" pulling its weight? (README, point I)
  */
val VoucherCodes = unique("VoucherCode", value = (VoucherCode, Conference), holder = Voucher)
  .claimedBy(voucherIssued)(value = e => (e.code, e.conference), holder = _.voucher)
  .rejects("VoucherCodeTaken")

/** One user per identity, which gives create-or-find on sign-in through the derived `holder` read. Erasing the user
  * releases their identity, so signing in again makes a new user.
  *
  * Release by holder (README, decision C): `UserErased` names only the user. Grimm finds every identity that user
  * holds through the `User` tag on the claims and releases it.
  */
val UserIdentity = unique("UserIdentity", value = Identity, holder = User)
  .claimedBy(userSignedUp)(value = _.identity, holder = _.user)
  .releasedBy(userErased)(holder = _.user)
  .rejects("IdentityTaken")

/** One chair per conference. A handover releases and claims in the same event, so it is atomic. */
val Chair = unique("Chair", value = Conference, holder = User)
  .claimedBy(chairAppointed)(value = _.conference, holder = _.user)
  .claimedBy(chairHandedOver)(value = _.conference, holder = _.to)
  .releasedBy(chairHandedOver)(value = _.conference, holder = _.from)
  .releasedBy(userErased)(holder = _.user) // an erased chair leaves the conference without one
  .rejects("ChairTaken")

/** The last administrator can't be revoked or erased. `Administrator` is bare, so this is one global group. */
val LastAdministrator = atLeastOne("LastAdministrator", value = Administrator, holder = User)
  .claimedBy(administratorGranted)(holder = _.user)
  .releasedBy(administratorRevoked)(holder = _.user)
  .releasedBy(userErased)(holder = _.user) // by holder: erasing a non-administrator releases nothing
  .rejects("LastAdministrator")

// ─── Projections: pure folds, kept by one tag type ──────────────────────────────────────────────────────────────────

final case class ConferenceState(exists: Boolean, slug: Option[Slug], published: Boolean)

val ConferenceStatus = projection("ConferenceStatus", by = Conference)(ConferenceState(false, None, false))
  .on(conferenceCreated)((s, e) => s.copy(exists = true, slug = Some(e.data.slug)))
  .on(conferenceRenamed)((s, e) => s.copy(slug = Some(e.data.to)))
  .on(conferencePublished)((s, _) => s.copy(published = true))

/** The ordinals taken under one slug base (✂️ replaces the spec's built-in `nextFree`).
  *
  * A rename from `devconf` to `kotlinconf-2` carries two `SlugBase` tags, so this projection folds it once for each
  * base. A handler may therefore take the key it folds for as a third argument (README, decision B).
  */
val TakenOrdinals = projection("TakenOrdinals", by = SlugBase)(Set.empty[Int])
  .on(conferenceCreated)((taken, e, _) => taken + e.data.slug.ordinal)
  .on(conferenceRenamed): (taken, e, base) =>
    val released = if e.data.from.base == base then taken - e.data.from.ordinal else taken
    if e.data.to.base == base then released + e.data.to.ordinal else released

final case class SeatsState(
    conference: Option[ConferenceId],
    slot: Option[TimeSlot],
    capacity: Int,
    cancelled: Boolean,
    holders: Map[RegistrationId, UserId]
)

val Seats = projection("Seats", by = Session)(SeatsState(None, None, 0, false, Map.empty))
  .on(sessionScheduled)((s, e) => s.copy(Some(e.data.conference), Some(e.data.slot), e.data.capacity))
  .on(sessionCancelled)((s, _) => s.copy(cancelled = true))
  .on(registered)((s, e) => s.copy(holders = s.holders + (e.data.registration -> e.data.user)))
  .on(registrationEnded)((s, e) => s.copy(holders = s.holders - e.data.registration))

/** The slots a user holds a seat in. */
val Agenda = projection("Agenda", by = User)(Map.empty[RegistrationId, (SessionId, TimeSlot)])
  .on(registered)((agenda, e) => agenda + (e.data.registration -> (e.data.session, e.data.slot)))
  .on(registrationEnded)((agenda, e) => agenda - e.data.registration)

final case class VoucherState(conference: Option[ConferenceId], discount: Int)

val VoucherTerms = projection("VoucherTerms", by = Voucher)(VoucherState(None, 0))
  .on(voucherIssued)((_, e) => VoucherState(Some(e.data.conference), e.data.discount))

final case class AbstractState(hash: Option[String], translated: Set[(String, String)])

val AbstractStatus = projection("AbstractStatus", by = Session)(AbstractState(None, Set.empty))
  .on(abstractSubmitted)((s, e) => s.copy(hash = Some(e.data.hash)))
  .on(abstractTranslated)((s, e) => s.copy(translated = s.translated + (e.data.hash -> e.data.language)))

// ─── Decision models: named, reusable reads ─────────────────────────────────────────────────────────────────────────
//
// A command's query and append condition are derived from what its model reads, so they can't drift apart. Each
// projection folds only the events its own query item selects.

/** What every organizer command needs about a conference. `Chair.holder` is derived from the constraint. */
val OrganizerView = decisionModel("OrganizerView", (conference = Conference))
  .reads(p => (status = ConferenceStatus.of(p.conference), chair = Chair.holder.of(p.conference)))

/** ❓ Nesting: the organizer view under `organizer`, plus the session's seats (README, point E). */
val SessionPlanning = decisionModel("SessionPlanning", (conference = Conference, session = Session))
  .reads(p => (organizer = OrganizerView(conference = p.conference), seats = Seats.of(p.session)))

val RegistrationModel = decisionModel(
  "Registration",
  (session = Session, user = User, conference = Conference, voucher = Voucher.optional)
).reads(p =>
  (
    seats = Seats.of(p.session),
    agenda = Agenda.of(p.user),
    conference = ConferenceStatus.of(p.conference),
    voucher = VoucherTerms.of(p.voucher) // Option[VoucherState]: read only when the input names a voucher
  )
)

// ─── Rejections ─────────────────────────────────────────────────────────────────────────────────────────────────────

val NotSignedIn = rejection("NotSignedIn")
val NotChair = rejection("NotChair")
val ConferenceNotFound = rejection("ConferenceNotFound")
val ConferenceNotPublished = rejection("ConferenceNotPublished")
val SessionNotFound = rejection("SessionNotFound")
val SessionFull = rejection("SessionFull")
val ScheduleOverlap = rejection("ScheduleOverlap", SessionId.schema)
val VoucherInvalid = rejection("VoucherInvalid")
val AbstractChanged = rejection("AbstractChanged")

// ─── Commands ───────────────────────────────────────────────────────────────────────────────────────────────────────
//
// Only `decide` is a function. Its argument and result types follow from the declaration: emitting an undeclared event
// or returning an unlisted rejection doesn't compile. Constraint rejections join the result type through `emits`.

final case class SignIn(identity: IdentityId, name: String, email: String)

/** Create-or-find: a known identity replies with its user and appends nothing. Two concurrent first sign-ins both
  * claim the identity, so one of them conflicts, retries and finds the other's user.
  *
  * ❓ An inline model, without a separate `decisionModel` (README, point E). ❓ `fresh` vs an input field (point D).
  */
val signIn = command("SignIn", input = signInInput, reply = UserId.schema)
  .reads(i => (existing = UserIdentity.holder.of(i.identity)))
  .emits(userSignedUp)
  .supplies((user = fresh(UserId.schema)))
  .decide: (input, state, supplied, _) =>
    state.existing match
      case Some(user) => Right(Accept(Nil, user))
      case None =>
        val user = supplied.user
        val signedUp = UserSignedUp(user, input.identity, Revealed(user, input.name), Revealed(user, input.email))
        Right(Accept(List(userSignedUp(signedUp)), user))

final case class CreateConference(title: String, slugBase: BaseSlug, location: Point)

/** Picks the next free slug under the base and makes the author the chair. Result type:
  * `Either[ConferenceSlug.Rejected | Chair.Rejected | Conflict, Accepted[ConferenceId]]`.
  */
val createConference = command("CreateConference", input = createConferenceInput, reply = ConferenceId.schema)
  .reads(i => (ordinals = TakenOrdinals.of(i.slugBase)))
  .emits(conferenceCreated, chairAppointed)
  .rejects(NotSignedIn)
  .supplies((conference = fresh(ConferenceId.schema)))
  .decide: (input, state, supplied, author) =>
    for user <- author.user.toRight(NotSignedIn)
    yield
      val slug = Slug(input.slugBase, Iterator.from(0).find(!state.ordinals.contains(_)).get)
      Accept(
        List(
          conferenceCreated(ConferenceCreated(supplied.conference, slug, input.title, input.location)),
          chairAppointed(ChairAppointed(supplied.conference, user))
        ),
        supplied.conference
      )

final case class HandOverChair(conference: ConferenceId, to: UserId)

val handOverChair = command("HandOverChair", input = handOverChairInput)
  .reads(OrganizerView(i => (conference = i.conference)))
  .emits(chairHandedOver)
  .rejects(ConferenceNotFound, NotChair)
  .decide: (input, state, _, author) =>
    for
      _ <- Either.cond(state.status.exists, (), ConferenceNotFound)
      from <- state.chair.filter(author.user.contains).toRight(NotChair)
    yield Accept(List(chairHandedOver(ChairHandedOver(input.conference, from, input.to))), ())

final case class CancelSession(conference: ConferenceId, session: SessionId)

/** Cancelling a session ends every registration in it, in the same append. */
val cancelSession = command("CancelSession", input = cancelSessionInput)
  .reads(SessionPlanning(i => (conference = i.conference, session = i.session)))
  .emits(sessionCancelled, registrationEnded)
  .rejects(NotChair, SessionNotFound)
  .decide: (input, state, _, author) =>
    for
      _ <- Either.cond(state.organizer.chair.exists(author.user.contains), (), NotChair)
      _ <- Either.cond(state.seats.conference.contains(input.conference) && !state.seats.cancelled, (), SessionNotFound)
    yield
      val ended = state.seats.holders.toList.map((registration, user) =>
        registrationEnded(RegistrationEnded(registration, user, input.session))
      )
      Accept(sessionCancelled(SessionCancelled(input.session, input.conference)) :: ended, ())

final case class RegisterForSession(
    user: UserId,
    session: SessionId,
    conference: ConferenceId,
    voucher: Option[VoucherId]
)

val registerForSession = command("RegisterForSession", input = registerInput, reply = RegistrationId.schema)
  .reads(RegistrationModel(i => (session = i.session, user = i.user, conference = i.conference, voucher = i.voucher)))
  .emits(registered)
  .rejects(SessionNotFound, ConferenceNotPublished, SessionFull, ScheduleOverlap, VoucherInvalid)
  .supplies((registration = fresh(RegistrationId.schema)))
  .decide: (input, state, supplied, _) =>
    for
      slot <- state.seats.slot
        .filter(_ => state.seats.conference.contains(input.conference) && !state.seats.cancelled)
        .toRight(SessionNotFound)
      _ <- Either.cond(state.conference.published, (), ConferenceNotPublished)
      _ <- Either.cond(state.seats.holders.size < state.seats.capacity, (), SessionFull)
      _ <- state.agenda.values
        .collectFirst { case (other, booked) if booked.overlaps(slot) => ScheduleOverlap(other) }
        .toLeft(())
      _ <- Either.cond(state.voucher.forall(_.conference.contains(input.conference)), (), VoucherInvalid)
    yield
      val registration = Registered(supplied.registration, input.user, input.session, input.conference, slot, input.voucher)
      Accept(List(registered(registration)), supplied.registration)

final case class RecordTranslation(session: SessionId, hash: String, language: String, text: String)

/** Issued by the translation automation. A translation of an abstract that changed meanwhile is rejected; recording the
  * same translation twice (at-least-once redelivery) is a no-op.
  */
val recordTranslation = command("RecordTranslation", input = recordTranslationInput)
  .reads(i => (abstract = AbstractStatus.of(i.session)))
  .emits(abstractTranslated)
  .rejects(AbstractChanged)
  .decide: (input, state, _, _) =>
    if !state.abstract.hash.contains(input.hash) then Left(AbstractChanged)
    else if state.abstract.translated.contains(input.hash -> input.language) then Right(Accept(Nil, ()))
    else Right(Accept(List(abstractTranslated(AbstractTranslated(input.session, input.hash, input.language, input.text))), ()))

final case class EraseUser(user: UserId)

/** No model: appends unconditionally, apart from the LastAdministrator guard. */
val eraseUser = command("EraseUser", input = eraseUserInput)
  .emits(userErased)
  .decide((input, _, _, _) => Right(Accept(List(userErased(UserErased(input.user))), ())))
