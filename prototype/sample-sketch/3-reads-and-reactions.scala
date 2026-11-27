// SKETCH — does not compile. Read models, automations and the event model value that ties everything together.

package sample

import io.taig.grimm.*
import json.*

// ─── Read models ────────────────────────────────────────────────────────────────────────────────────────────────────
//
// A read model wraps a projection with a state schema, a version and a delivery. Grimm derives storage, columns and
// indexes for every backend; the application writes no SQL. Lookup kinds are a closed set that Grimm ships with an
// in-memory and a Postgres implementation, held to agree by Grimm's own tests (✂️ Q2: no application kinds, no
// `.supporting(…)`, no `Kinds` type parameter, no agreement kit, no geo modules).
//
// ✂️ Q4: one version per read model. Changing the declaration without bumping the version refuses to start; bumping it
// builds the new version from the event store before the node serves, then drops the old one.

final case class DirectoryEntry(slug: Option[Slug], title: String, location: Option[Point], published: Boolean)

val Directory = projection("Directory", by = Conference)(DirectoryEntry(None, "", None, false))
  .on(conferenceCreated)((_, e) => DirectoryEntry(Some(e.data.slug), e.data.title, Some(e.data.location), false))
  .on(conferenceRenamed)((d, e) => d.copy(slug = Some(e.data.to)))
  .on(conferencePublished)((d, _) => d.copy(published = true))

/** Inline: committed with the append, so a handler can read its own write right after `execute`. */
val ConferenceDirectory = readModel(Directory, directoryEntry, version = 1, Inline)
  .lookup("bySlug")(Equal(_.slug)).single
  .lookup("near")(Equal(_.published), Near(_.location)).paged // filters by radius and orders by distance

/** Inline, fetched only by key (the user), which every read model offers without declaring a lookup. */
val MyAgenda = readModel(Agenda, agendaSchema, version = 1, Inline)

final case class ScheduleEntry(
    conference: Option[ConferenceId],
    slot: Option[TimeSlot],
    speaker: Option[SpeakerId],
    speakerName: Option[Personal[SpeakerId, String]],
    translations: Map[String, String],
    cancelled: Boolean
)

val Schedule = projection("Schedule", by = Session)(ScheduleEntry(None, None, None, None, Map.empty, false))
  .on(sessionScheduled): (s, e) =>
    s.copy(Some(e.data.conference), Some(e.data.slot), Some(e.data.speaker.speaker), Some(e.data.speaker.name))
  .on(abstractTranslated)((s, e) => s.copy(translations = s.translations + (e.data.language -> e.data.text)))
  .on(sessionCancelled)((s, _) => s.copy(cancelled = true))

/** Async: caught up after the append by a runner. After `SpeakerErased`, the erasure runner rebuilds the speaker's rows
  * and `speakerName` reads `Shredded`, without this projection handling erasure at all.
  */
val PublicSchedule = readModel(Schedule, scheduleEntry, version = 1, Async)
  .lookup("byConference")(Equal(_.conference), Equal(_.cancelled), Ascending(_.slot.start)).paged
  .lookup("bySpeaker")(Equal(_.speaker)).list
  .lookup("happeningAt")(Equal(_.conference), Overlaps(_.slot)).list // ✂️ was the sample's own `HappeningAt` kind

// ─── Ports: external systems, declared by the shape of their requests and responses ─────────────────────────────────

final case class TranslationRequest(text: String, language: String)
final case class Translation(text: String)

val Translator = port("Translator", request = translationRequest, response = translation)

final case class Mail(to: String, subject: String, body: String)

val Mailer = port("Mailer", request = mail, response = unit)

// ─── Automations: declared reactions, at-least-once ─────────────────────────────────────────────────────────────────

/** Translates every submitted abstract. The read happens before the paid call, so an abstract that changed meanwhile
  * is skipped. If it changes during the call, `RecordTranslation` rejects with `AbstractChanged`, which is dropped.
  */
val translateAbstract = automation("TranslateAbstract")
  .triggeredBy(abstractSubmitted)
  .reads(e => (abstract = AbstractStatus.of(e.session)))
  .calls(Translator): (event, state) =>
    Option.when(state.abstract.hash.contains(event.data.hash))(TranslationRequest(event.data.text, "de"))
  .issues(recordTranslation): (event, _, translation) =>
    Some(RecordTranslation(event.data.session, event.data.hash, "de", translation.text))
  .drops(AbstractChanged, Conflict)
  .metadata(_ => Author(user = None))

final case class ContactState(email: Option[Personal[UserId, String]])

val Contact = projection("Contact", by = User)(ContactState(None))
  .on(userSignedUp)((_, e) => ContactState(Some(e.data.email)))

/** Port only: mails a confirmation. A user erased before the mail goes out reads `Shredded`, so nothing is sent. */
val confirmRegistration = automation("ConfirmRegistration")
  .triggeredBy(registered)
  .reads(e => (contact = Contact.of(e.user)))
  .calls(Mailer): (event, state) =>
    state.contact.email.flatMap(_.revealed).map(to => Mail(to, "You're registered", s"Seat ${event.data.registration}"))

// ✂️ No relays and no integration events. If spatz/api ever publishes, a port-only automation with concurrency 1 is an
// ordered, at-least-once outbox.

// ─── The event model: the whole bounded context as one value ────────────────────────────────────────────────────────
//
// ✂️ New: one erased, introspectable value that the pure interpreter, both stores and the scenario runners all read.
// Projections, decision models and ports are reached through what references them. What the types know is checked at
// compile time (README, G). What only values know (models reached through nesting, constraint paths, personal
// subjects) is checked by `validate`, which `Store` acquire and every scenario runner call.

val conference = EventModel("Conference")(
  events,
  constraints = (ConferenceSlug, VoucherCodes, UserIdentity, Chair, LastAdministrator),
  commands = (signIn, createConference, handOverChair, cancelSession, registerForSession, recordTranslation, eraseUser),
  readModels = (ConferenceDirectory, MyAgenda, PublicSchedule),
  automations = (translateAbstract, confirmRegistration)
)
