package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.grimm.sample.json.*
import io.taig.otter.Json

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import scala.concurrent.duration.DurationInt

// Abstracts: the chair submits a session's abstract, and an automation has it translated by an external translator,
// which is paid per call.
//
// The sample's own terms:
//   - Abstract: what a session is about, as the chair last submitted it, known by the hash of its text.
//   - Translation: an abstract in another language, recorded for the hash of the text it translates.

final case class AbstractSubmitted(session: SessionId, conference: ConferenceId, text: String, hash: String)

final case class AbstractTranslated(session: SessionId, hash: String, language: String, text: String)

val abstractSubmitted = event("AbstractSubmitted")(
  (field("session", SessionId.schema) :*
    field("conference", ConferenceId.schema) :*
    field("text", string) :*
    field("hash", string)).to[AbstractSubmitted]
).tags(event => (Session.of(event.session), Conference.of(event.conference)))

val abstractTranslated = event("AbstractTranslated")(
  (field("session", SessionId.schema) :*
    field("hash", string) :*
    field("language", string) :*
    field("text", string)).to[AbstractTranslated]
).tags(event => Session.of(event.session))

/** The hash of an abstract's text, which tells two versions of it apart. */
def hashOf(text: String): String =
  MessageDigest
    .getInstance("SHA-256")
    .digest(text.getBytes(StandardCharsets.UTF_8))
    .map(byte => f"$byte%02x")
    .mkString

/** A session's abstract: the hash of its current text, if it has one, and the hashes and languages it was translated
  * for.
  */
final case class AbstractState(hash: Option[String], translated: Set[(String, String)])

val AbstractStatus = projection("AbstractStatus", by = Session)(AbstractState(hash = None, translated = Set.empty))
  .on(abstractSubmitted)((state, event) => state.copy(hash = Some(event.data.hash)))
  .on(abstractTranslated)((state, event) =>
    state.copy(translated = state.translated + (event.data.hash -> event.data.language))
  )

final case class SubmitAbstract(conference: ConferenceId, session: SessionId, text: String)

/** The chair submits the abstract of a session of their conference, which replaces the one before it, if any. */
val submitAbstract = command[SubmitAbstract]("SubmitAbstract")
  .reads(Organizing)(input => (conference = input.conference))
  .emits(abstractSubmitted)
  .rejects(Chairing.refusals)
  .decide: (input, state, _, author) =>
    Chairing
      .check(state, author)
      .map: _ =>
        val submitted = AbstractSubmitted(input.session, input.conference, input.text, hashOf(input.text))
        Accept(List(abstractSubmitted(submitted)), ())
  .schemas(
    input = (field("conference", ConferenceId.schema) :* field("session", SessionId.schema) :* field("text", string))
      .to[SubmitAbstract]
  )

/** The abstract changed since the text a translation translates was submitted. */
val AbstractChanged = rejection("AbstractChanged")

final case class RecordTranslation(session: SessionId, hash: String, language: String, text: String)

/** Records a translation of the abstract whose text has the hash `hash`, unless the abstract changed since. Recording
  * one for a hash and language that has one already records nothing, so a translation delivered again is harmless.
  */
val recordTranslation = command[RecordTranslation]("RecordTranslation")
  .reads(input => (current = AbstractStatus.of(input.session)))
  .emits(abstractTranslated)
  .rejects(AbstractChanged)
  .decide: (input, state, _, _) =>
    if !state.current.hash.contains(input.hash) then Left(AbstractChanged)
    else if state.current.translated.contains(input.hash -> input.language) then Right(Accept(Nil, ()))
    else
      val translated = AbstractTranslated(input.session, input.hash, input.language, input.text)
      Right(Accept(List(abstractTranslated(translated)), ()))
  .schemas(
    input = (field("session", SessionId.schema) :*
      field("hash", string) :*
      field("language", string) :*
      field("text", string)).to[RecordTranslation]
  )

final case class TranslationRequest(text: String, language: String)

final case class Translation(text: String)

/** The external translator, which translates a text into a language, and charges for every call. */
val Translator = port(
  "Translator",
  request = (field("text", string) :* field("language", string)).to[TranslationRequest],
  response = field("text", string).toRecord.to[Translation]
)

/** Has every abstract translated into German. It reads the abstract before the paid call, so one that changed since is
  * skipped. One that changes during the call makes `RecordTranslation` reject the translation as `AbstractChanged`,
  * which it drops: the new abstract is translated in turn.
  */
val translateAbstract = automation("TranslateAbstract")
  .triggeredBy(abstractSubmitted)
  .reads(event => (current = AbstractStatus.of(event.session)))
  .calls(Translator): (event, state) =>
    Option.when(state.current.hash.contains(event.data.hash))(TranslationRequest(event.data.text, language = "de"))
  .issues(recordTranslation): (event, _, translation) =>
    Some(RecordTranslation(event.data.session, event.data.hash, language = "de", translation.text))
  .drops(AbstractChanged)
  .metadata(_ => Author(user = None))

// Mails: every registration is confirmed, and one that a cancelled session ends is announced, to the address the user
// signed up with.

final case class Mail(to: String, subject: String, body: String)

/** The mail server, which sends a mail and answers nothing but that it took it. */
val Mailer =
  port("Mailer", request = (field("to", string) :* field("subject", string) :* field("body", string)).to[Mail])

/** The address a user signed up with, personal to them. */
val Contact = projection("Contact", by = User)(Option.empty[Personal[UserId, String]])
  .on(userSignedUp)((_, event) => Some(event.data.email))

/** Mails the user a confirmation of each registration. It calls nothing but the mail server, and issues no command. The
  * address of a user erased before the mail goes out reads shredded, so they are sent nothing. It gives up after a day:
  * the seat has been on the user's agenda since they registered, and a confirmation that late only makes them wonder.
  */
val confirmRegistration = automation("ConfirmRegistration")
  .triggeredBy(registered)
  .reads(event => (email = Contact.of(event.user)))
  .calls(Mailer): (event, state) =>
    state.email.flatMap(_.revealed).map(Mail(_, "You're registered", s"Your seat: ${event.data.registration}"))
  .givesUp(after = 1.day)

/** Mails everyone who held a seat in a session that is cancelled, once for each registration the cancellation ends. The
  * mail says which conference it is about, which the event doesn't: it names the session, the session its conference,
  * if it was ever scheduled, and the conference has the title. It never gives up, as nobody should find out at a closed
  * door.
  */
val announceCancellation = automation("AnnounceCancellation")
  .triggeredBy(registrationEnded)
  .reads(event => (email = Contact.of(event.user), session = Schedule.of(event.session)))
  .thenReads(state => (conference = Directory.of(state.session.conference)))
  .calls(Mailer): (_, state) =>
    for
      email <- state.email.flatMap(_.revealed)
      slot <- state.session.slot
      conference <- state.conference
    yield Mail(email, s"${conference.title}: a session is cancelled", s"It would have started at ${slot.start}")
