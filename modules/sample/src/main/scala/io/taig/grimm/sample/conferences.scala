package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.grimm.sample.json.*
import io.taig.otter.Json

// Conferences: each has a slug that names it, unique while it holds it, and one chair who organizes it.

/** `devconf`, `devconf-2`, `devconf-3`, …: a base and its ordinal, the first of which isn't printed. */
final case class Slug(base: BaseSlug, ordinal: Int):
  val print: String = if ordinal == 1 then base.value else s"${base.value}-$ordinal"

object Slug:
  private val numbered = "(.+)-([2-9]|[1-9][0-9]+)".r

  /** The slug `print` printed as `text`. A suffix that `print` never writes, `-1` or `-02`, is part of no slug. */
  def parse(text: String): Either[String, Slug] = text match
    case numbered(base, ordinal) => BaseSlug.parse(base).map(Slug(_, ordinal.toInt))
    case _                       => BaseSlug.parse(text).map(Slug(_, 1))

  val schema: Json.Primitive.Text[Slug] = codec("slug", parse, _.print)

/** A slug, which names one conference at a time. */
val SlugTag = tagType("Slug", Slug.schema)

/** A slug's base, which every slug of the same base carries, so the next free ordinal is one read. */
val SlugBase = tagType("SlugBase", BaseSlug.schema)

final case class ConferenceCreated(conference: ConferenceId, slug: Slug, title: String)

final case class ConferenceRenamed(conference: ConferenceId, from: Slug, to: Slug)

final case class ConferencePublished(conference: ConferenceId)

final case class ConferenceLocated(conference: ConferenceId, venue: Point)

final case class ChairAppointed(conference: ConferenceId, user: UserId)

final case class ChairHandedOver(conference: ConferenceId, from: UserId, to: UserId)

val conferenceCreated = event("ConferenceCreated")(
  (field("conference", ConferenceId.schema) :* field("slug", Slug.schema) :* field("title", string))
    .to[ConferenceCreated]
).tags(event => (Conference.of(event.conference), SlugTag.of(event.slug), SlugBase.of(event.slug.base)))

/** One event both releases the old slug and claims the new one, so a rename is atomic. */
val conferenceRenamed = event("ConferenceRenamed")(
  (field("conference", ConferenceId.schema) :* field("from", Slug.schema) :* field("to", Slug.schema))
    .to[ConferenceRenamed]
).tags(event =>
  (
    Conference.of(event.conference),
    SlugTag.of(event.from),
    SlugTag.of(event.to),
    SlugBase.of(event.from.base),
    SlugBase.of(event.to.base)
  )
)

val conferencePublished = event("ConferencePublished")(
  field("conference", ConferenceId.schema).toRecord.to[ConferencePublished]
).tags(event => Conference.of(event.conference))

/** Where a conference takes place, which the chair may set and change at any time. */
val conferenceLocated = event("ConferenceLocated")(
  (field("conference", ConferenceId.schema) :* field("venue", Point.schema)).to[ConferenceLocated]
).tags(event => Conference.of(event.conference))

val chairAppointed = event("ChairAppointed")(
  (field("conference", ConferenceId.schema) :* field("user", UserId.schema)).to[ChairAppointed]
).tags(event => (Conference.of(event.conference), User.of(event.user)))

/** One event both releases the chair from one user and claims it for the other, so a handover is atomic. */
val chairHandedOver = event("ChairHandedOver")(
  (field("conference", ConferenceId.schema) :* field("from", UserId.schema) :* field("to", UserId.schema))
    .to[ChairHandedOver]
).tags(event => (Conference.of(event.conference), User.of(event.from), User.of(event.to)))

/** A slug names one conference at a time. Renaming releases the old slug, so another conference can take it. */
val ConferenceSlug = unique("ConferenceSlug", value = SlugTag, holder = Conference)
  .claimedBy(conferenceCreated)(value = _.slug, holder = _.conference)
  .claimedBy(conferenceRenamed)(value = _.to, holder = _.conference)
  .releasedBy(conferenceRenamed)(value = _.from, holder = _.conference)
  .rejects("SlugTaken")

/** One chair per conference. */
val Chair = unique("Chair", value = Conference, holder = User)
  .claimedBy(chairAppointed)(value = _.conference, holder = _.user)
  .claimedBy(chairHandedOver)(value = _.conference, holder = _.to)
  .releasedBy(chairHandedOver)(value = _.conference, holder = _.from)
  .rejects("ChairTaken")

/** The ordinals the slugs of one base take. A rename from one base to another carries both, and is folded once for
  * each: it frees an ordinal of the one and takes an ordinal of the other.
  */
val TakenOrdinals = projection("TakenOrdinals", by = SlugBase)(Set.empty[Int])
  .on(conferenceCreated)((taken, event, _) => taken + event.data.slug.ordinal)
  .on(conferenceRenamed): (taken, event, base) =>
    val freed = if event.data.from.base == base then taken - event.data.from.ordinal else taken
    if event.data.to.base == base then freed + event.data.to.ordinal else freed

final case class ConferenceStatusState(slug: Option[Slug], published: Boolean)

val ConferenceStatus = projection("ConferenceStatus", by = Conference)(ConferenceStatusState(None, published = false))
  .on(conferenceCreated)((state, event) => state.copy(slug = Some(event.data.slug)))
  .on(conferenceRenamed)((state, event) => state.copy(slug = Some(event.data.to)))
  .on(conferencePublished)((state, _) => state.copy(published = true))

/** A conference as the directory lists it: the slug it goes by, its title, whether it is published and where it takes
  * place, once it is known.
  */
final case class DirectoryEntry(slug: Option[Slug], title: String, published: Boolean, venue: Option[Point] = None)

val Directory = projection("Directory", by = Conference)(DirectoryEntry(slug = None, title = "", published = false))
  .on(conferenceCreated)((_, event) => DirectoryEntry(Some(event.data.slug), event.data.title, published = false))
  .on(conferenceRenamed)((entry, event) => entry.copy(slug = Some(event.data.to)))
  .on(conferencePublished)((entry, _) => entry.copy(published = true))
  .on(conferenceLocated)((entry, event) => entry.copy(venue = Some(event.data.venue)))

val directoryEntry: Json.Record[DirectoryEntry] =
  (field("slug", Slug.schema).nullable :*
    field("title", string) :*
    field("published", boolean) :*
    field("venue", Point.schema).nullable).to[DirectoryEntry]

/** Every conference, found by the slug it goes by now, listed by title, published or not, or found near a point,
  * nearest first, both a page at a time. Inline, so a conference is found by a new slug as soon as the rename returns.
  * The slug constraint keeps a slug to one conference, so `bySlug` is `single`.
  */
object ConferenceDirectory extends ReadModel(Directory, directoryEntry, version = 1, Inline):
  val bySlug = lookup(entry => Equal(entry.slug, Slug.schema)).single
  val byTitle = lookup(entry => (Equal(entry.published, boolean), Ascending(entry.title, string))).paged
  val near = lookup(entry => (Equal(entry.published, boolean), Near(entry.venue))).paged

/** What every organizer's command needs about a conference: its status and who chairs it. */
val Organizing = decisionModel("Organizing", (conference = Conference))
  .reads(parameters =>
    (status = ConferenceStatus.of(parameters.conference), chair = Chair.holder.of(parameters.conference))
  )

val NotSignedIn = rejection("NotSignedIn")

/** The check every organizer's command makes: the conference exists, and the author of the command chairs it. The
  * commands list what it refuses as one group.
  */
object Chairing:
  val ConferenceNotFound = rejection("ConferenceNotFound")
  val NotChair = rejection("NotChair")

  val refusals = (ConferenceNotFound, NotChair)
  type Refusals = Rejection.Values[refusals.type]

  /** The conference's slug and its chair, who is the `author`. */
  def check(
      view: (status: ConferenceStatusState, chair: Option[UserId]),
      author: Author
  ): Either[Refusals, (Slug, UserId)] =
    for
      slug <- view.status.slug.toRight(ConferenceNotFound)
      chair <- view.chair.filter(author.user.contains).toRight(NotChair)
    yield (slug, chair)

final case class CreateConference(title: String, base: BaseSlug)

/** Creates a conference under the first free ordinal of its slug base, chaired by its author. Replies with its id. */
val createConference = command[CreateConference]("CreateConference")
  .reads(input => (ordinals = TakenOrdinals.of(input.base)))
  .emits(conferenceCreated, chairAppointed)
  .rejects(NotSignedIn)
  .supplies((conference = fresh(ConferenceId.schema)))
  .decide: (input, state, supplied, author) =>
    for user <- author.user.toRight(NotSignedIn)
    yield
      val slug = Slug(input.base, Iterator.from(1).find(!state.ordinals.contains(_)).getOrElse(1))
      Accept(
        List(
          conferenceCreated(ConferenceCreated(supplied.conference, slug, input.title)),
          chairAppointed(ChairAppointed(supplied.conference, user))
        ),
        supplied.conference
      )
  .schemas(
    input = (field("title", string) :* field("base", BaseSlug.schema)).to[CreateConference],
    reply = ConferenceId.schema
  )

final case class RenameConference(conference: ConferenceId, to: Slug)

/** Gives the conference the slug `to`, which the chair picks. The slug constraint rejects one that another conference
  * holds.
  */
val renameConference = command[RenameConference]("RenameConference")
  .reads(Organizing)(input => (conference = input.conference))
  .emits(conferenceRenamed)
  .rejects(Chairing.refusals)
  .decide: (input, state, _, author) =>
    Chairing
      .check(state, author)
      .map: (slug, _) =>
        Accept(List(conferenceRenamed(ConferenceRenamed(input.conference, slug, input.to))), ())
  .schemas(input = (field("conference", ConferenceId.schema) :* field("to", Slug.schema)).to[RenameConference])

final case class HandOverChair(conference: ConferenceId, to: UserId)

/** The chair hands the conference over to another user, who then chairs it alone. */
val handOverChair = command[HandOverChair]("HandOverChair")
  .reads(Organizing)(input => (conference = input.conference))
  .emits(chairHandedOver)
  .rejects(Chairing.refusals)
  .decide: (input, state, _, author) =>
    Chairing
      .check(state, author)
      .map: (_, chair) =>
        Accept(List(chairHandedOver(ChairHandedOver(input.conference, chair, input.to))), ())
  .schemas(input = (field("conference", ConferenceId.schema) :* field("to", UserId.schema)).to[HandOverChair])
