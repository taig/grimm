package io.taig.grimm.store

import cats.data.NonEmptyList
import io.taig.grimm.EventModel
import io.taig.grimm.Position
import io.taig.grimm.Reaction
import io.taig.grimm.ReadModel
import io.taig.grimm.Tag

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** A broken rule that no caller can handle as a domain outcome, so it is raised in `F` instead of returned. */
sealed abstract class Defect(message: String) extends RuntimeException(message)

object Defect:
  /** Acquiring a store refused the event model, because [[EventModel#validate]] found `violations`. */
  final case class InvalidModel(violations: NonEmptyList[EventModel.Violation])
      extends Defect(violations.map(_.message).toList.mkString("The event model is invalid: ", "; ", ""))

  /** An append carried the id `id`, which an event already has. */
  final case class DuplicateId(id: UUID) extends Defect(s"An event with the id $id exists already")

  object DuplicateId:
    /** The first of `ids` that is `stored` already or repeated among them, if any: what makes their append a defect. */
    def among(ids: NonEmptyList[UUID], stored: UUID => Boolean): Option[DuplicateId] =
      ids.find(id => stored(id) || ids.toList.count(_ == id) > 1).map(DuplicateId(_))

  /** An event of the type `eventType` holds `held` in its data, its metadata or its tags, or as the time it was
    * recorded, which no store holds (ADR 0037, ADR 0044), such as a tag whose value is longer than an index holds (ADR
    * 0039). A personal value is held to it as well, although it is stored encrypted, since a read model stores it
    * revealed. Nothing was appended. What the event holds is never shown.
    */
  final case class Unstorable(eventType: String, held: String)
      extends Defect(s"An event of $eventType holds $held, which no store holds")

  /** An event of the type `eventType` was to be appended whose data or metadata its own schema doesn't read again, or
    * one of whose tags its tag type doesn't, as `reason` says, so every read, runner and rebuild over it would fail for
    * good (ADR 0038, ADR 0040). Nothing was appended. `reason` names what the schemas ask for, never what the event
    * holds, which may be personal.
    */
  final case class Unreadable(eventType: String, reason: String)
      extends Defect(s"An event of $eventType wouldn't be read again: $reason")

  /** The store was asked for the row at a key, or for the events a decision is made on, by a value of the tag type
    * `tagType` that holds `held`, which no store holds (ADR 0037), or that is longer than an index holds (ADR 0039), so
    * no event carries it. The value is never shown.
    */
  final case class Untaggable(tagType: String, held: String)
      extends Defect(s"The store was asked for a value of $tagType with $held, which no store holds")

  /** A history was to be imported into a store that isn't a new one, as `reason` says: it holds events, or it was
    * opened before, so read models, automations, jobs and the erasure runner may be registered with it already (ADR
    * 0044). Nothing was appended.
    */
  final case class Unimportable(reason: String) extends Defect(s"A history can't be imported into the store: $reason")

  /** An import was given an event of the type `eventType` that was recorded at `recorded`: before `since`, which is as
    * far back as its history goes, or after `now`, when it was imported (ADR 0044). Nothing was appended.
    */
  final case class Untimely(eventType: String, recorded: Instant, since: Instant, now: Instant)
      extends Defect(
        s"A history can't be imported with an event of $eventType recorded at $recorded: it goes back to $since, and " +
          s"it is $now"
      )

  /** An append, the last attempt of a command, a rebuild or an import waited longer than `timeout` for the store-wide
    * lock, an import for whatever was registering something at that moment, or a takeover or a migration for a write
    * that ran already, or for whoever read a table or a view that it changes. Never retried: a store that can't take
    * its lock in time is overloaded, or something holds the lock, and a retry would only add to the queue. Whoever
    * opens a store may try again, by [[Prepared.open]].
    */
  final case class LockTimeout(timeout: FiniteDuration)
      extends Defect(s"Waited longer than $timeout for a lock on the store")

  /** The store's own tables are at internal version `version`, which a newer release of Grimm migrated them to, while
    * this one knows versions up to `latest` only. Rolling back is a deploy of the old code (ADR 0057), which has to be
    * built with that newer Grimm then (ADR 0059).
    */
  final case class UnknownSchemaVersion(version: Int, latest: Int)
      extends Defect(
        s"The store's tables are at internal version $version, newer than $latest, the latest this Grimm knows"
      )

  /** The stored event at `position` doesn't decode against the event model. */
  final case class Undecodable(position: Position, reason: String)
      extends Defect(s"The event at position ${position.value} doesn't decode: $reason")

  /** Folding the event at `position` into a row of the read model `readModel` failed: its handler failed, the row's
    * state doesn't decode, or wouldn't once it was written (ADR 0040), or the event doesn't. The append that wrote the
    * event rolled back. `cause` is what the handler or a column threw, if anything did, which a runner records as the
    * failure's class.
    */
  final case class Unfoldable(readModel: ReadModel.Id, position: Position, reason: String)(
      val cause: Option[Throwable] = None
  ) extends Defect(s"The read model ${readModel.show} can't fold the event at position ${position.value}: $reason"):
    cause.foreach(initCause)

  /** A swap on the registration of the read model version `readModel` would have inserted or deleted it, or moved its
    * checkpoint, which moves only together with its rows: by a catch-up or an append.
    */
  final case class Unswappable(readModel: ReadModel.Id)
      extends Defect(s"The checkpoint of the read model ${readModel.show} moves only together with its rows")

  /** An automation or a job issued its command for what it `tried`, which ended in the rejection named `rejection` that
    * it doesn't drop, so it tries that again later. Only the rejection's name is held, never its data, which may be
    * personal.
    */
  final case class Undropped(tried: Tried, rejection: String)
      extends Defect(s"The command that ${tried.by} issued for ${tried.what} ended in $rejection, which isn't dropped")

  /** A job's step at the row it `tried` led to `ending`, and the row is as it was: no event moved it, this step's or
    * any other (ADR 0072). So the job would take the row again at once, and for good. `ending` names event types and
    * rejections only.
    */
  final case class Unmoved(tried: Tried.Row | Tried.GivingUp, ending: Reaction.Ending)
      extends Defect(s"${Unmoved.step(ending)} by ${tried.by} left ${tried.what} as it was")

  object Unmoved:
    /** What led to `ending`, for the message of the error. */
    private def step(ending: Reaction.Ending): String = ending match
      case Reaction.Ending.Issued(_, Nil)        => "A command without an event"
      case Reaction.Ending.Issued(_, emitted)    => s"A command that emitted ${emitted.mkString(", ")}"
      case Reaction.Ending.Dropped(_, rejection) => s"A command that ended in $rejection"
      case Reaction.Ending.Skipped(_)            => "A skip"
      // None of these reaches the question whether the row moved
      case Reaction.Ending.Undropped(_, rejection) => s"A command that ended in $rejection"
      case Reaction.Ending.Unanswered              => "A request without an answer"
      case Reaction.Ending.Called                  => "A request alone"
      case Reaction.Ending.Idle                    => "Nothing"

  /** The settings give the automation or the job that `runner` runs a concurrency window of `concurrency`, less than
    * one, so it could never handle anything. Acquiring the store refused to start.
    */
  final case class Windowless(runner: RunnerId.Attempting, concurrency: Int)
      extends Defect(s"The runner $runner has a concurrency window of $concurrency, less than one")

  /** A catch-up was asked to fold up to `upTo`, past the head `head`: it would move its checkpoint past events appended
    * later, which it would then never fold.
    */
  final case class BeyondHead(upTo: Position, head: Position)
      extends Defect(s"A catch-up can't go up to position ${upTo.value}, past the head at ${head.value}")

  /** The declarations of `readModels` changed what their stored versions' fingerprints cover, without a version bump:
    * their rows were folded for a declaration that no longer exists. Acquiring the store refused to start.
    */
  final case class Unversioned(readModels: NonEmptyList[ReadModel.Id])
      extends Defect(
        readModels.map(_.show).toList.mkString("", ", ", " changed without a version bump: declare a new version")
      )

  /** Another application version took the store over in the tenure numbered `by`, so the tenure numbered `tenure`,
    * which this store was opened in, ended, and it can't write anymore (ADR 0056). Nothing was written. This never
    * passes: the process has to go out of service, and must not be started again, as it would take the store back.
    */
  final case class Replaced(tenure: TenureNumber, by: TenureNumber)
      extends Defect(
        s"Another version of the application took the store over: this one held it in tenure ${tenure.value}, and it is in " +
          s"tenure ${by.value} now. Take this process out of service, and don't start it again, or it takes the store back"
      )

  /** Another application version took the store over in the tenure numbered `by`, since this one was prepared to take
    * it over from the one that held it before (ADR 0058). Preparing or opening the store was refused, and what the
    * other version holds is as that one left it. Starting this one again takes the store over from it.
    */
  final case class Overtaken(by: TenureNumber)
      extends Defect(
        s"Yet another version of the application took the store over in tenure ${by.value}, since this one was prepared to. " +
          "Nothing was changed. Start this one again if it is the one to hold the store"
      )

  /** The tags of the event types `changed` say aren't what they were, and the store holds events of each. An event
    * keeps the tags it was appended with, so whatever looks for the ones declared now would miss those events without a
    * word (ADR 0048). Acquiring the store refused to start, and left its events, read models and runners as they were.
    */
  final case class Retagged(changed: NonEmptyList[Retagged.Changed])
      extends Defect(
        changed
          .map(_.describe)
          .toList
          .mkString(
            "The store holds events of event types whose tags changed: ",
            "; ",
            ". An event keeps the tags it was appended with, so give these event types their old tags back, and " +
              "declare a new event type for other ones"
          )
      )

  object Retagged:
    /** How the tags of the event type `eventType` changed. */
    final case class Changed(eventType: String, changes: NonEmptyList[Change]):
      /** These changes, as a clause of a sentence. */
      val describe: String = s"$eventType ${changes.map(_.describe).toList.mkString(", ")}"

    /** How the tags of an event type changed. */
    enum Change:
      /** Its events carry the tag type `tagType`, which those stored don't. */
      case Gained(tagType: String)

      /** Its events don't carry the tag type `tagType` anymore, which those stored do. */
      case Lost(tagType: String)

      /** Its tags of the tag type `tagType` are derived from the fields at `to`, and those of the events stored from
        * the ones at `from`, which gave one of them another tag. The empty path is the event as a whole, as of a bare
        * tag that every event carries.
        */
      case Moved(tagType: String, from: Set[List[String]], to: Set[List[String]])

      /** This change, as a clause of a sentence about its event type. */
      def describe: String = this match
        case Gained(tagType)          => s"gained $tagType"
        case Lost(tagType)            => s"lost $tagType"
        case Moved(tagType, from, to) => s"derives $tagType from ${Change.fields(to)} instead of ${Change.fields(from)}"

    object Change:
      /** The fields at `paths`, as a declaration selects them. */
      private def fields(paths: Set[List[String]]): String =
        paths.toList
          .map(path => if path.isEmpty then "the whole event" else ("event" :: path).mkString("."))
          .sorted
          .mkString(" and ")

  /** The view of a read model, or the table of a version it replaces, `relation`, can't be replaced or dropped, because
    * `dependents`, which the application created, depend on it. Grimm never drops them with `CASCADE`: acquiring the
    * store is refused, and the application version that holds it goes on with the version that is current.
    */
  final case class InUse(relation: String, dependents: NonEmptyList[String])
      extends Defect(
        dependents.toList.mkString(s"$relation can't be replaced or dropped, because these depend on it: ", ", ", "")
      )

  /** The row of the read model `readModel` at `key` doesn't decode through its state schema. */
  final case class UndecodableRow(readModel: ReadModel.Id, key: List[String], reason: String)
      extends Defect(
        s"The row ${key.mkString("[", ", ", "]")} of the read model ${readModel.show} doesn't decode: $reason"
      )

  /** The `single` lookup `lookup` of the read model `readModel` matched more than one row: what its declaration says is
    * unique isn't.
    */
  final case class Ambiguous(readModel: ReadModel.Id, lookup: String)
      extends Defect(s"The single lookup $lookup of the read model ${readModel.show} matched more than one row")

  /** Two parts of the read model `readModel`'s lookups, or what one of them counts by, read `path` into different
    * columns, through different schemas, as different values, such as a point for nearness and a value for equality, or
    * from different paths within it, which would write its one column in two ways. Acquiring the store refused to
    * start.
    */
  final case class Conflicting(readModel: ReadModel.Id, path: List[String])
      extends Defect(
        s"The read model ${readModel.show} reads ${path.mkString(".")} into two different columns"
      )

  /** The lookup `lookup` of the read model `readModel` ranges over, orders by or looks for the highest value at `path`,
    * whose schema writes something other than text, a number, a boolean or a date-time, which no two stores compare
    * alike. Acquiring the store refused to start, in memory as on Postgres.
    */
  final case class Unorderable(readModel: ReadModel.Id, lookup: String, path: List[String])
      extends Defect(
        s"The lookup $lookup of the read model ${readModel.show} compares ${path.mkString(".")}, which isn't text, a number, a boolean or a date-time"
      )

  /** The lookup `lookup` of the read model `readModel` was given an argument no two stores compare alike, as `reason`
    * says: a date-time before the year 1 or after the year 9999, a number that isn't finite or that is longer than an
    * index holds (ADR 0039), more texts than a row is found by the beginnings of (ADR 0052), or anything else that no
    * store holds (ADR 0037).
    */
  final case class Incomparable(readModel: ReadModel.Id, lookup: String, reason: String)
      extends Defect(s"The lookup $lookup of the read model ${readModel.show} can't compare its argument: $reason")

  /** The lookup `lookup` of the read model `readModel` counted its rows by an element, or found a highest value among
    * them, that doesn't read through the schema it is written through, as `reason` says.
    */
  final case class UndecodableCount(readModel: ReadModel.Id, lookup: String, reason: String)
      extends Defect(
        s"The lookup $lookup of the read model ${readModel.show} counted by a value that doesn't decode: $reason"
      )

  /** The lookup `lookup` of the read model `readModel` was given a cursor that doesn't point into its rows: one with
    * another number of key values than its keys, or of orderings' values than its orderings, or with a value that its
    * ordering can't hold. Each store would seek past it differently, so neither does.
    */
  final case class ForeignCursor(readModel: ReadModel.Id, lookup: String)
      extends Defect(s"The lookup $lookup of the read model ${readModel.show} was given a cursor of another lookup")

  /** A paged lookup was asked for a page of `size` rows, which is fewer than one. */
  final case class Unpageable(size: Int) extends Defect(s"A page holds at least one row, not $size")

  /** The store was configured with the schema `schema`, whose name is empty or longer than the 63 bytes Postgres keeps
    * of a name. Acquiring the store refused to start, before it opened a connection.
    */
  final case class UnnameableSchema(schema: String)
      extends Defect(
        s"The schema name '$schema' is empty or longer than the ${Names.limit} bytes Postgres keeps of a name"
      )

  /** The read model `readModel` would name a column, table, view or index `name`, which no store can, as `reason` says.
    * Acquiring the store refused to start, in memory as on Postgres.
    */
  final case class Unnameable(readModel: ReadModel.Id, name: String, reason: Unnameable.Reason)
      extends Defect(s"The read model ${readModel.show} can't name anything $name: ${reason.describe(readModel)}")

  /** Why a read model's name can't be given. */
  object Unnameable:
    /** Why a name can't be given. */
    enum Reason:
      /** It is the empty name of a column of the whole state, which a lookup reads by its root path. */
      case Empty

      /** It is longer than the 63 bytes Postgres keeps of an identifier. */
      case TooLong

      /** The read model `by`, which may be the one refused, names another column of the same table, or another table,
        * view or index of the store, alike.
        */
      case Taken(by: ReadModel.Id)

      /** This reason, as a clause of a sentence about `readModel`. */
      def describe(readModel: ReadModel.Id): String = this match
        case Empty                        => "a lookup reads its whole state, whose column would have no name"
        case TooLong                      => s"it is longer than the ${Names.limit} bytes Postgres keeps of a name"
        case Taken(by) if by == readModel => "it names something else that too"
        case Taken(by)                    => s"the read model ${by.show} names something that too"

  /** The database lacks extensions that the read models' lookups need: `statements` create them. Grimm never creates an
    * extension itself, which takes more rights than it should hold, so acquiring the store refused to start, before it
    * touched the database.
    */
  final case class MissingExtensions(statements: NonEmptyList[String])
      extends Defect(
        statements.toList.mkString("The database lacks extensions the read models need. Create them with: ", " ", "")
      )

  /** A key was asked for the data subject `subject`, whose key was destroyed: a personal value of an erased subject
    * can't be written readable again (ADR 0014).
    */
  final case class Erased(subject: Tag) extends Defect(s"The data subject ${subject.show} is erased")

  /** The key store holds neither a key nor a tombstone for the data subject `subject`, whose personal values are stored
    * encrypted. A misconfigured key store, never read as shredded.
    */
  final case class MissingKey(subject: Tag)
      extends Defect(s"The key store holds neither a key nor a tombstone of the data subject ${subject.show}")

  /** An event of the type `eventType` holds a personal value of the data subject `subject`, which isn't among its tags,
    * so erasing the subject wouldn't find the event. Nothing was appended.
    */
  final case class ForeignSubject(eventType: String, subject: Tag)
      extends Defect(s"An event of $eventType holds a personal value of ${subject.show}, which it isn't tagged with")

  /** The event at `position` holds a personal value that doesn't decrypt: `what`. Its ciphertext was changed, moved to
    * another event or subject, or written by something other than Grimm.
    */
  final case class Undecipherable(position: Position, what: String)
      extends Defect(s"The event at position ${position.value} holds a personal value that doesn't decrypt: $what")

  /** A supplied value couldn't be minted, because its schema doesn't read what the runtime mints. */
  final case class Unsuppliable(name: String, reason: String)
      extends Defect(s"The supplied value $name can't be minted: $reason")
