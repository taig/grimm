package io.taig.grimm.store

import cats.data.NonEmptyList
import io.taig.grimm.EventModel
import io.taig.grimm.Position
import io.taig.grimm.ReadModel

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

  /** An append waited longer than `timeout` for the store-wide lock. Never retried: a store that can't take its lock in
    * time is overloaded, or something holds the lock, and a retry would only add to the queue.
    */
  final case class LockTimeout(timeout: FiniteDuration)
      extends Defect(s"An append waited longer than $timeout for the store-wide lock")

  /** The store's own tables are at internal version `version`, which a newer release of Grimm migrated them to, while
    * this one knows versions up to `latest` only. Rolling back is a deploy of the old code (ADR 0010), but not onto
    * tables that the new code changed.
    */
  final case class UnknownSchemaVersion(version: Int, latest: Int)
      extends Defect(
        s"The store's tables are at internal version $version, newer than $latest, the latest this Grimm knows"
      )

  /** The stored event at `position` doesn't decode against the event model. */
  final case class Undecodable(position: Position, reason: String)
      extends Defect(s"The event at position ${position.value} doesn't decode: $reason")

  /** Folding the event at `position` into a row of the read model `readModel` failed: its handler failed, the row's
    * state doesn't decode, or the event doesn't. The append that wrote the event rolled back.
    */
  final case class Unfoldable(readModel: ReadModel.Id, position: Position, reason: String)
      extends Defect(s"The read model ${readModel.show} can't fold the event at position ${position.value}: $reason")

  /** The declarations of `readModels` changed what their stored versions' fingerprints cover, without a version bump:
    * their rows were folded for a declaration that no longer exists. Acquiring the store refused to start.
    */
  final case class Unversioned(readModels: NonEmptyList[ReadModel.Id])
      extends Defect(
        readModels.map(_.show).toList.mkString("", ", ", " changed without a version bump: declare a new version")
      )

  /** The view of a read model, or the table of a version it replaces, `relation`, can't be replaced or dropped, because
    * `dependents`, which the application created, depend on it. Grimm never drops them with `CASCADE`: the new version
    * isn't made current, and the old one stays.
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

  /** Two filters of the read model `readModel` read `path` through different schemas, which would write its column in
    * two ways. Acquiring the store refused to start.
    */
  final case class Conflicting(readModel: ReadModel.Id, path: List[String])
      extends Defect(
        s"The read model ${readModel.show} filters on ${path.mkString(".")} through two different schemas"
      )

  /** The read model `readModel` derives the identifier `name`, which another of its columns has as well, or which is
    * longer than Postgres keeps whole. Acquiring the store refused to start, in memory as on Postgres.
    */
  final case class Unnameable(readModel: ReadModel.Id, name: String)
      extends Defect(
        s"The read model ${readModel.show} derives $name, which another of its columns is named, or which is too long"
      )

  /** A supplied value couldn't be minted, because its schema doesn't read what the runtime mints. */
  final case class Unsuppliable(name: String, reason: String)
      extends Defect(s"The supplied value $name can't be minted: $reason")
