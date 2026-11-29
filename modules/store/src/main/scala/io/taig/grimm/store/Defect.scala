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

  /** The row of the read model `readModel` at `key` doesn't decode through its state schema. */
  final case class UndecodableRow(readModel: ReadModel.Id, key: List[String], reason: String)
      extends Defect(
        s"The row ${key.mkString("[", ", ", "]")} of the read model ${readModel.show} doesn't decode: $reason"
      )

  /** A supplied value couldn't be minted, because its schema doesn't read what the runtime mints. */
  final case class Unsuppliable(name: String, reason: String)
      extends Defect(s"The supplied value $name can't be minted: $reason")
