package io.taig.grimm.store

import cats.data.NonEmptyList
import io.taig.grimm.EventModel
import io.taig.grimm.Position

import java.util.UUID

/** A broken rule that no caller can handle as a domain outcome, so it is raised in `F` instead of returned. */
sealed abstract class Defect(message: String) extends RuntimeException(message)

object Defect:
  /** Acquiring a store refused the event model, because [[EventModel#validate]] found `violations`. */
  final case class InvalidModel(violations: NonEmptyList[EventModel.Violation])
      extends Defect(violations.map(_.message).toList.mkString("The event model is invalid: ", "; ", ""))

  /** An append carried the id `id`, which an event already has. */
  final case class DuplicateId(id: UUID) extends Defect(s"An event with the id $id exists already")

  /** The stored event at `position` doesn't decode against the event model. */
  final case class Undecodable(position: Position, reason: String)
      extends Defect(s"The event at position ${position.value} doesn't decode: $reason")

  /** A supplied value couldn't be minted, because its schema doesn't read what the runtime mints. */
  final case class Unsuppliable(name: String, reason: String)
      extends Defect(s"The supplied value $name can't be minted: $reason")
