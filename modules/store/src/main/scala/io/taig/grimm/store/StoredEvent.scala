package io.taig.grimm.store

import io.circe.Json
import io.taig.grimm.Position
import io.taig.grimm.Tag

import java.time.Instant
import java.util.UUID

/** An event as a backend stores it: data and metadata as JSON, at the version they were written in, with the tags
  * derived when it was appended.
  */
final case class StoredEvent(
    position: Position,
    id: UUID,
    eventType: String,
    version: Int,
    tags: List[Tag],
    data: Json,
    metadata: Json,
    recorded: Instant
)

/** An event to append: everything it is stored with but the position, which the backend assigns. */
final case class NewEvent(
    id: UUID,
    eventType: String,
    version: Int,
    tags: List[Tag],
    data: Json,
    metadata: Json,
    recorded: Instant
):
  /** This event, stored at `position`. */
  def at(position: Position): StoredEvent =
    StoredEvent(position, id, eventType, version, tags, data, metadata, recorded)
