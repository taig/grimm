package io.taig.grimm

import java.time.Instant
import java.util.UUID

/** An event as every consumer receives it: current data, derived tags and the metadata, but never the version. */
final case class Event[+A, +M](
    id: UUID,
    eventType: String,
    data: A,
    tags: List[Tag],
    position: Position,
    recorded: Instant,
    metadata: M
)
