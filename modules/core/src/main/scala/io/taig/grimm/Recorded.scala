package io.taig.grimm

import java.time.Instant
import java.util.UUID

/** What an upcaster may read of the envelope beside the data: the event's id, the time it was recorded and its
  * metadata. Never the version or the position.
  */
final case class Recorded[+M](id: UUID, recorded: Instant, metadata: M)
