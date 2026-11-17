package io.taig.grimm

/** A position in the global log, counted as the number of events the whole store holds.
  *
  * `Position` is to the global log what `Version` is to a single stream, and confusing the two is the classic beginner
  * mistake: a `Version` guards optimistic concurrency within one aggregate, a `Position` records how far a projection
  * has read across all of them. They are different counters over different things.
  *
  * Like `Version` it counts rather than indexes, so a projection resumes with `readAll(from = lastSeenPosition)` and
  * never has to add one to anything.
  */
opaque type Position = Long

object Position:
  /** Nothing consumed yet. */
  val Initial: Position = 0L

  /** Rebuild a position from a persisted value, so a projection can resume across restarts. */
  def of(count: Long): Position = count

  extension (position: Position) def value: Long = position
