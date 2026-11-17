package io.taig.grimm

import zio.Chunk

/** A position in a stream, counted as the number of events the stream holds.
  *
  * This is the pivot of optimistic concurrency: a writer states the version it believes the stream to be at, and the
  * store refuses the write if reality has moved on. No locks, no coordination — just a comparison.
  *
  * Counting events (rather than numbering the last one) keeps the arithmetic off-by-one free: an empty stream is
  * `Initial`, and appending `n` events advances the version by `n`.
  */
opaque type Version = Long

object Version:
  /** The version of a stream that holds no events. */
  val Initial: Version = 0L

  def of(events: Chunk[?]): Version = events.length.toLong

  extension (version: Version) def value: Long = version
