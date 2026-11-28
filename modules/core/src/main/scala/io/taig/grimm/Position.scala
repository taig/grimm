package io.taig.grimm

import cats.Order

/** The place of an event in the event store's total order. Ordered and strictly increasing, but not contiguous: code
  * may compare positions, never count them.
  */
opaque type Position = Long

object Position:
  /** The position before every event, which no event has: the head of an empty store. */
  val start: Position = 0L

  /** The position `value`, which a backend assigned. */
  def apply(value: Long): Position = value

  extension (position: Position)
    /** The position as a backend stores it. */
    def value: Long = position

  given Order[Position] = Order[Long]

  given Ordering[Position] = Ordering.Long
