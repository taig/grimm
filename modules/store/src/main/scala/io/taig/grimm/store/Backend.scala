package io.taig.grimm.store

import cats.data.NonEmptyList
import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.Query

/** The port a store's backend implements: events as JSON, in one total order.
  *
  * Every append takes one store-wide lock, so positions are commit order: once [[head]] returns `p`, no event at or
  * below `p` ever appears.
  */
trait Backend[F[_]]:
  /** The position of the last event appended, or [[Position.start]] while there is none. */
  def head: F[Position]

  /** The events `query` selects whose positions are after `after` and at most `upTo`, in position order. Read up to a
    * head, it returns the same events every time.
    */
  def read(query: Query, after: Position, upTo: Position): Stream[F, StoredEvent]

  /** Appends `events` in order, after every event stored, unless `condition` selects an event: then it appends nothing
    * and returns [[Backend.Conflict]]. Without a condition, it always appends. An id that is stored already, or that
    * occurs twice in `events`, is a [[Defect]] raised in `F`.
    */
  def append(
      events: NonEmptyList[NewEvent],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, NonEmptyList[Position]]]

object Backend:
  /** An append's condition selected an event, so nothing was appended. */
  case object Conflict

  type Conflict = Conflict.type
