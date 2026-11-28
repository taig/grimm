package io.taig.grimm.store

import cats.syntax.all.*
import io.taig.grimm.Position
import io.taig.grimm.Query

/** What makes an append fail: an event `query` selects, stored after `after`. A decision appends with the query it read
  * and the head it read up to, so it fails exactly when another append changed what it decided on.
  */
final case class AppendCondition(query: Query, after: Position):
  /** Whether `event` makes an append on this condition fail. */
  def selects(event: StoredEvent): Boolean = event.position > after && query.matches(event.eventType, event.tags)
