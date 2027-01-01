package io.taig.grimm.store

import java.time.Instant

/** How much a lookup of what is due leaves to do at a given time: the rows that are `due` by then, and those that are
  * due `later`, each none if there is no such row.
  *
  * Since when the oldest row is due is the `first` of those that are due, and when the next one falls due is the
  * `first` of those that are due later.
  */
final case class Backlog(due: Option[Backlog.Rows], later: Option[Backlog.Rows])

object Backlog:
  /** Rows, at least one: how many they are, and when the one of them is due that is due `first`, as instants are
    * compared, truncated to the microsecond.
    */
  final case class Rows(count: Long, first: Instant)
