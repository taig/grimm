package io.taig.grimm

import cats.data.NonEmptyList

/** One clause of a query: an event matches when its type is one of `types` and it carries every one of `tags`. */
final case class QueryItem(types: Set[String], tags: Set[Tag]):
  def matches(eventType: String, carried: Iterable[Tag]): Boolean =
    types.contains(eventType) && tags.forall(carried.toSet.contains)

/** A selection of events: its items combined with OR. */
final case class Query(items: NonEmptyList[QueryItem]):
  def matches(eventType: String, carried: Iterable[Tag]): Boolean = items.exists(_.matches(eventType, carried))
