package io.taig.grimm

import cats.data.NonEmptyList
import cats.data.NonEmptySet

/** One clause of a query: an event matches when its type is one of `types` and it carries every one of `tags`. */
final case class QueryItem(types: NonEmptySet[String], tags: Set[Tag]):
  def matches(eventType: String, carried: Iterable[Tag]): Boolean =
    types.contains(eventType) && tags.forall(carried.toSet.contains)

/** A selection of events. */
enum Query:
  /** Every event. */
  case All

  /** The events that match any of `items`. */
  case Items(items: NonEmptyList[QueryItem])

  def matches(eventType: String, carried: Iterable[Tag]): Boolean = this match
    case All          => true
    case Items(items) => items.exists(_.matches(eventType, carried))
