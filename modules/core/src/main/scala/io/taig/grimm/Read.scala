package io.taig.grimm

import cats.data.NonEmptySet

import scala.collection.immutable.SortedSet

/** What a decision model reads from its parameters `R`: a projection for the tag value at a path, giving a state `S`.
  */
sealed trait Read[R, S, M]:
  private[grimm] def start(root: R): Fold[M, S]

  /** The projections this read folds. */
  private[grimm] def projections: List[Projection[?, ?, ?, ?, ?, M]]

object Read:
  /** The state a read gives. */
  type State[X] = X match
    case Read[?, s, ?] => s

  final class OfProjection[R, S, M] private[grimm] (
      val projection: Projection[?, S, ?, ?, ?, M],
      val path: List[String],
      private[grimm] val key: R => Any
  ) extends Read[R, S, M]:
    override private[grimm] def projections: List[Projection[?, ?, ?, ?, ?, M]] = List(projection)

    override private[grimm] def start(root: R): Fold[M, S] =
      val value = key(root)
      // A projection that handles no event type selects nothing, so nothing can change its state
      val item = NonEmptySet.fromSet(SortedSet.from(projection.handles)).map(QueryItem(_, Set(projection.tag(value))))
      Fold.OfProjection(projection, value, item, projection.initial)

/** A read in progress: the query items it selects, and its state after the events stepped through so far. */
sealed private[grimm] trait Fold[M, +S]:
  def items: List[QueryItem]

  def step(event: Event[Any, M]): Fold[M, S]

  def state: S

private[grimm] object Fold:
  /** Steps only through the events its own query item selects, so no part of a model folds another part's events. It
    * folds them for `key`, the value of the projection's tag type that the item selects. A projection that handles no
    * event type has no item.
    */
  final case class OfProjection[M, S](
      projection: Projection[?, S, ?, ?, ?, M],
      key: Any,
      item: Option[QueryItem],
      state: S
  ) extends Fold[M, S]:
    override def items: List[QueryItem] = item.toList

    override def step(event: Event[Any, M]): Fold[M, S] =
      if item.exists(_.matches(event.eventType, event.tags)) then copy(state = projection.fold(state, event, key))
      else this

  /** Several reads side by side, whose states form the named tuple `S`. */
  final case class Many[M, S](reads: List[Fold[M, Any]], assemble: List[Any] => S) extends Fold[M, S]:
    override def items: List[QueryItem] = reads.flatMap(_.items)

    override def step(event: Event[Any, M]): Fold[M, S] = copy(reads = reads.map(_.step(event)))

    override def state: S = assemble(reads.map(_.state))
