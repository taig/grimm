package io.taig.grimm

/** What a decision model reads from its parameters `R`: a projection for the tag value at a path, giving a state `S`.
  */
sealed trait Read[R, S, M]:
  private[grimm] def start(root: R): Fold[M, S]

object Read:
  /** The state a read gives. */
  type State[X] = X match
    case Read[?, s, ?] => s

  final class OfProjection[R, S, M] private[grimm] (
      val projection: Projection[?, S, ?, ?, ?, M],
      val path: List[String],
      tag: R => Tag
  ) extends Read[R, S, M]:
    override private[grimm] def start(root: R): Fold[M, S] =
      Fold.OfProjection(projection, QueryItem(projection.handles, Set(tag(root))), projection.initial)

/** A read in progress: the query items it selects, and its state after the events stepped through so far. */
sealed private[grimm] trait Fold[M, +S]:
  def items: List[QueryItem]

  def step(event: Event[Any, M]): Fold[M, S]

  def state: S

private[grimm] object Fold:
  /** Steps only through the events its own query item selects, so no part of a model folds another part's events. */
  final case class OfProjection[M, S](projection: Projection[?, S, ?, ?, ?, M], item: QueryItem, state: S)
      extends Fold[M, S]:
    override def items: List[QueryItem] = List(item)

    override def step(event: Event[Any, M]): Fold[M, S] =
      if item.matches(event.eventType, event.tags) then copy(state = projection.fold(state, event)) else this

  /** Several reads side by side, whose states form the named tuple `S`. */
  final case class Many[M, S](reads: List[Fold[M, Any]], assemble: List[Any] => S) extends Fold[M, S]:
    override def items: List[QueryItem] = reads.flatMap(_.items)

    override def step(event: Event[Any, M]): Fold[M, S] = copy(reads = reads.map(_.step(event)))

    override def state: S = assemble(reads.map(_.state))
