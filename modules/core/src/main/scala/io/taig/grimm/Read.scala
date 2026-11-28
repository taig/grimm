package io.taig.grimm

import cats.data.NonEmptySet

import scala.collection.immutable.SortedSet

/** What a decision model reads from its parameters `R`, giving a state `S`. */
sealed trait Read[R, S, M]:
  private[grimm] def start(root: R): Fold[M, S]

  /** The projections this read folds, through every model it nests. */
  private[grimm] def projections: List[Projection[?, ?, ?, ?, ?, M]]

  /** The decision models this read nests, with every model they nest in turn. */
  private[grimm] def models: List[DecisionModel[?, ?, ?, M]]

object Read:
  /** The state a read gives. */
  type State[X] = X match
    case Read[?, s, ?] => s

  /** A projection for the tag values at a path, as many as its cardinality says: the projection's state for one value,
    * an `Option` of it for an optional value, or a `Map` from each value to its state.
    */
  final class OfProjection[R, S, M] private[grimm] (
      val projection: Projection[?, ?, ?, ?, ?, M],
      val path: List[String],
      val cardinality: Parameter.Cardinality,
      private[grimm] val key: R => Any
  ) extends Read[R, S, M]:
    override private[grimm] def projections: List[Projection[?, ?, ?, ?, ?, M]] = List(projection)

    override private[grimm] def models: List[DecisionModel[?, ?, ?, M]] = Nil

    // The cardinality fixes both the shape of the key at run time and the state `S` that the typed `of` promised
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    override private[grimm] def start(root: R): Fold[M, S] =
      val fold = cardinality match
        case Parameter.Cardinality.One      => folding(projection, key(root))
        case Parameter.Cardinality.Optional =>
          Fold.Many(key(root).asInstanceOf[Option[Any]].toList.map(folding(projection, _)), _.headOption)
        case Parameter.Cardinality.Each =>
          val keys = key(root).asInstanceOf[Set[Any]].toList
          Fold.Many(keys.map(folding(projection, _)), states => keys.zip(states).toMap)
      fold.asInstanceOf[Fold[M, S]]

  /** A decision model nested in another, with its parameters bound to the other's: its state, under the entry it is
    * read as.
    */
  final class OfModel[R, S, M] private[grimm] (val bound: DecisionModel.Bound[R, ?, S, M]) extends Read[R, S, M]:
    override private[grimm] def projections: List[Projection[?, ?, ?, ?, ?, M]] = bound.model.projections

    override private[grimm] def models: List[DecisionModel[?, ?, ?, M]] = bound.model.reached

    override private[grimm] def start(root: R): Fold[M, S] = bound.start(root)

  /** The fold of `projection` for one `key`, which steps only through the events its own query item selects. */
  private def folding[S, M](projection: Projection[?, S, ?, ?, ?, M], key: Any): Fold[M, S] =
    // A projection that handles no event type selects nothing, so nothing can change its state
    val item = NonEmptySet.fromSet(SortedSet.from(projection.handles)).map(QueryItem(_, Set(projection.tag(key))))
    Fold.OfProjection(projection, key, item, projection.initial)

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

  /** Several folds side by side, whose states `assemble` makes one. */
  final case class Many[M, S](reads: List[Fold[M, Any]], assemble: List[Any] => S) extends Fold[M, S]:
    override def items: List[QueryItem] = reads.flatMap(_.items)

    override def step(event: Event[Any, M]): Fold[M, S] = copy(reads = reads.map(_.step(event)))

    override def state: S = assemble(reads.map(_.state))
