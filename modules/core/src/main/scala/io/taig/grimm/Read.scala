package io.taig.grimm

/** What a decision model reads from its parameters `R`, giving a state `S`. A read that needs nothing from them, such
  * as a [[GlobalProjection]], reads from any parameters.
  *
  * Only Grimm implements it: its members are private to Grimm.
  */
trait Read[-R, S, M]:
  private[grimm] def start(root: R): Fold[M, S]

  /** The projections this read folds, through every model it nests. */
  private[grimm] def projections: List[Projection[?, ?, ?, M]]

  /** The constraints whose holders this read folds, through every model it nests. */
  private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]]

  /** The decision models this read nests, with every model they nest in turn. */
  private[grimm] def models: List[DecisionModel[?, ?, ?, M]]

object Read:
  /** The state a read gives. */
  type State[X] = X match
    case Read[?, s, ?] => s

  /** A keyed read for the tag values at a path, as many as its cardinality says: its state for one value, an `Option`
    * of it for an optional value, or a `Map` from each value to its state.
    */
  final class OfKey[R, S, M] private[grimm] (
      val keyed: Keyed[?, M],
      val path: List[String],
      val cardinality: Parameter.Cardinality,
      private[grimm] val key: R => Any
  ) extends Read[R, S, M]:
    override private[grimm] def projections: List[Projection[?, ?, ?, M]] = keyed.projections

    override private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = keyed.constraints

    override private[grimm] def models: List[DecisionModel[?, ?, ?, M]] = Nil

    // The cardinality fixes both the shape of the key at run time and the state `S` that the typed `of` promised
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    override private[grimm] def start(root: R): Fold[M, S] =
      val fold = cardinality match
        case Parameter.Cardinality.One      => keyed.folding(key(root))
        case Parameter.Cardinality.Optional =>
          Fold.Many(key(root).asInstanceOf[Option[Any]].toList.map(keyed.folding), _.headOption)
        case Parameter.Cardinality.Each =>
          val keys = key(root).asInstanceOf[Set[Any]].toList
          Fold.Many(keys.map(keyed.folding), states => keys.zip(states).toMap)
      fold.asInstanceOf[Fold[M, S]]

  /** A decision model nested in another, with its parameters bound to the other's: its state, under the entry it is
    * read as.
    */
  final class OfModel[R, S, M] private[grimm] (val bound: DecisionModel.Bound[R, ?, S, M]) extends Read[R, S, M]:
    override private[grimm] def projections: List[Projection[?, ?, ?, M]] = bound.model.projections

    override private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = bound.model.constraints

    override private[grimm] def models: List[DecisionModel[?, ?, ?, M]] = bound.model.reached

    override private[grimm] def start(root: R): Fold[M, S] = bound.start(root)

/** What a read keyed by one valued tag type folds for each of its keys, giving a state `S`: a projection, or the
  * holders of a constraint's value.
  */
trait Keyed[S, M]:
  /** The valued tag type whose values key this. */
  def by: TagType[?, ?]

  /** The fold for one `key`, a value of [[by]]. */
  private[grimm] def folding(key: Any): Fold[M, S]

  private[grimm] def projections: List[Projection[?, ?, ?, M]]

  private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]]

/** A read in progress: the query items it selects, and its state after the events stepped through so far. The items may
  * grow with the events, for a read that only learns what else to select from what it read.
  */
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
      projection: Projection[?, S, ?, M],
      key: Any,
      item: Option[QueryItem],
      state: S
  ) extends Fold[M, S]:
    override def items: List[QueryItem] = item.toList

    override def step(event: Event[Any, M]): Fold[M, S] =
      if item.exists(_.matches(event.eventType, event.tags)) then copy(state = projection.fold(state, event, key))
      else this

  /** The holders of one `value` of a constraint, in the order they claimed it. A value's claims and releases carry its
    * tags, but a release by holder carries only the holder's: those are selected for the holders it currently has, the
    * only ones such a release can take the value from.
    */
  final case class OfHolders[M](
      constraint: Constraint[?, ?, ?, ?, ?, ?],
      value: List[Tag],
      state: Vector[Constraint.Holding]
  ) extends Fold[M, Vector[Constraint.Holding]]:
    override def items: List[QueryItem] = constraint.items(value, state.map(_.tag))

    override def step(event: Event[Any, M]): OfHolders[M] =
      if items.exists(_.matches(event.eventType, event.tags)) then
        copy(state = constraint.applying(value, state, event.eventType, event.data))
      else this

  object OfHolders:
    /** The holders of `value` before any event. */
    def apply[M](constraint: Constraint[?, ?, ?, ?, ?, ?], value: List[Tag]): OfHolders[M] =
      OfHolders(constraint, value, Vector.empty)

  /** Every value one `holder` has claimed under a constraint, found through the holder's tag on its claims, each with
    * its holders as [[OfHolders]] reads them: a value the holder has given up since is among them, without it.
    *
    * Which values those are follows from the claims it has read, so it keeps the `events` it is stepped through, in
    * position order, and folds the holders of each value it finds from the first of them.
    */
  final case class ValuesOf[M](constraint: Constraint[?, ?, ?, ?, ?, ?], holder: Tag, events: Vector[Event[Any, M]])
      extends Fold[M, List[(Guard.Checked, Vector[Constraint.Holding])]]:
    private lazy val values: List[Guard.Checked] =
      events
        .flatMap(event => constraint.claimed(event.eventType, event.data))
        .collect { case (selection, claimant) if claimant == holder => selection }
        .distinctBy(_.tags)
        .map(selection => Guard.Checked(constraint, selection.tags, selection.typed))
        .toList

    private lazy val folds: List[OfHolders[M]] =
      values.map(checked => events.foldLeft(OfHolders[M](constraint, checked.value))(_.step(_)))

    override def items: List[QueryItem] = constraint.claimsOf(holder).toList ++ folds.flatMap(_.items)

    override def step(event: Event[Any, M]): ValuesOf[M] = copy(events = events :+ event)

    override def state: List[(Guard.Checked, Vector[Constraint.Holding])] = values.zip(folds.map(_.state))

  object ValuesOf:
    /** The values `holder` holds, before any event. */
    def apply[M](constraint: Constraint[?, ?, ?, ?, ?, ?], holder: Tag): ValuesOf[M] =
      ValuesOf(constraint, holder, Vector.empty)

  /** Several folds side by side, whose states `assemble` makes one. */
  final case class Many[M, S](reads: List[Fold[M, Any]], assemble: List[Any] => S) extends Fold[M, S]:
    override def items: List[QueryItem] = reads.flatMap(_.items)

    override def step(event: Event[Any, M]): Fold[M, S] = copy(reads = reads.map(_.step(event)))

    override def state: S = assemble(reads.map(_.state))
