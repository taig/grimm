package io.taig.grimm

import cats.syntax.all.*

/** What a decision model reads by an `R`, giving a state `S`: by its parameters in the first step, and by the state of
  * the steps before in a further one. A read that needs nothing from it, such as a [[GlobalProjection]], reads by any
  * `R`.
  *
  * Only Grimm implements it: its members are private to Grimm.
  */
trait Read[-R, S, M]:
  private[grimm] def start(root: R): Fold[M, S]

  /** The projections this read folds, through every model it nests. */
  private[grimm] def projections: List[Projection[?, ?, ?, ?, M]]

  /** The constraints whose holders this read folds, through every model it nests. */
  private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]]

  /** The decision models this read nests, with every model they nest in turn. */
  private[grimm] def models: List[DecisionModel[?, ?, ?, M]]

object Read:
  /** The state a read gives. */
  type State[X] = X match
    case Read[?, s, ?] => s

  /** What a command, an automation or a job reads inline from an `R`, in every step: a keyed read, or a global
    * projection, and never a decision model, as it reads exactly one of those (ADR 0008).
    */
  type Inline[R, M] = OfKey[R, ?, M] | GlobalProjection[?, ?, ?, M]

  /** A keyed read for the tag values a path leads to, as many as its cardinality says: its state for one value, an
    * `Option` of it for an optional value, a `Map` from each value to its state, or an `Option` of one.
    */
  final class OfKey[R, S, M] private[grimm] (
      val keyed: Keyed[?, ?, ?, M],
      val path: List[String],
      val cardinality: Parameter.Cardinality,
      private[grimm] val keys: R => Option[Set[Any]]
  ) extends Read[R, S, M]:
    override private[grimm] val projections: List[Projection[?, ?, ?, ?, M]] = keyed.projections

    override private[grimm] val constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = keyed.constraints

    override private[grimm] val models: List[DecisionModel[?, ?, ?, M]] = Nil

    override private[grimm] def start(root: R): Fold[M, S] =
      shaped(cardinality, keys(root).map(_.toList.map(key => key -> keyed.folding(key))))

  /** A decision model nested in another, with its parameters bound to paths into what the other reads by: its state,
    * under the entry it is read as, in the shape of what its parameters are bound to. The model is read once, unless a
    * parameter that takes one value is bound to an optional one or to several, as many times as `cardinality` says.
    */
  final class OfModel[R, S, M] private[grimm] (
      val model: DecisionModel[?, ?, ?, M],
      val cardinality: Parameter.Cardinality,
      val bindings: List[(String, DecisionModel.Binding[R])]
  ) extends Read[R, S, M]:
    override private[grimm] val projections: List[Projection[?, ?, ?, ?, M]] = model.projections

    override private[grimm] val constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = model.constraints

    override private[grimm] val models: List[DecisionModel[?, ?, ?, M]] = model.reached

    override private[grimm] def start(root: R): Fold[M, S] =
      // At most one parameter is bound to several values, which the states are then under
      val index = bindings.indexWhere((_, binding) => binding.cardinality.several)
      val reads = bindings
        .traverse((_, binding) => binding.values(root))
        .map(_.traverse(_.toList).map(values => values.lift(index) -> model.start(Tuple.fromArray(values.toArray))))
      shaped(cardinality, reads.map(_.map((key, fold) => key.getOrElse(()) -> fold)))

  /** The states of `reads`, each a key with the fold for it, in the shape that `cardinality` says, or absent if there
    * are no `reads`.
    */
  // The cardinality fixes both how many reads there are and the state `S` that the typed declaration promised
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def shaped[M, S](cardinality: Parameter.Cardinality, reads: Option[List[(Any, Fold[M, Any])]]): Fold[M, S] =
    val fold = Fold.Many(
      reads.toList.flatten.map((_, fold) => fold),
      states =>
        val found = reads.map(_.map((key, _) => key).zip(states).toMap)
        cardinality match
          case Parameter.Cardinality.One          => states.head
          case Parameter.Cardinality.Optional     => states.headOption
          case Parameter.Cardinality.Each         => found.getOrElse(Map.empty)
          case Parameter.Cardinality.OptionalEach => found
    )
    fold.asInstanceOf[Fold[M, S]]

/** What a read keyed by one valued tag type folds for each of its keys, giving a state `S`: a projection, or the
  * holders of a constraint's value. Its keys are the values `V` of the tag type named `K`.
  */
trait Keyed[K <: String, V, S, M]:
  /** The valued tag type whose values key this. */
  def by: TagType[?, ?]

  /** This for the keys at `path`: the parameter of a decision model, which is labelled with this tag type, or values of
    * it in a command's input, an event's data or the state of the steps before. The state has the shape of the path: an
    * `Option` if it goes through something optional, a `Map` from each key if it goes through several, an `Option` of a
    * `Map` if it does both, and a state itself if it does neither.
    */
  def of[R, X, C](
      path: Path.To[R, X]
  )(using keys: Keys[X, K, V, C], shape: Shape[C]): Read.OfKey[R, Shape.State[C, S], M] =
    Read.OfKey(this, path.names, shape.cardinality, root => keys.in(path.read(root)).map(_.toSet))

  /** The fold for one `key`, a value of [[by]]. */
  private[grimm] def folding(key: Any): Fold[M, S]

  private[grimm] def projections: List[Projection[?, ?, ?, ?, M]]

  private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]]

/** A read in progress: the query items it selects, and its state after the events stepped through so far. The items may
  * grow with the events, for a read that only learns what else to select from what it read.
  */
sealed private[grimm] trait Fold[M, +S]:
  def items: List[QueryItem]

  /** What to read next, once the events that the items in `read` select were stepped through. The items a fold can't
    * know yet are left out: they are among these as soon as what they follow from is read whole.
    */
  def unread(read: List[QueryItem]): List[QueryItem] = items.distinct.filterNot(read.contains)

  def step(event: Event[Any, M]): Fold[M, S]

  def state: S

private[grimm] object Fold:
  /** Steps only through the events its own query item selects, so no part of a model folds another part's events. It
    * folds them for `key`, the value of the projection's tag type that the item selects. A projection that handles no
    * event type has no item.
    */
  final case class OfProjection[M, S](
      projection: Projection[?, S, ?, ?, M],
      key: Any,
      item: Option[QueryItem],
      state: S
  ) extends Fold[M, S]:
    override val items: List[QueryItem] = item.toList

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
    override val items: List[QueryItem] = constraint.items(value, state.map(_.tag))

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

  /** The reads of a step after those of the steps `before` it: `next` starts them from the state those give, and this
    * gives the states of both, in declaration order.
    *
    * What a step selects follows from the events the steps before it have read, so it keeps the `events` it is stepped
    * through, in position order, and folds its own reads from the first of them. They start from the state after all of
    * those events, so nothing is read by a key that was found and then lost again.
    *
    * No projection is ever given a part of what its item selects, such as the events that an earlier step happened to
    * read: a step only starts once the steps before it have read everything, and only folds once its own items are
    * read.
    */
  final case class Following[M](before: Fold[M, Tuple], next: Tuple => Fold[M, Tuple], events: Vector[Event[Any, M]])
      extends Fold[M, Tuple]:
    private lazy val started: Fold[M, Tuple] = next(before.state)

    private lazy val following: Fold[M, Tuple] = events.foldLeft(started)(_.step(_))

    override def items: List[QueryItem] = before.items ++ following.items

    override def unread(read: List[QueryItem]): List[QueryItem] =
      // No event was stepped through `started`, whatever was read, so it is only asked for what it selects first: what
      // a step of a nested model selects after that would follow from a state before any event
      def first: List[QueryItem] = started.unread(read = Nil).filterNot(read.contains)
      List(() => before.unread(read), () => first, () => following.unread(read))
        .collectFirstSome(items => Some(items()).filter(_.nonEmpty))
        .orEmpty

    override def step(event: Event[Any, M]): Following[M] = copy(before = before.step(event), events = events :+ event)

    override def state: Tuple = before.state ++ following.state

  object Following:
    /** The reads `next` starts after those `before` them, before any event. */
    def apply[M](before: Fold[M, Tuple], next: Tuple => Fold[M, Tuple]): Following[M] =
      Following(before, next, Vector.empty)

  /** Several folds side by side, whose states `assemble` makes one. */
  final case class Many[M, S](reads: List[Fold[M, Any]], assemble: List[Any] => S) extends Fold[M, S]:
    override def items: List[QueryItem] = reads.flatMap(_.items)

    override def unread(read: List[QueryItem]): List[QueryItem] = reads.flatMap(_.unread(read)).distinct

    override def step(event: Event[Any, M]): Fold[M, S] = copy(reads = reads.map(_.step(event)))

    override def state: S = assemble(reads.map(_.state))
