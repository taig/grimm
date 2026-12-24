package io.taig.grimm

import cats.data.NonEmptySet
import cats.syntax.all.*
import io.taig.otter.codec.JsonTextDecoder
import io.taig.otter.codec.JsonTextEncoder

import scala.annotation.implicitNotFound
import scala.annotation.targetName
import scala.collection.immutable.SortedSet

/** A fold with a permanent literal name `N`: an initial state, one pure handler per event type it consumes (their names
  * are the union `E`), and the tag types it is kept by. A [[KeyedProjection]] keeps one state per value of a valued tag
  * type, and a [[GlobalProjection]] keeps one state for the whole event store.
  */
sealed trait Projection[N <: String, S, E <: String, M]:
  /** The permanent name, which a read model over this projection is named after too. */
  def name: N

  /** The state before any event is folded in, which a key no event was folded for still holds. */
  def initial: S

  /** The valued tag types whose values key this projection's states, in order: none for a global projection. */
  def keptBy: List[TagType[?, ?]]

  /** How this projection folds the events of each event type it consumes, by the event type's name. */
  private[grimm] def handlers: Map[String, Projection.Handler[S, M]]

  /** The names of the event types this projection consumes. */
  def handles: Set[String] = handlers.keySet

  /** The event types this projection consumes, as its handlers were declared on them. */
  private[grimm] def eventTypes: List[EventType[?, ?, ?]] = handlers.values.map(_.eventType).toList

  private[grimm] def fold(state: S, event: Event[Any, M], key: Any): S =
    handlers.get(event.eventType).fold(state)(_.fold(state, event, key))

  /** The keys of the states an event carrying `tags` folds into, each printed as one value per kept-by tag type: every
    * combination of the event's values of those tag types, or the one empty key of a global projection.
    */
  private[grimm] def keys(tags: List[Tag]): List[List[String]] =
    keptBy.traverse(tagType => tags.filter(_.tagType == tagType.name).flatMap(_.value))

  /** The key a handler receives for the printed `key`, one value per kept-by tag type. */
  private[grimm] def key(key: List[String]): Either[String, Any]

  /** `key`, a key this projection is typed by, printed as one value per kept-by tag type. */
  private[grimm] def printed(key: Any): List[String]

object Projection:
  /** How a projection folds an event of `eventType` into a state, for the key it folds for. */
  final private[grimm] class Handler[S, M](
      val eventType: EventType[?, ?, ?],
      val fold: (S, Event[Any, M], Any) => S
  )

/** What a global projection is kept by: no tag type, so it folds every event it consumes into one state.
  * `projection("Totals", global)(0)`.
  */
object global

/** A projection kept by the valued tag type `K`, whose values `V` are its parameter: one state per value. */
final class KeyedProjection[N <: String, S, K <: String, V, E <: String, M] private[grimm] (
    val name: N,
    val by: TagType[K, V],
    val initial: S,
    private[grimm] val handlers: Map[String, Projection.Handler[S, M]]
) extends Projection[N, S, E, M],
      Keyed[K, V, S, M]:
  /** Folds events of `eventType` with `handler`. Compiles only if `eventType` declares the tag type this projection is
    * kept by, because otherwise the projection's query item would match less than it says.
    */
  def on[EN <: String, A, T](eventType: EventType[EN, A, T])(handler: (S, Event[A, M]) => S)(using
      Carries[EN, K, T]
  ): KeyedProjection[N, S, K, V, E | EN, M] = on(eventType)((state, event, _) => handler(state, event))

  /** Folds events of `eventType` with `handler`, which also receives the key it folds for: the value of the kept-by tag
    * type. An event that carries several such values is folded once for each of them.
    */
  @targetName("onKeyed")
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def on[EN <: String, A, T](eventType: EventType[EN, A, T])(handler: (S, Event[A, M], V) => S)(using
      Carries[EN, K, T]
  ): KeyedProjection[N, S, K, V, E | EN, M] =
    // The interpreter only ever routes events of `eventType` here, which it decoded through `eventType.schema`, and
    // only ever folds for a key of this projection's tag type
    val untyped = handler.asInstanceOf[(S, Event[Any, M], Any) => S]
    KeyedProjection(name, by, initial, handlers.updated(eventType.name, Projection.Handler(eventType, untyped)))

  override def keptBy: List[TagType[?, ?]] = List(by)

  /** The tag this projection folds the events of for `key`. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  // Every key comes from a path typed by this projection's `of`, so it is a value of the tag type it is kept by
  private[grimm] def tag(key: Any): Tag = by(key.asInstanceOf[V])

  override private[grimm] def key(key: List[String]): Either[String, Any] = key match
    case List(value) =>
      JsonTextDecoder.decode(by.schema, value).toEither.leftMap(_ => s"$value isn't a value of the tag type ${by.name}")
    case _ => Left(s"The key of the projection $name is one value of ${by.name}, not ${key.size}")

  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  // A key this projection is typed by is a value of the tag type it is kept by
  override private[grimm] def printed(key: Any): List[String] = List(
    JsonTextEncoder.encode(by.schema, key.asInstanceOf[V])
  )

  /** The fold for one `key`, which steps only through the events its own query item selects. */
  override private[grimm] def folding(key: Any): Fold[M, S] =
    // A projection that handles no event type selects nothing, so nothing can change its state
    val item = NonEmptySet.fromSet(SortedSet.from(handles)).map(QueryItem(_, Set(tag(key))))
    Fold.OfProjection(this, key, item, initial)

  override private[grimm] def projections: List[Projection[?, ?, ?, M]] = List(this)

  override private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = Nil

/** A projection kept by no tag type: one state, folded from every event of the event types it consumes. A decision
  * model reads it as it is, without a key:
  * `.reads(parameters => (totals = Totals, seats = Seats.of(parameters.session)))`.
  */
final class GlobalProjection[N <: String, S, E <: String, M] private[grimm] (
    val name: N,
    val initial: S,
    private[grimm] val handlers: Map[String, Projection.Handler[S, M]]
) extends Projection[N, S, E, M],
      Read[Any, S, M]:
  /** Folds events of `eventType` with `handler`. Any event type qualifies, since no tag narrows what it selects. */
  def on[EN <: String, A, T](eventType: EventType[EN, A, T])(
      handler: (S, Event[A, M]) => S
  ): GlobalProjection[N, S, E | EN, M] =
    val untyped = GlobalProjection.untyped(handler)
    GlobalProjection(name, initial, handlers.updated(eventType.name, Projection.Handler(eventType, untyped)))

  override def keptBy: List[TagType[?, ?]] = Nil

  override private[grimm] def key(key: List[String]): Either[String, Any] =
    Either.cond(key.isEmpty, (), s"The global projection $name has no key, but was given ${key.size} values")

  override private[grimm] def printed(key: Any): List[String] = Nil

  override private[grimm] def start(root: Any): Fold[M, S] =
    // A projection that handles no event type selects nothing, so nothing can change its state
    val item = NonEmptySet.fromSet(SortedSet.from(handles)).map(QueryItem(_, Set.empty))
    Fold.OfProjection(this, (), item, initial)

  override private[grimm] def projections: List[Projection[?, ?, ?, M]] = List(this)

  override private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = Nil

  override private[grimm] def models: List[DecisionModel[?, ?, ?, M]] = Nil

object GlobalProjection:
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  // The interpreter only ever routes events of the handler's event type to it, decoded through that type's schema
  private def untyped[S, A, M](handler: (S, Event[A, M]) => S): (S, Event[Any, M], Any) => S =
    val erased = handler.asInstanceOf[(S, Event[Any, M]) => S]
    (state, event, _) => erased(state, event)

/** Proof that the event type `E` declares the tag type `K`, which its tag type names `T` include. */
@implicitNotFound("The event type ${E} doesn't declare the tag type ${K}, so no query item can name both")
sealed trait Carries[E, K, T]

object Carries:
  given [E, K, T] => (K <:< T) => Carries[E, K, T] = new Carries[E, K, T] {}
