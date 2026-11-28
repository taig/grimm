package io.taig.grimm

import scala.annotation.implicitNotFound
import scala.annotation.targetName

/** A fold with a permanent literal name `N`: an initial state, one pure handler per event type it consumes (their names
  * are the union `E`), kept by the valued tag type `K` whose values are its parameter.
  */
final class Projection[N <: String, S, K <: String, V, E <: String, M] private[grimm] (
    val name: N,
    val by: TagType[K, V],
    val initial: S,
    private[grimm] val handlers: Map[String, (S, Event[Any, M], Any) => S]
):
  /** Folds events of `eventType` with `handler`. Compiles only if `eventType` declares the tag type this projection is
    * kept by, because otherwise the projection's query item would match less than it says.
    */
  def on[EN <: String, A, T](eventType: EventType[EN, A, T])(handler: (S, Event[A, M]) => S)(using
      Carries[EN, K, T]
  ): Projection[N, S, K, V, E | EN, M] = on(eventType)((state, event, _) => handler(state, event))

  /** Folds events of `eventType` with `handler`, which also receives the key it folds for: the value of the kept-by tag
    * type. An event that carries several such values is folded once for each of them.
    */
  @targetName("onKeyed")
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def on[EN <: String, A, T](eventType: EventType[EN, A, T])(handler: (S, Event[A, M], V) => S)(using
      Carries[EN, K, T]
  ): Projection[N, S, K, V, E | EN, M] =
    // The interpreter only ever routes events of `eventType` here, which it decoded through `eventType.schema`, and
    // only ever folds for a key of this projection's tag type
    val untyped = handler.asInstanceOf[(S, Event[Any, M], Any) => S]
    Projection(name, by, initial, handlers.updated(eventType.name, untyped))

  /** The names of the event types this projection consumes. */
  def handles: Set[String] = handlers.keySet

  /** This projection for the parameter at `path`, as a decision model reads it. The parameter's tag type is the one
    * this projection is kept by.
    */
  def of[R](path: Path[R, Parameter[K, V]]): Read[R, S, M] =
    Read.OfProjection(this, path.names, root => path.read(root).value)

  /** This projection for the value at `path`, as a model declared inline reads it from the command's input. */
  @targetName("ofValue")
  def of[R](path: Path[R, V]): Read[R, S, M] = Read.OfProjection(this, path.names, path.read)

  /** The tag this projection folds the events of for `key`. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  // Every key comes from a path typed by this projection's `of`, so it is a value of the tag type it is kept by
  private[grimm] def tag(key: Any): Tag = by(key.asInstanceOf[V])

  private[grimm] def fold(state: S, event: Event[Any, M], key: Any): S =
    handlers.get(event.eventType).fold(state)(_(state, event, key))

/** Proof that the event type `E` declares the tag type `K`, which its tag type names `T` include. */
@implicitNotFound("The event type ${E} doesn't declare the tag type ${K}, so no query item can name both")
sealed trait Carries[E, K, T]

object Carries:
  given [E, K, T] => (K <:< T) => Carries[E, K, T] = new Carries[E, K, T] {}
