package io.taig.grimm

import scala.annotation.implicitNotFound

/** A fold with a permanent literal name `N`: an initial state, one pure handler per event type it consumes (their names
  * are the union `E`), kept by the valued tag type `K` whose values are its parameter.
  */
final class Projection[N <: String, S, K <: String, V, E <: String, M] private[grimm] (
    val name: N,
    val by: TagType[K, V],
    val initial: S,
    private[grimm] val handlers: Map[String, (S, Event[Any, M]) => S]
):
  /** Folds events of `eventType` with `handler`. Compiles only if `eventType` declares the tag type this projection is
    * kept by, because otherwise the projection's query item would match less than it says.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def on[EN <: String, A, T](eventType: EventType[EN, A, T])(handler: (S, Event[A, M]) => S)(using
      Carries[EN, K, T]
  ): Projection[N, S, K, V, E | EN, M] =
    // The interpreter only ever routes events of `eventType` here, which it decoded through `eventType.schema`
    val untyped = handler.asInstanceOf[(S, Event[Any, M]) => S]
    Projection(name, by, initial, handlers.updated(eventType.name, untyped))

  /** The names of the event types this projection consumes. */
  def handles: Set[String] = handlers.keySet

  /** This projection for the parameter at `path`, as a decision model reads it. The parameter's tag type is the one
    * this projection is kept by.
    */
  def of[R](path: Path[R, Parameter[K, V]]): Read[R, S, M] =
    Read.OfProjection(this, path.names, root => by(path.read(root).value))

  private[grimm] def fold(state: S, event: Event[Any, M]): S =
    handlers.get(event.eventType).fold(state)(_(state, event))

/** Proof that the event type `E` declares the tag type `K`, which its tag type names `T` include. */
@implicitNotFound("The event type ${E} doesn't declare the tag type ${K}, so no query item can name both")
sealed trait Carries[E, K, T]

object Carries:
  given [E, K, T] => (K <:< T) => Carries[E, K, T] = new Carries[E, K, T] {}
