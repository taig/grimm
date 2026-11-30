package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Concurrent
import cats.syntax.all.*
import io.taig.grimm.EventModel
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.ReadModel
import io.taig.grimm.Tag

/** The erasure runner: for each erasure event, in order, it destroys the key of every subject the event erases, then
  * rebuilds every read model row that held one of their values, then moves its checkpoint past the event (ADR 0014). No
  * projection handles erasure: a row folded again from the start, once the key is gone, holds the subject's values
  * shredded, and whatever it derived from them is gone with them.
  *
  * The rows it rebuilds are, for each event tagged with a subject it erases and each read model that handles its type,
  * the row the event routes to. Destroying a key and rebuilding a row are both idempotent, so the runner is at least
  * once: a step that fails, or a node that loses the runner lock in the middle of one, erases the event again.
  *
  * @param erasing
  *   the subjects each erasure event type erases, by the event type's name
  */
final private[grimm] class ErasureRunner[F[_]](
    backend: Backend[F],
    keys: KeyStore[F],
    erasing: Map[String, Set[String]],
    readModels: List[Backend.ReadModel]
)(using F: Concurrent[F]):
  /** The erasure event types, which the runner is registered for. */
  val types: Set[String] = erasing.keySet

  /** The erasure events, if the event model has an erasure event type. */
  private val erasures: Option[Query] =
    NonEmptySet.fromSet(types.to(scala.collection.immutable.SortedSet)).map(types => query(types, Set.empty))

  /** Every event type a read model handles: those whose events may have left a subject's values in a row. */
  private val handled: Option[NonEmptySet[String]] =
    NonEmptySet.fromSet(readModels.flatMap(_.handles).to(scala.collection.immutable.SortedSet))

  /** Registers the runner for its erasure event types, starting over from the start if they changed. */
  def register: F[Unit] = backend.registerErasure(types)

  /** The runner's checkpoint, which [[register]] created. */
  def checkpoint: F[Position] =
    backend.erasure.flatMap(_.map(_.checkpoint).liftTo[F](IllegalStateException("The erasure runner isn't registered")))

  /** One step towards the head: erases the next erasure event after the checkpoint, or moves the checkpoint to the head
    * if there is none. True if the checkpoint is at the head, so there is nothing to do for now. A step that finds the
    * checkpoint moved by another node isn't idle: the next one goes on from there.
    */
  def step: F[Boolean] =
    for
      head <- backend.head
      from <- checkpoint
      idle <-
        if from >= head then F.pure(true)
        else
          next(from, head).flatMap:
            case Some(event) =>
              erase(event).adaptError(ErasureRunner.Failed(event.position, _)) *>
                backend.advanceErasure(from, event.position).map(_ && event.position >= head)
            case None => backend.advanceErasure(from, head)
    yield idle

  /** Steps until the runner is at the head, as a test does before it observes what the store answers. */
  def settle: F[Unit] = step.flatMap(idle => if idle then F.unit else settle)

  /** Records `error` through [[Backend.failErasure]]: at the erasure event a step failed at, or at the checkpoint if no
    * event is to blame. A failure to record it is left for the next one.
    */
  def fail(error: Throwable): F[Unit] =
    val failure = error match
      case ErasureRunner.Failed(position, cause) => F.pure(Backend.Failure(position, cause.getClass.getName))
      case _                                     => checkpoint.map(Backend.Failure(_, error.getClass.getName))
    failure.flatMap(backend.failErasure).voidError

  /** The first erasure event after `from`, up to `upTo`. */
  private def next(from: Position, upTo: Position): F[Option[StoredEvent]] =
    erasures.flatTraverse(backend.read(_, from, upTo).head.compile.last)

  /** Destroys the key of every subject `event` erases, then rebuilds the rows that held their values. The rows are
    * found up to the head once every append that may have revealed a value with one of those keys has committed: every
    * later append reveals them shredded.
    */
  private def erase(event: StoredEvent): F[Unit] =
    val subjects = erasing.get(event.eventType).fold(Nil)(erased => event.tags.filter(tag => erased(tag.tagType)))
    NonEmptyList
      .fromList(subjects.distinct)
      .traverse_ : subjects =>
        subjects.traverse_(keys.destroy) *>
          backend.committedHead.flatMap: head =>
            handled.traverse_ : handled =>
              backend
                .read(Query.Items(subjects.map(subject => QueryItem(handled, Set(subject)))), Position.start, head)
                .compile
                .fold(Map.empty[ReadModel.Id, Set[List[String]]]): (affected, event) =>
                  readModels.foldLeft(affected): (affected, readModel) =>
                    affected.updatedWith(readModel.id)(keys => Some(keys.orEmpty ++ readModel.routes(event)))
                .flatMap: affected =>
                  readModels.traverse_ : readModel =>
                    affected
                      .get(readModel.id)
                      .flatMap(keys => NonEmptyList.fromList(keys.toList))
                      .traverse_(backend.rebuild(readModel, _))

  private def query(types: NonEmptySet[String], tags: Set[Tag]): Query =
    Query.Items(NonEmptyList.one(QueryItem(types, tags)))

private[grimm] object ErasureRunner:
  /** The subjects each erasure event type of `model` erases, by the event type's name. */
  def erasing(model: EventModel[?, ?, ?, ?, ?, ?]): Map[String, Set[String]] =
    model.events.types
      .filter(_.erasing.nonEmpty)
      .map(eventType => (eventType.name: String) -> eventType.erasing.toSet)
      .toMap

  /** Erasing the erasure event at `position` failed with `cause`. */
  final case class Failed(position: Position, cause: Throwable) extends RuntimeException(cause)
