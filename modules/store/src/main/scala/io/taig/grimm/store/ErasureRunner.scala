package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Concurrent
import cats.syntax.all.*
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
  * @param commits
  *   what the store commits to `backend`, which rebuilds the rows and reads the committed head
  * @param erasing
  *   the subjects each erasure event type erases, by the event type's name
  */
final private[grimm] class ErasureRunner[F[_]](
    backend: Backend[F],
    commits: Commits[F],
    keys: KeyStore[F],
    erasing: Map[String, Set[String]],
    readModels: List[Backend.ReadModel]
)(using F: Concurrent[F]):

  /** The runner's identity: the fingerprint of what it erases. */
  val id: RunnerId.Erasure = ErasureRunner.id(erasing)

  /** The erasure events, if the event model has an erasure event type. */
  private val erasures: Option[Query] =
    NonEmptySet.fromSet(erasing.keySet.to(scala.collection.immutable.SortedSet)).map(types => query(types, Set.empty))

  /** Every event type a read model handles: those whose events may have left a subject's values in a row. */
  private val handled: Option[NonEmptySet[String]] =
    NonEmptySet.fromSet(readModels.flatMap(_.handles).to(scala.collection.immutable.SortedSet))

  /** The runner's registration, which acquiring the store made. */
  private val registration: F[Backend.Registration] = Registry.registration(backend, id)

  /** The runner's checkpoint. */
  val checkpoint: F[Position] = registration.map(_.checkpoint)

  /** One step towards the head: erases the next erasure event after the checkpoint, or moves the checkpoint to the head
    * if there is none. True if the checkpoint is at the head, so there is nothing to do for now. A step that finds the
    * checkpoint moved by another node isn't idle: the next one goes on from there.
    */
  val step: F[Boolean] =
    for
      head <- backend.head
      registration <- registration
      idle <-
        if registration.checkpoint >= head then F.pure(true)
        else
          next(registration.checkpoint, head).flatMap:
            case Some(event) =>
              val erased = erase(event).adaptError:
                // The event isn't to blame
                case replaced: Defect.Replaced => replaced
                case error                     => ErasureRunner.Failed(event.position, error)
              erased *>
                Registry.advance(id, registration, event.position).on(backend).map(_ && event.position >= head)
            case None => Registry.advance(id, registration, head).on(backend)
    yield idle

  /** Steps until the runner is at the head, as a test does before it observes what the store answers. */
  val settle: F[Unit] = step.flatMap(idle => if idle then F.unit else settle)

  /** Where a step failed with `error`: at the erasure event it was erasing, or at the checkpoint if no event is to
    * blame.
    */
  def failedAt(error: Throwable): F[Position] =
    error match
      case ErasureRunner.Failed(position, _) => F.pure(position)
      case _                                 => checkpoint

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
        // Inside a transaction, which a takeover waits for and a replaced version is refused, as the keys are kept
        // apart from the store and a destroyed one is gone for good
        backend.transaction(_ => subjects.traverse_(keys.destroy)) *>
          commits.committedHead.flatMap: head =>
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
                      .traverse_(commits.rebuild(readModel, _))

  private def query(types: NonEmptySet[String], tags: Set[Tag]): Query =
    Query.Items(NonEmptyList.one(QueryItem(types, tags)))

private[grimm] object ErasureRunner:
  /** The identity of the erasure runner that erases with `erasing`: the fingerprint of every erasure event type with
    * the tag types it erases, so declaring it to erase anything else makes another erasure runner (ADR 0031).
    */
  def id(erasing: Map[String, Set[String]]): RunnerId.Erasure = RunnerId.Erasure(Fingerprint.erasure(erasing))

  /** Erasing the erasure event at `position` failed with `cause`. */
  final case class Failed(position: Position, cause: Throwable) extends RuntimeException(cause)
