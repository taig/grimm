package io.taig.grimm.store

import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The tries that the runner `runner` began on the node `node` and that haven't ended yet, for as long as it runs there
  * (ADR 0070). It knows what is tried by the key of its entry alone, so it serves whatever a runner tries.
  *
  * The entry says that a try runs, and where, from the moment it begins until it ends, whatever it ends in. So if the
  * node is gone and the entry still says so, the try crashed, and whoever tries it next finds that out.
  *
  * @param open
  *   what is being tried, by its key. It is kept here before it is written, so this misses nothing that was written
  */
final private[store] class Starts[F[_]] private (
    backend: Backend[F],
    runner: RunnerId,
    node: UUID,
    open: Ref[F, Map[Backend.Entry.Key, Starts.Started]]
)(using F: Async[F]):
  import Starts.*

  /** Begins to try for the first time, `at` a time, what the runner takes in `transaction`, and writes its `entry`. */
  def take(transaction: Backend.Transaction[F], entry: Backend.Entry, at: Instant): F[Started] =
    val started = Started(entry, Backend.Entry.Start(node, at))
    keep(started) *> transaction.writeEntry(runner, started.noted).as(started)

  /** Begins to try again, `at` a time, what has the entry `entry`, unless the last try of it still runs on another node
    * or crashed there. One that this node began is over: it was cut off, and this node couldn't write that.
    */
  def retry(entry: Backend.Entry, at: Instant): F[Retry] =
    val before = entry.copy(start = None)
    entry.start.filter(_.node != node) match
      case Some(start) =>
        backend.runnerLockHolder.map: holder =>
          if holder.contains(start.node) then Retry.Running else Retry.Crashed(Started(before, start))
      case None =>
        val started = Started(before, Backend.Entry.Start(node, at))
        keep(started) *>
          backend
            .transaction(_.swapEntry(runner, entry, Some(started.noted)))
            .ifM(F.pure(Retry.Begun(started)), forget(started).as(Retry.Changed))

  /** Ends what was `started` in a failure, which leaves the entry `next`, or none if it is given up. False if another
    * node changed the entry meanwhile, which then stays as it is.
    */
  def fail(started: Started, next: Option[Backend.Entry]): F[Boolean] =
    backend.transaction(_.swapEntry(runner, started.noted, next)) <* forget(started)

  /** Ends what was `started` as if it had never begun. */
  def takeBack(started: Started): F[Unit] = fail(started, Some(started.entry)).void

  /** Ends what was `started` with nothing left to do, whatever another node made of its entry meanwhile. */
  def done(started: Started): F[Unit] =
    backend.transaction(_.deleteEntry(runner, started.entry.key)) *> forget(started)

  /** Takes back whatever is still open, in one transaction, for [[patience]] at most. What can't be taken back stays as
    * if the node had crashed.
    */
  private val takeBackAll: F[Unit] =
    open.get.flatMap: open =>
      val takingBack = backend.transaction: transaction =>
        open.values.toList.traverse_(started => transaction.swapEntry(runner, started.noted, Some(started.entry)))
      F.timeoutAndForget(takingBack, patience).voidError.whenA(open.nonEmpty)

  private def keep(started: Started): F[Unit] = open.update(_.updated(started.entry.key, started))

  private def forget(started: Started): F[Unit] = open.update(_.removed(started.entry.key))

private[store] object Starts:
  /** A try that began: its `start`, and the `entry` as it was before, which has none. */
  final case class Started(entry: Backend.Entry, start: Backend.Entry.Start):
    /** The entry for as long as the try runs. */
    val noted: Backend.Entry = entry.copy(start = Some(start))

    /** When the first try began that failed, or this one, if none did before. */
    val since: Instant = entry.failure.fold(start.at)(_.since)

    /** How often it failed if this try fails, too. */
    val failures: Int = entry.failure.fold(1)(_.times + 1)

  /** What comes of trying something again that has an entry. */
  enum Retry:
    /** The try began. */
    case Begun(started: Started)

    /** The last try was `started` on a node that died with it, and is to be ended as a failure before there is another
      * one. Every node that doesn't run the runners counts as dead, as nothing tells it from one that is.
      */
    case Crashed(started: Started)

    /** The last try may still run, on the node that runs the runners. */
    case Running

    /** Another node changed the entry since it was read, or is done with it. */
    case Changed

  /** For how long a node that stops its runners tries to take back what it cut off. The store answers that within
    * milliseconds, or the connection to it is gone, and then the process is to end all the same.
    */
  private val patience: FiniteDuration = 3.seconds

  /** The tries of `runner` on the node `node`, for as long as it runs there. Release it once nothing runs anymore:
    * whatever hasn't ended by then was cut off, which is no try, so this takes it back.
    */
  def apply[F[_]](backend: Backend[F], runner: RunnerId, node: UUID)(using F: Async[F]): Resource[F, Starts[F]] =
    Resource.make(
      Ref.of[F, Map[Backend.Entry.Key, Started]](Map.empty).map(new Starts(backend, runner, node, _))
    )(_.takeBackAll)
