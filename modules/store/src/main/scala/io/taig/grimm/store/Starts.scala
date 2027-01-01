package io.taig.grimm.store

import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The tries that the runner `runner` began on the node `node` and that haven't ended yet, for as long as it runs there
  * (ADR 0070).
  *
  * The entry of what is tried says so from the moment the try begins until it ends, whatever it ends in. So an entry
  * that still says so of a node that is gone tells of a crash, which is how whoever runs the runner next finds out.
  *
  * @param open
  *   what is being tried, by its key. It is kept here before it is written, so it never misses one that was written
  */
final private[store] class Starts[F[_]] private (
    backend: Backend[F],
    runner: RunnerId,
    node: UUID,
    open: Ref[F, Map[Backend.Entry.Key, Starts.Started]]
)(using F: Async[F]):
  import Starts.*

  /** Begins in `transaction` to try, `at` a time, what has the entry `entry` from then on, in place of the one that was
    * `found` of it, if there was any. None if another node changed that meanwhile. None as well, and what was `found`
    * stays, if what is tried isn't there anymore, which `there` says. It is asked only once the entry is written, so
    * nobody else who begins to try it does so until the transaction ends, and whoever was done with it before is seen.
    */
  def begin[A](
      transaction: Backend.Transaction[F],
      found: Option[Backend.Entry],
      entry: Backend.Entry,
      at: Instant
  )(there: F[Option[A]]): F[Option[(Started, A)]] =
    val started = Started(entry.copy(start = None), Backend.Entry.Start(node, at))
    val writing = found.fold(transaction.writeEntry(runner, started.noted))(
      transaction.swapEntry(runner, _, Some(started.noted))
    )
    val begun = writing.flatMap:
      case false => F.pure(None)
      case true  => there.flatTap(there => transaction.swapEntry(runner, started.noted, found).whenA(there.isEmpty))
    keep(started) *> begun.flatTap(begun => forget(started).whenA(begun.isEmpty)).map(_.tupleLeft(started))

  /** What became of the last try of what has the entry `entry`, as far as anybody can tell. */
  def last(entry: Backend.Entry): F[Last] = entry.start.filter(_.node != node) match
    case None        => F.pure(Last.Over)
    case Some(start) =>
      backend.runnerLockHolder.map: holder =>
        if holder.contains(start.node) then Last.Running else Last.Crashed(Started(entry.copy(start = None), start))

  /** Ends what was `started` in a failure, which leaves the entry `next`, or none if it is given up. False if another
    * node changed the entry meanwhile, which then stays as it is.
    */
  def fail(started: Started, next: Option[Backend.Entry]): F[Boolean] =
    backend.transaction(_.swapEntry(runner, started.noted, next)) <* forget(started)

  /** Ends what was `started` as if it had never begun. */
  def takeBack(started: Started): F[Unit] = fail(started, started.before).void

  /** Ends what was `started` with nothing left to do, whatever another node made of its entry meanwhile. What another
    * node took of a row after that changed is another piece of work, and keeps its entry.
    */
  def done(started: Started): F[Unit] =
    backend.transaction(_.deleteEntry(runner, started.entry.taken)) *> forget(started)

  /** Takes back whatever is still open, in one transaction, for [[patience]] at most. What can't be taken back stays as
    * if the node had crashed.
    */
  private val takeBackAll: F[Unit] =
    open.get.flatMap: open =>
      val takingBack = backend.transaction: transaction =>
        open.values.toList.traverse_(started => transaction.swapEntry(runner, started.noted, started.before))
      F.timeoutAndForget(takingBack, patience).voidError.whenA(open.nonEmpty)

  private def keep(started: Started): F[Unit] = open.update(_.updated(started.entry.key, started))

  private def forget(started: Started): F[Unit] = open.update(_.removed(started.entry.key))

private[store] object Starts:
  /** A try that began: its `start`, and the `entry` of what is tried without it. */
  final case class Started(entry: Backend.Entry, start: Backend.Entry.Start):
    /** The entry for as long as the try runs. */
    val noted: Backend.Entry = entry.copy(start = Some(start))

    /** The entry there is if the try never began. An event stays taken. A row that never failed is open as its read
      * model says, and needs none.
      */
    val before: Option[Backend.Entry] = entry.taken match
      case Backend.Entry.Taken.Row(_, _) if entry.failure.isEmpty => None
      case _                                                      => Some(entry)

    /** When the first try began that failed, or this one, if none did before. */
    val since: Instant = entry.failure.fold(start.at)(_.since)

    /** How often it failed if this try fails, too. */
    val failures: Int = entry.failure.fold(1)(_.times + 1)

  /** What became of the last try of something that has an entry. */
  enum Last:
    /** It ended, or this node cut it off and couldn't write that, so nothing keeps it from being tried again. */
    case Over

    /** It may still run, on the node that runs the runners. */
    case Running

    /** The node died with it. Any node that doesn't run the runners counts as dead, as nothing tells it from one. */
    case Crashed(started: Started)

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
