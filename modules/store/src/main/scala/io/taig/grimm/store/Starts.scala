package io.taig.grimm.store

import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The tries that the runner `runner` began on the node `node` and that haven't ended yet, for as long as it runs there
  * (ADR 0070). It knows what is tried by its entry alone, so it serves whatever a runner tries.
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

  /** Begins to try for the first time, `at` a time, what the runner takes in `transaction`, and writes its `entry`.
    * None if it has an entry already, so another node took it.
    */
  def take(transaction: Backend.Transaction[F], entry: Backend.Entry, at: Instant): F[Option[Started]] =
    write(transaction, found = None, Started(entry, Backend.Entry.Start(node, at)))(there = F.pure(Some(())))
      .map(_.map((started, _) => started))

  /** Begins to try again, `at` a time, what has the entry `entry`, as [[begin]] does. */
  def retry(entry: Backend.Entry, at: Instant): F[Beginning[Unit]] =
    begin(found = Some(entry), entry, at)(there = _ => F.pure(Some(())))

  /** Begins to try, `at` a time, what has the entry `entry` from then on, unless the last try of it still runs on
    * another node or crashed there. One that this node began is over: it was cut off, and this node couldn't write
    * that.
    *
    * The entry that was `found` of it, if there was any, may be of a row as it was before, at another position. That
    * one says nothing of the row as it is by now, but that the row may still be worked on. So nothing of it is kept,
    * and a crash that it tells of isn't counted.
    *
    * @param there
    *   what is tried, or none if it isn't there anymore. It is asked only once the entry is written, so nobody else who
    *   begins to try it does so until the transaction ends, and whoever was done with it before is seen
    */
  def begin[A](found: Option[Backend.Entry], entry: Backend.Entry, at: Instant)(
      there: Backend.Transaction[F] => F[Option[A]]
  ): F[Beginning[A]] =
    val counting = found.filter(_.taken == entry.taken)
    val before = counting.getOrElse(entry).copy(start = None)
    found
      .existsM(running)
      .flatMap: running =>
        counting.flatMap(elsewhere) match
          case _ if running => F.pure(Beginning.Running)
          case Some(start)  => F.pure(Beginning.Crashed(Started(before, start)))
          case None         =>
            backend
              .transaction: transaction =>
                write(transaction, found, Started(before, Backend.Entry.Start(node, at)))(there(transaction))
              .map(_.fold(Beginning.Changed)(Beginning.Begun(_, _)))

  /** Whether what has the entry `entry` may still be tried on another node, which is the one that runs the runners. */
  def running(entry: Backend.Entry): F[Boolean] =
    elsewhere(entry).existsM(start => backend.runnerLockHolder.map(_.contains(start.node)))

  /** The start of the try that `entry` says runs, if that isn't on this node. */
  private def elsewhere(entry: Backend.Entry): Option[Backend.Entry.Start] = entry.start.filter(_.node != node)

  /** Writes in `transaction` that `started` runs, in place of the entry that was `found`, if there was any. None, and
    * what was `found` stays, if another node changed that meanwhile, or if nothing is `there` to try by then.
    */
  private def write[A](transaction: Backend.Transaction[F], found: Option[Backend.Entry], started: Started)(
      there: F[Option[A]]
  ): F[Option[(Started, A)]] =
    val writing = found.fold(transaction.writeEntry(runner, started.noted))(
      transaction.swapEntry(runner, _, Some(started.noted))
    )
    val written = writing.flatMap:
      case false => F.pure(None)
      case true  => there.flatTap(there => transaction.swapEntry(runner, started.noted, found).whenA(there.isEmpty))
    keep(started) *> written.flatTap(written => forget(started).whenA(written.isEmpty)).map(_.tupleLeft(started))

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

  /** What comes of beginning to try something, an `A`. */
  enum Beginning[+A]:
    /** The try began, and this is `what` there is to try. */
    case Begun(started: Started, what: A)

    /** The last try was `started` on a node that died with it, and is to be ended as a failure before there is another
      * one. Every node that doesn't run the runners counts as dead, as nothing tells it from one that is.
      */
    case Crashed(started: Started) extends Beginning[Nothing]

    /** The last try may still run, on the node that runs the runners. */
    case Running extends Beginning[Nothing]

    /** Another node changed the entry since it was read, or is done with it, or there is nothing to try anymore. */
    case Changed extends Beginning[Nothing]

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
