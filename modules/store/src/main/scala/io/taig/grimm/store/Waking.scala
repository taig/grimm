package io.taig.grimm.store

import cats.effect.Temporal
import cats.syntax.all.*
import fs2.concurrent.SignallingRef

import java.time.Instant
import scala.concurrent.duration.*

/** What a runner that found nothing to do rests until, besides what wakes every runner (ADR 0067).
  *
  * @param due
  *   when the next thing falls due that the runner knows of, by the node's clock, if it knows of any
  * @param stirred
  *   ends once something changed since the runner looked that it has going on itself, if it had anything going on
  */
final private[grimm] case class Rest[F[_]](due: Option[Instant], stirred: Option[F[Unit]])

private[grimm] object Rest:
  /** The rest of a runner that only ever has something to do once something was appended. */
  def untilAppended[F[_]]: Rest[F] = Rest(due = None, stirred = None)

/** Wakes whoever rests because there was nothing to do in the store: once something was appended, by whichever process,
  * once what they wait for themselves is there, or after an hour, in case nobody heard of an append (ADR 0067).
  *
  * Whoever looks for something to do asks what was [[heard]] before they look. So an append that they came too early to
  * find wakes them as soon as they rest.
  */
final private[store] class Waking[F[_]] private (appends: SignallingRef[F, Long])(using F: Temporal[F]):
  /** Hears of appends through `node`, until that one is cut off from the store. */
  def hearing(node: Backend.Node[F]): F[Unit] = node.appended.evalMap(_ => appends.update(_ + 1)).compile.drain

  /** How often an append was heard of so far. */
  val heard: F[Long] = appends.get

  /** Rests as `rest` says, and no longer than until an append is heard of after `heard`, or for an hour. */
  def rest(rest: Rest[F], heard: Long): F[Unit] =
    Time
      .now[F]
      .flatMap: now =>
        val pause = rest.due.fold(Waking.longest): due =>
          if !due.isAfter(now) then Duration.Zero
          else if due.isAfter(now.plusNanos(Waking.longest.toNanos)) then Waking.longest
          else java.time.Duration.between(now, due).toNanos.nanoseconds
        F.race(F.sleep(pause), F.race(appends.waitUntil(_ != heard), rest.stirred.getOrElse(F.never))).void

private[store] object Waking:
  /** How long anybody rests at most. */
  val longest: FiniteDuration = 1.hour

  def apply[F[_]](using F: Temporal[F]): F[Waking[F]] = SignallingRef.of[F, Long](0).map(new Waking(_))
