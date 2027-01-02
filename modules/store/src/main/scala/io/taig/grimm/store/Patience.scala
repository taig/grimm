package io.taig.grimm.store

import cats.effect.Resource
import cats.effect.Temporal
import cats.effect.syntax.all.*
import cats.syntax.all.*

import scala.concurrent.duration.*

/** How long a node waits for the store as it stops, or as it gives way to another node (ADR 0070). A backend may not be
  * able to take back what it asked the store, such as a statement that was sent, and a store that is gone never
  * answers. What isn't done in time is left behind: it goes on by itself once the store answers, or the connection
  * turns out to be lost, and nobody waits for it.
  */
private[grimm] object Patience:
  /** The store answers within milliseconds, or is out of reach, and then the process is to end all the same. */
  val limit: FiniteDuration = 3.seconds

  /** Does `ending`, and waits for it for [[limit]] at most. */
  def awaiting[F[_]](ending: F[Unit])(using F: Temporal[F]): F[Unit] =
    F.uncancelable: _ =>
      F.start(ending)
        .flatMap(ending => F.race(ending.join, F.sleep(limit)))
        .flatMap(_.fold(_.embed(onCancel = F.unit), F.pure))

  /** `running`. To cancel this cancels it, and waits for it to end for [[limit]] at most. */
  def canceling[F[_], A](running: F[A])(using F: Temporal[F]): F[A] =
    F.uncancelable: poll =>
      F.start(running)
        .flatMap: running =>
          poll(running.join).onCancel(awaiting(running.cancel)).flatMap(_.embedNever)

  /** `resource`. To release this releases it, and waits for that for [[limit]] at most. */
  def releasing[F[_], A](resource: Resource[F, A])(using F: Temporal[F]): Resource[F, A] =
    Resource.makeFull[F, (A, F[Unit])](poll => poll(resource.allocated))((_, release) => awaiting(release)).map(_._1)
