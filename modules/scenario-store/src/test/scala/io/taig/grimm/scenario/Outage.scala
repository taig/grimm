package io.taig.grimm.scenario

import io.taig.grimm.Position
import io.taig.grimm.ReadModel
import io.taig.grimm.store.Backend
import zio.Task
import zio.ZIO

import java.util.concurrent.atomic.AtomicReference

/** `backend`, whose reads of the head and of checkpoints, the erasure runner's and the registry included, fail while
  * `down` names them, as they do while the database can't be reached.
  */
final class Outage(backend: Backend[Task], down: AtomicReference[Set[Outage.Read]]) extends Forwarding(backend):
  private def unless[A](read: Outage.Read)(task: Task[A]): Task[A] =
    ZIO.suspendSucceed(if down.get.contains(read) then ZIO.fail(IllegalStateException(s"$read is down")) else task)

  override def head: Task[Position] = unless(Outage.Read.Head)(backend.head)
  override def committedHead: Task[Position] = unless(Outage.Read.Head)(backend.committedHead)
  override def checkpoint(id: ReadModel.Id) = unless(Outage.Read.Checkpoint)(backend.checkpoint(id))
  override def erasure = unless(Outage.Read.Checkpoint)(backend.erasure)
  override def registry = unless(Outage.Read.Checkpoint)(backend.registry)

object Outage:
  /** A read an outage can fail. */
  enum Read:
    case Head, Checkpoint
