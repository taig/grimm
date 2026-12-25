package io.taig.grimm.scenario

import io.taig.grimm.store.Backend
import zio.Task

/** `backend`, running `before` right before each of its appending transactions opens: another writer's append that
  * lands at the latest point it can, or a count of the appending transactions. That point is between a command's read
  * and its own append, but for the command's last attempt, which opens the transaction before it reads. Every append
  * opens one, but so do reading the committed head and folding a rebuild's tail.
  */
open class BeforeAppend(backend: Backend[Task], before: Task[Unit]) extends Forwarding(backend):
  override def appending[A](body: Backend.Appending[Task] => Task[A]) = before *> backend.appending(body)
