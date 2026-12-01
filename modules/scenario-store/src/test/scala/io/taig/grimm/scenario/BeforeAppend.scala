package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.NewEvent
import zio.Task

/** `backend`, running `before` right before each of its appends: another writer's append that lands between a command's
  * read and its own, or a count of the appends.
  */
open class BeforeAppend(backend: Backend[Task], before: Task[Unit]) extends Forwarding(backend):
  override def append(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]) =
    before *> backend.append(events, condition)
