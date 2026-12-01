package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.NewEvent
import zio.Task
import zio.ZIO

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.FiniteDuration

/** `backend`, whose reads of the head and of checkpoints, the erasure runner's included, fail while `down` names them,
  * as they do while the database can't be reached.
  */
final class Outage(backend: Backend[Task], down: AtomicReference[Set[Outage.Read]]) extends Backend[Task]:
  private def unless[A](read: Outage.Read)(task: Task[A]): Task[A] =
    ZIO.suspendSucceed(if down.get.contains(read) then ZIO.fail(IllegalStateException(s"$read is down")) else task)

  override def head: Task[Position] = unless(Outage.Read.Head)(backend.head)
  override def committedHead: Task[Position] = unless(Outage.Read.Head)(backend.committedHead)
  override def read(query: Query, after: Position, upTo: Position) = backend.read(query, after, upTo)
  override def append(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]) =
    backend.append(events, condition)
  override def get(id: ReadModel.Id, key: List[String]) = backend.get(id, key)
  override def lookup(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[io.circe.Json],
      after: Option[Backend.After],
      limit: Option[Int]
  ) = backend.lookup(id, lookup, arguments, after, limit)
  override def versions = backend.versions
  override def register(readModel: Backend.ReadModel) = backend.register(readModel)
  override def checkpoint(id: ReadModel.Id) = unless(Outage.Read.Checkpoint)(backend.checkpoint(id))
  override def catchUp(readModel: Backend.ReadModel, from: Position, upTo: Position, maxBatch: Int) =
    backend.catchUp(readModel, from, upTo, maxBatch)
  override def fail(id: ReadModel.Id, failure: Backend.Failure) = backend.fail(id, failure)
  override def recover(id: ReadModel.Id) = backend.recover(id)
  override def rebuild(readModel: Backend.ReadModel, keys: NonEmptyList[List[String]]) =
    backend.rebuild(readModel, keys)
  override def erasure = unless(Outage.Read.Checkpoint)(backend.erasure)
  override def registerErasure(types: Set[String]) = backend.registerErasure(types)
  override def advanceErasure(from: Position, to: Position) = backend.advanceErasure(from, to)
  override def recoverErasure = backend.recoverErasure
  override def failErasure(failure: Backend.Failure) = backend.failErasure(failure)
  override def takeRunnerLock(node: UUID, lease: FiniteDuration) = backend.takeRunnerLock(node, lease)
  override def releaseRunnerLock(node: UUID) = backend.releaseRunnerLock(node)
  override def runnerLockHolder = backend.runnerLockHolder
  override def replace(readModel: Backend.ReadModel) = backend.replace(readModel)

object Outage:
  /** A read an outage can fail. */
  enum Read:
    case Head, Checkpoint
