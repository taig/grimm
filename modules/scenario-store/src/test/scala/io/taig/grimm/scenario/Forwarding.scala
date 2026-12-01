package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.NewEvent
import zio.Task

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** `backend` with every operation forwarded to it, for a test to change the one it interferes with. */
open class Forwarding(backend: Backend[Task]) extends Backend[Task]:
  override def head: Task[Position] = backend.head
  override def committedHead: Task[Position] = backend.committedHead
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
  override def checkpoint(id: ReadModel.Id) = backend.checkpoint(id)
  override def catchUp(readModel: Backend.ReadModel, from: Position, upTo: Position, maxBatch: Int) =
    backend.catchUp(readModel, from, upTo, maxBatch)
  override def fail(id: ReadModel.Id, failure: Backend.Failure) = backend.fail(id, failure)
  override def recover(id: ReadModel.Id) = backend.recover(id)
  override def rebuild(readModel: Backend.ReadModel, keys: NonEmptyList[List[String]]) =
    backend.rebuild(readModel, keys)
  override def erasure = backend.erasure
  override def registerErasure(types: Set[String]) = backend.registerErasure(types)
  override def advanceErasure(from: Position, to: Position) = backend.advanceErasure(from, to)
  override def recoverErasure = backend.recoverErasure
  override def failErasure(failure: Backend.Failure) = backend.failErasure(failure)
  override def automations = backend.automations
  override def registerAutomation(name: String) = backend.registerAutomation(name)
  override def unregisterAutomation(name: String) = backend.unregisterAutomation(name)
  override def advanceAutomation(name: String, from: Position, to: Position) =
    backend.advanceAutomation(name, from, to)
  override def failAutomation(name: String, failure: Backend.Failure) = backend.failAutomation(name, failure)
  override def recoverAutomation(name: String) = backend.recoverAutomation(name)
  override def takeRunnerLock(node: UUID, at: Instant, lease: FiniteDuration) = backend.takeRunnerLock(node, at, lease)
  override def releaseRunnerLock(node: UUID) = backend.releaseRunnerLock(node)
  override def runnerLockHolder(at: Instant) = backend.runnerLockHolder(at)
  override def replace(readModel: Backend.ReadModel) = backend.replace(readModel)
