package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
import zio.Task

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** `backend` with every operation forwarded to it, for a test to change the one it interferes with. */
open class Forwarding(backend: Backend[Task]) extends Backend[Task]:
  override def head: Task[Position] = backend.head
  override def committedHead: Task[Position] = backend.committedHead
  override def transaction[A](body: Backend.Transaction[Task] => Task[A]) = backend.transaction(body)
  override def appending[A](body: Backend.Appending[Task] => Task[A]) = backend.appending(body)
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
  override def catchUp(readModel: Backend.ReadModel, from: Position, upTo: Position, maxBatch: Int) =
    backend.catchUp(readModel, from, upTo, maxBatch)
  override def rebuild(readModel: Backend.ReadModel, keys: NonEmptyList[List[String]]) =
    backend.rebuild(readModel, keys)
  override def registry = backend.registry
  override def swap(id: RunnerId, from: Option[Position], next: Option[Backend.Registration]) =
    backend.swap(id, from, next)
  override def takeRunnerLock(node: UUID, at: Instant, lease: FiniteDuration) = backend.takeRunnerLock(node, at, lease)
  override def releaseRunnerLock(node: UUID) = backend.releaseRunnerLock(node)
  override def runnerLockHolder(at: Instant) = backend.runnerLockHolder(at)
  override def replace(readModel: Backend.ReadModel) = backend.replace(readModel)

object Forwarding:
  /** `transaction` with every operation forwarded to it, for a test to change the one it observes. */
  open class Appending(transaction: Backend.Appending[Task]) extends Backend.Appending[Task]:
    override def head: Task[Position] = transaction.head
    override def events(query: Query, after: Position, upTo: Position, limit: Option[Int]) =
      transaction.events(query, after, upTo, limit)
    override def insert(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]) =
      transaction.insert(events, condition)
    override def rows(readModel: Backend.ReadModel, keys: List[List[String]]) = transaction.rows(readModel, keys)
    override def write(readModel: Backend.ReadModel, rows: List[Backend.Folded], overwrite: Boolean) =
      transaction.write(readModel, rows, overwrite)
    override def advance(readModel: Backend.ReadModel, to: Position) = transaction.advance(readModel, to)
    override def move(readModel: Backend.ReadModel, from: Position, to: Position) =
      transaction.move(readModel, from, to)
