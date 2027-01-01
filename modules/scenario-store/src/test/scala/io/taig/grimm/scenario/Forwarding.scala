package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect.Resource
import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Tagging
import io.taig.grimm.store.TenureNumber
import zio.Task

import java.time.Instant
import java.util.UUID

/** `backend` with every operation forwarded to it, for a test to change the one it interferes with. */
open class Forwarding(backend: Backend[Task]) extends Backend[Task]:
  override def head: Task[Position] = backend.head
  override def transaction[A](body: Backend.Transaction[Task] => Task[A]) = backend.transaction(body)
  override def appending[A](body: Backend.Appending[Task] => Task[A]) = backend.appending(body)
  override def takingOver[A](body: Backend.TakingOver[Task] => Task[A]) = backend.takingOver(body)
  override def node(id: UUID, version: Fingerprint): Resource[Task, Backend.Node[Task]] = backend.node(id, version)
  override def idle: Task[Unit] = backend.idle
  override def occupied(tenure: TenureNumber): Task[Boolean] = backend.occupied(tenure)
  override def vacated(tenure: TenureNumber): Task[Unit] = backend.vacated(tenure)
  override def format: Int = backend.format
  override def outdated: Task[Boolean] = backend.outdated
  override def tenure: Task[Option[Backend.Tenure]] = backend.tenure
  override def read(query: Query, after: Position, upTo: Position) = backend.read(query, after, upTo)
  override def rows(id: ReadModel.Id, keys: List[List[String]]) = backend.rows(id, keys)
  override def lookup(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Option[io.circe.Json]],
      after: Option[Backend.After],
      limit: Option[Int]
  ) = backend.lookup(id, lookup, arguments, after, limit)
  override def attempts(runner: RunnerId, limit: Int) = backend.attempts(runner, limit)
  override def startable(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Option[io.circe.Json]],
      runner: RunnerId,
      at: Instant,
      limit: Int
  ) = backend.startable(id, lookup, arguments, runner, at, limit)
  override def count(id: ReadModel.Id, lookup: String, arguments: List[List[Option[io.circe.Json]]]) =
    backend.count(id, lookup, arguments)
  override def keys(id: ReadModel.Id, lookup: String, arguments: List[Option[io.circe.Json]]) =
    backend.keys(id, lookup, arguments)
  override def countPer(id: ReadModel.Id, lookup: String, arguments: List[Option[io.circe.Json]]) =
    backend.countPer(id, lookup, arguments)
  override def backlog(id: ReadModel.Id, lookup: String, arguments: List[Option[io.circe.Json]]) =
    backend.backlog(id, lookup, arguments)
  override def workload(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Option[io.circe.Json]],
      runner: RunnerId,
      attempts: Int,
      at: Instant,
      limit: Int
  ) = backend.workload(id, lookup, arguments, runner, attempts, at, limit)
  override def versions = backend.versions
  override def registry = backend.registry
  override def entries(runner: RunnerId, limit: Option[Int]) = backend.entries(runner, limit)
  override def eventTypes = backend.eventTypes
  override def runnerLockHolder: Task[Option[UUID]] = backend.runnerLockHolder

object Forwarding:
  /** `node` with every operation forwarded to it, for a test to change the one it interferes with. */
  open class Node(node: Backend.Node[Task]) extends Backend.Node[Task]:
    override def id: UUID = node.id
    override def takeBuild: Task[Backend.Builder] = node.takeBuild
    override def awaitBuild(accepted: Backend.Builder => Boolean): Task[Backend.Builder] = node.awaitBuild(accepted)
    override def endBuild: Task[Unit] = node.endBuild
    override def occupy(tenure: TenureNumber): Task[Unit] = node.occupy(tenure)
    override def runnerLock(tenure: TenureNumber): Resource[Task, Option[Backend.RunnerLock[Task]]] =
      node.runnerLock(tenure)
    override def appended: Stream[Task, Unit] = node.appended

  /** `transaction` with every operation forwarded to it, for a test to change the one it interferes with. */
  open class Transaction(transaction: Backend.Transaction[Task]) extends Backend.Transaction[Task]:
    override def tenure: Task[Option[Backend.Tenure]] = transaction.tenure
    override def head: Task[Position] = transaction.head
    override def events(query: Query, after: Position, upTo: Position, limit: Option[Int]) =
      transaction.events(query, after, upTo, limit)
    override def rows(selections: NonEmptyList[(Backend.ReadModel, List[List[String]])]) = transaction.rows(selections)
    override def write(readModel: Backend.ReadModel, rows: List[Backend.Folded], overwrite: Boolean) =
      transaction.write(readModel, rows, overwrite)
    override def advance(folded: NonEmptyList[(Backend.ReadModel, List[Backend.Folded])], to: Position) =
      transaction.advance(folded, to)
    override def move(readModel: Backend.ReadModel, from: Position, to: Position) =
      transaction.move(readModel, from, to)
    override def record(taggings: Map[String, Tagging]) = transaction.record(taggings)
    override def register(readModel: Backend.ReadModel) = transaction.register(readModel)
    override def swap(id: RunnerId, from: Option[Backend.Registration], next: Option[Backend.Registration]) =
      transaction.swap(id, from, next)
    override def writeEntry(runner: RunnerId, entry: Backend.Entry) = transaction.writeEntry(runner, entry)
    override def swapEntry(runner: RunnerId, from: Backend.Entry, next: Option[Backend.Entry]) =
      transaction.swapEntry(runner, from, next)
    override def deleteEntry(runner: RunnerId, taken: Backend.Entry.Taken) = transaction.deleteEntry(runner, taken)
    override def deleteEntries(runner: RunnerId) = transaction.deleteEntries(runner)
    override def index(readModel: Backend.ReadModel) = transaction.index(readModel)
    override def discard(id: ReadModel.Id) = transaction.discard(id)

  /** `transaction` with every operation forwarded to it, for a test to change the one it interferes with. */
  open class Appending(transaction: Backend.Appending[Task])
      extends Transaction(transaction)
      with Backend.Appending[Task]:
    override def registry = transaction.registry
    override def insert(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]) =
      transaction.insert(events, condition)

  /** `transaction` with every operation forwarded to it, for a test to change the one it interferes with. */
  open class TakingOver(transaction: Backend.TakingOver[Task])
      extends Transaction(transaction)
      with Backend.TakingOver[Task]:
    override def migrate: Task[Unit] = transaction.migrate
    override def versions = transaction.versions
    override def eventTypes = transaction.eventTypes
    override def registry = transaction.registry
    override def replace(readModel: Backend.ReadModel) = transaction.replace(readModel)
    override def maintain(readModels: List[Backend.ReadModel]) = transaction.maintain(readModels)
    override def begin(version: Fingerprint) = transaction.begin(version)
