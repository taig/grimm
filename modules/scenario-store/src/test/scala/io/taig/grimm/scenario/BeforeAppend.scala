package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.NewEvent
import zio.Task

/** `backend`, running `before` right before each of its appends: another writer's append that lands between a command's
  * read and its own, or a count of the appends.
  */
final class BeforeAppend(backend: Backend[Task], before: Task[Unit]) extends Backend[Task]:
  override def head: Task[Position] = backend.head
  override def read(query: Query, after: Position, upTo: Position) = backend.read(query, after, upTo)
  override def append(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]) =
    before *> backend.append(events, condition)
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
  override def catchUp(readModel: Backend.ReadModel, upTo: Position) = backend.catchUp(readModel, upTo)
  override def replace(readModel: Backend.ReadModel) = backend.replace(readModel)
