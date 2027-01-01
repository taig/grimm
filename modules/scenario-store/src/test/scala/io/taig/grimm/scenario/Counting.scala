package io.taig.grimm.scenario

import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.store.Backend
import io.taig.grimm.store.RunnerId
import zio.Task
import zio.UIO

/** `backend`, which does `asked` each time that it is asked for anything a runner asks for. */
final class Counting(backend: Backend[Task], asked: UIO[Unit]) extends Forwarding(backend):
  override val head: Task[Position] = asked *> backend.head
  override def transaction[A](body: Backend.Transaction[Task] => Task[A]): Task[A] =
    asked *> backend.transaction(body)
  override def appending[A](body: Backend.Appending[Task] => Task[A]): Task[A] = asked *> backend.appending(body)
  override def read(query: Query, after: Position, upTo: Position) =
    Stream.exec[Task](asked) ++ backend.read(query, after, upTo)
  override def rows(id: io.taig.grimm.ReadModel.Id, keys: List[List[String]]) = asked *> backend.rows(id, keys)
  override val registry = asked *> backend.registry
  override def entries(runner: RunnerId, limit: Option[Int]) = asked *> backend.entries(runner, limit)
  override def attempts(runner: RunnerId, limit: Int) = asked *> backend.attempts(runner, limit)
  override def startable(
      id: io.taig.grimm.ReadModel.Id,
      lookup: String,
      arguments: List[Option[io.circe.Json]],
      runner: RunnerId,
      at: java.time.Instant,
      limit: Int
  ) = asked *> backend.startable(id, lookup, arguments, runner, at, limit)
  override val tenure = asked *> backend.tenure
  override val runnerLockHolder = asked *> backend.runnerLockHolder
