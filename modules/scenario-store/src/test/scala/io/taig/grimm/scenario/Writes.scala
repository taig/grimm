package io.taig.grimm.scenario

import io.taig.grimm.Position
import io.taig.grimm.store.Backend
import io.taig.grimm.store.RunnerId
import zio.Task

/** The writes of a transaction, each in one of its own, as a test makes them that is about one write alone. */
extension (backend: Backend[Task])
  def register(readModel: Backend.ReadModel): Task[Unit] = backend.transaction(_.register(readModel))

  def swap(id: RunnerId, from: Option[Position], next: Option[Backend.Registration]): Task[Boolean] =
    backend.transaction(_.swap(id, from, next))

  def replace(readModel: Backend.ReadModel): Task[Unit] = backend.takingOver(_.replace(readModel))
