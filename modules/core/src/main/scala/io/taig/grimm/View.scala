package io.taig.grimm

import zio.{Ref, Task, UIO}

/** A `Projection` kept up to date against a store: the read model plus how far it has read.
  *
  * Nothing advances it on its own. `catchUp` is the only thing that moves it forward, which makes the lag between
  * writing and reading explicit rather than incidental -- that lag is what "eventual consistency" names, and it exists
  * whether or not a library gives you a handle on it.
  */
final class View[Event, Model](
    projection: Projection[Event, Model],
    store: EventStore[Event],
    state: Ref.Synchronized[(Position, Model)]
):
  /** The read model as of the last catch-up. Never blocks, and may be stale. */
  def get: UIO[Model] = state.get.map(_._2)

  /** How far into the log this view has read. */
  def position: UIO[Position] = state.get.map(_._1)

  /** Fold everything appended since the last catch-up into the model, and report the result.
    *
    * `Ref.Synchronized` rather than `Ref` because the update spans an effect: reading the log, then folding it. With a
    * plain `Ref` two concurrent catch-ups would both read the same position, both fetch the same events and both apply
    * them -- and a projection that applies an event twice is simply wrong.
    */
  def catchUp: Task[Model] = state.modifyZIO: (position, model) =>
    store
      .readAll(position)
      .map: events =>
        val updated = projection.evolveAll(model, events)
        (updated, (events.lastOption.fold(position)(_.position), updated))

object View:
  def make[Event, Model](projection: Projection[Event, Model], store: EventStore[Event]): UIO[View[Event, Model]] =
    Ref.Synchronized.make((Position.Initial, projection.initial)).map(new View(projection, store, _))
