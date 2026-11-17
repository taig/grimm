package io.taig.grimm

import zio.Chunk

/** A read model, described as a fold over the log.
  *
  * Compare it to `Decider`: same `initial`, same `evolve`, no `decide`. A projection makes no decisions and enforces no
  * rules, because everything it sees has already happened -- so there is nothing left to refuse. What is left is
  * exactly the half of a `Decider` that answers questions rather than authorising changes.
  *
  * It folds `Committed` rather than bare events because a read model spans streams, and an event only carries meaning
  * together with the stream it belongs to.
  *
  * @tparam Event
  *   contravariant: only ever consumed.
  * @tparam Model
  *   invariant: consumed and produced by `evolve`.
  */
final case class Projection[-Event, Model](initial: Model, evolve: (Model, Committed[Event]) => Model):
  final def evolveAll(model: Model, events: Chunk[Committed[Event]]): Model = events.foldLeft(model)(evolve)

  /** Build the model from a complete log. */
  final def replay(events: Chunk[Committed[Event]]): Model = evolveAll(initial, events)
