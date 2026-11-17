package io.taig.grimm

import zio.Chunk

/** The pure heart of an event sourced aggregate.
  *
  * A `Decider` is described by exactly three things:
  *
  *   - `initial`: the state before anything has happened
  *   - `decide`: given a state and a requested `Command`, either reject it or return the `Event`s that record what
  *     happened. Decides, never mutates.
  *   - `evolve`: apply a single recorded `Event` to a state
  *
  * `decide` is the write model: validation and intent turned into facts. `evolve` turns facts back into readable state.
  * Every operation below is derived from those three, and nothing here performs an effect.
  *
  * @tparam Command
  *   the requests this aggregate accepts. Contravariant: only ever consumed.
  * @tparam State
  *   the state built up from events. Invariant: consumed by `decide`/`evolve`, produced by `evolve`.
  * @tparam Event
  *   the facts this aggregate records. Invariant: produced by `decide`, consumed by `evolve`.
  * @tparam Rejection
  *   why a command was refused. Covariant: only ever produced.
  */
final case class Decider[-Command, State, Event, +Rejection](
    initial: State,
    decide: (State, Command) => Either[Rejection, Chunk[Event]],
    evolve: (State, Event) => State
):
  /** Apply a sequence of events to `state`, in order. */
  final def evolveAll(state: State, events: Chunk[Event]): State = events.foldLeft(state)(evolve)

  /** Rebuild the current state from a complete event log. This is what an event store will do before handing state to
    * `decide`.
    */
  final def replay(events: Chunk[Event]): State = evolveAll(initial, events)

  /** Decide, and also report the state that results from the new events.
    *
    * A command handler needs both halves: the events to append to the log, and the state to keep around.
    */
  final def decideAndEvolve(state: State, command: Command): Either[Rejection, (Chunk[Event], State)] =
    decide(state, command).map(events => (events, evolveAll(state, events)))

  /** The complete command cycle, expressed without any store: replay the history, then decide against it. */
  final def run(history: Chunk[Event], command: Command): Either[Rejection, Chunk[Event]] =
    decide(replay(history), command)
