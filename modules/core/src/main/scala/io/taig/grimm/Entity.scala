package io.taig.grimm

import zio.{Task, ZIO}

/** Binds a pure `Decider` to an `EventStore`, turning a description of behaviour into something that can actually be
  * asked to do things.
  *
  * Note the shift in encoding: the `Decider` is data, because it is pure and composable. This is a service, because it
  * closes over a store. The library keeps the two on opposite sides of that line.
  */
final class Entity[Command, State, Event, Rejection](
    decider: Decider[Command, State, Event, Rejection],
    store: EventStore[Event]
):
  /** Current state of one instance, rebuilt from its log. There is no cache: state is always derived. */
  def state(id: StreamId): Task[State] = store.read(id).map(decider.replay)

  /** The full command cycle: read the log, replay it, decide, append at the version we read.
    *
    * A `Left` means the domain refused, and nothing was written. Lost races never surface: they are retried here, and
    * retried without bound, so two writers to one stream can in principle starve each other. Acceptable while the store
    * is in memory; a real deployment wants a bounded policy.
    */
  def send(id: StreamId, command: Command): Task[Either[Rejection, State]] = store
    .read(id)
    .flatMap: history =>
      decider.decideAndEvolve(decider.replay(history), command) match
        case Left(rejection)        => ZIO.succeed(Left(rejection))
        case Right((events, state)) =>
          store
            .append(id, Version.of(history), events)
            .flatMap:
              // Losing the race means re-deciding from scratch, not re-appending the events we already computed. Those
              // events were derived from a state that no longer exists, and deciding again may well reject this time --
              // the other writer may have drained the balance we were counting on. Blindly retrying the append is the
              // classic way to corrupt an event sourced system.
              case Left(_)  => send(id, command)
              case Right(_) => ZIO.succeed(Right(state))
