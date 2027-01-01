package io.taig.grimm.store

import io.taig.grimm.Position

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** What a store's runners are doing, as every node sees it: the store's `head`, the node that holds the `runnerLock`,
  * if one holds it whose lease hasn't expired, and each runner. It carries identifiers only, never event data, state,
  * input or tag values.
  */
final case class Status(head: Position, runnerLock: Option[UUID], runners: List[Status.Runner])

object Status:
  /** The runner `runner`, of an async read model version, the erasure runner or an automation: its `checkpoint`, how
    * long the oldest event after its checkpoint has waited, none at the head, whether it runs, backs off, pauses or is
    * switched off, and the events before its checkpoint that it set aside, those it tries again first at the front.
    * Only an automation sets any aside (ADR 0065).
    */
  final case class Runner(
      runner: RunnerId,
      checkpoint: Position,
      oldestPending: Option[FiniteDuration],
      state: State,
      setAside: List[SetAside]
  )

  /** The event at `position` failed `failures` times, last with an exception of the class `exception`, and is tried
    * again at `due` at the earliest, by the clock of the node that runs the runners.
    */
  final case class SetAside(position: Position, failures: Int, exception: String, due: Instant)

  enum State:
    /** The runner catches up, or would if a node held the runner lock. */
    case Running

    /** The runner failed at `position`, the event it failed at or its checkpoint if no event is to blame, with an
      * exception of the class `exception`, and waits for its backoff before it tries again. It never skips the event.
      * An automation sets an event aside instead that is to blame, so it only backs off if the store fails.
      */
    case BackingOff(position: Position, exception: String)

    /** The runner's port asked to be left alone, so it starts nothing and calls the port for nothing `until` a time, by
      * the clock of the node that runs the runners (ADR 0069).
      */
    case Paused(until: Instant)

    /** The runner is an automation that the settings of the node asked switch off, so no node with those settings runs
      * it (ADR 0029). Its checkpoint stays where it is, and it handles every event after it once it is switched on
      * again.
      */
    case Disabled
