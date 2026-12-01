package io.taig.grimm.store

import io.taig.grimm.Position
import io.taig.grimm.ReadModel

import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** What a store's runners are doing, as every node sees it: the store's `head`, the node that holds the `runnerLock`,
  * if one holds it whose lease hasn't expired, and each runner. It carries identifiers only, never event data, state,
  * input or tag values.
  */
final case class Status(head: Position, runnerLock: Option[UUID], runners: List[Status.Runner])

object Status:
  /** The runner of the async read model version `readModel`: its `checkpoint`, how long the oldest event after its
    * checkpoint has waited, none at the head, and its state.
    */
  final case class Runner(
      readModel: ReadModel.Id,
      checkpoint: Position,
      oldestPending: Option[FiniteDuration],
      state: State
  )

  enum State:
    /** The runner catches up, or would if a node held the runner lock. */
    case Running

    /** The runner failed at `position`, the event it failed at or its checkpoint if no event is to blame, with an
      * exception of the class `exception`, and waits for its backoff before it tries again. It never skips the event.
      */
    case BackingOff(position: Position, exception: String)
