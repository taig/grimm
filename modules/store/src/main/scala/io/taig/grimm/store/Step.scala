package io.taig.grimm.store

import io.taig.grimm.Conflict
import io.taig.grimm.Event
import io.taig.grimm.Rejected

/** What one step of an automation led to: the next event after its checkpoint that triggers it, handled, and the
  * checkpoint moved past it, or the checkpoint moved to the head if no event did, unless another node moved it first.
  * The events are the envelopes of the events its command appended, with the metadata `M`.
  */
enum Step[+M]:
  /** It called its port, and issues no command. */
  case Called

  /** It issued its command, which was accepted with `events`, possibly none. */
  case Issued(events: List[Event[Any, M]])

  /** It issued its command, which ended in `outcome`, a rejection or a conflict that it drops. */
  case Dropped(outcome: Rejected[String] | Conflict)

  /** It built no request for its port, or no input for its command, from the event and its state, so it called and
    * issued nothing more.
    */
  case Skipped

  /** No event after its checkpoint triggers it. */
  case Idle
