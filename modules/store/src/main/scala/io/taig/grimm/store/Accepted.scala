package io.taig.grimm.store

import io.taig.grimm.Event
import io.taig.grimm.Position

/** An executed command: its `reply`, the envelopes of the events it appended in order, and the position of the last of
  * them, or the head it read when it appended nothing. Waiting on `position` waits for this command.
  */
final case class Accepted[+Rep, +M](reply: Rep, events: List[Event[Any, M]], position: Position)
