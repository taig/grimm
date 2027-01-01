package io.taig.grimm.store

import io.taig.grimm.Position

/** The handler of the port named `port` raised `cause` when the automation named `automation` called it for the event
  * at `position`. The automation sets the event aside and calls the port for it again after a pause, unless it gives
  * the event up. Its entry holds the class of `cause`, never its message. A failure the domain should record belongs in
  * the port's response instead.
  */
final case class Unanswered(automation: String, port: String, position: Position)(val cause: Throwable)
    extends RuntimeException(
      s"The port $port didn't answer the automation $automation for the event at position ${position.value}",
      cause
    )
