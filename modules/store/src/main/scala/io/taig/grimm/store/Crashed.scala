package io.taig.grimm.store

import io.taig.grimm.Position

import java.util.UUID

/** The node `node` began to handle the event at `position` for the automation named `automation` and never said how that
  * ended, so its process died meanwhile, or it lost the store. Whoever runs the automation next counts that as a
  * failure of the event, which may well have brought the process down (ADR 0070).
  */
final case class Crashed(automation: String, position: Position, node: UUID)
    extends RuntimeException(
      s"The node $node never finished handling the event at position ${position.value} for the automation $automation"
    )
