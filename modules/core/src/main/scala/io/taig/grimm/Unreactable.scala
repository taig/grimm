package io.taig.grimm

/** The automation `automation` failed at the event at `position`: a function it declares, or the decision model it
  * reads, threw `cause`, which a runner records as the failure's class. A defect of the declaration, never a reaction.
  */
final case class Unreactable(automation: String, position: Position)(val cause: Throwable)
    extends RuntimeException(s"The automation $automation failed at the event at position ${position.value}", cause)
