package io.taig.grimm

/** The automation or job `name` failed at the event at `position`, a job's being the last one in the row it took: a
  * function it declares, or the decision model it reads, threw `cause`, which a runner records as the failure's class.
  * A defect of the declaration, never a reaction.
  */
final case class Unreactable(name: String, position: Position)(val cause: Throwable)
    extends RuntimeException(s"$name failed at the event at position ${position.value}", cause)
