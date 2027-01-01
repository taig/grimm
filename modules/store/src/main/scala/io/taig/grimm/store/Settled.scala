package io.taig.grimm.store

import io.taig.grimm.Position

/** What settling a store's runners led to: every event that `failed`, by the order the event model declares their
  * automations in, and then by their positions. Each of them is set aside, and tried again once its pause is over, or
  * given up, if the time is over for which its automation tries an event.
  */
final case class Settled(failed: List[Settled.Failed])

object Settled:
  /** The automation named `automation` failed with `cause` at the event at `position`, for the `failures`th time: its
    * port didn't answer, which is an [[Unanswered]], its command ended in a rejection that it doesn't drop, which is a
    * [[Defect.Undropped]], or something it declares threw, which is an [[io.taig.grimm.Unreactable]].
    */
  final case class Failed(automation: String, position: Position, failures: Int)(val cause: Throwable)
