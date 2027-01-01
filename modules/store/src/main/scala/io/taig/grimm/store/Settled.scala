package io.taig.grimm.store

import io.taig.grimm.Position

import java.time.Instant

/** What settling a store's runners left undone, by the order the event model declares their automations in.
  *
  * @param failed
  *   every event that failed, those of one automation by their positions. Each of them is set aside, and tried again
  *   once its pause is over, or given up, if the time is over for which its automation tries an event
  * @param paused
  *   every runner that pauses, as its port asked to be left alone. What it had to do from then on is left for after the
  *   pause
  */
final case class Settled(failed: List[Settled.Failed], paused: List[Settled.Paused] = Nil)

object Settled:
  /** The automation named `automation` failed with `cause` at the event at `position`, for the `failures`th time: its
    * port didn't answer, which is an [[Unanswered]], its command ended in a rejection that it doesn't drop, which is a
    * [[Defect.Undropped]], something it declares threw, which is an [[io.taig.grimm.Unreactable]], or the node that
    * handled it before crashed, which is a [[Crashed]].
    */
  final case class Failed(automation: String, position: Position, failures: Int)(val cause: Throwable)

  /** The runner `runner` pauses `until` a time, by this node's clock (ADR 0069). */
  final case class Paused(runner: RunnerId, until: Instant)
