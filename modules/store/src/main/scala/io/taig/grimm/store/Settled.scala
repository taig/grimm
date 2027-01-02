package io.taig.grimm.store

import java.time.Instant

/** What settling a store's runners left undone: the automations in the order the event model declares them in, and then
  * its jobs.
  *
  * @param failed
  *   every event and every row that failed, those of one automation or job by their positions. Each of them is tried
  *   again once its pause is over. An event isn't if the time is over for which its automation tries one. A row isn't
  *   either if that was its last attempt: its job has given it up by now, unless that is listed as failed as well, as a
  *   [[Tried.GivingUp]]
  * @param paused
  *   every runner that pauses, as its port asked to be left alone. What it had to do from then on is left for after the
  *   pause
  */
final case class Settled(failed: List[Settled.Failed], paused: List[Settled.Paused] = Nil)

object Settled:
  /** What was `tried` failed with `cause`, for the `failures`th time: the port didn't answer, which is an
    * [[Unanswered]], the command ended in a rejection that isn't dropped, which is a [[Defect.Undropped]], something
    * that the automation or the job declares threw, which is an [[io.taig.grimm.Unreactable]], a row is as it was,
    * which is a [[Defect.Unmoved]], or the node that tried it before crashed, which is a [[Crashed]].
    */
  final case class Failed(tried: Tried, failures: Int)(val cause: Throwable)

  /** The runner `runner` pauses `until` a time, by this node's clock (ADR 0069). */
  final case class Paused(runner: RunnerId.Attempting, until: Instant)
