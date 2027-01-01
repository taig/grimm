package io.taig.grimm.store

import io.taig.grimm.Position

/** What a runner tries, one attempt after the other: an automation the event that triggered it, and a job the row that
  * it took.
  */
enum Tried:
  /** The automation named `automation` tries the event at `position`. */
  case Event(automation: String, position: Position)

  /** The job named `job` tries the row at `key`, one printed value per tag type that its read model is kept by, as the
    * event at `position` left it, the last one folded into it.
    */
  case Row(job: String, key: List[String], position: Position)

  /** The position of the event, or of the last one in the row. */
  def position: Position

  /** Who tries it, for the message of an error. */
  private[store] def by: String = this match
    case Event(automation, _) => s"the automation $automation"
    case Row(job, _, _)       => s"the job $job"

  /** What is tried, for the message of an error, which never quotes a row's key, as that may be personal (ADR 0036). */
  private[store] def what: String = this match
    case Event(_, position)  => s"the event at position ${position.value}"
    case Row(_, _, position) => s"the row whose last event is at position ${position.value}"
