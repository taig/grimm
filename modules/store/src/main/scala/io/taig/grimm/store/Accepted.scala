package io.taig.grimm.store

import io.taig.grimm.Event
import io.taig.grimm.Position
import io.taig.grimm.ReadModel

/** An executed command: its `reply`, the envelopes of the events it appended in order, and the position of the last of
  * them, or the head it read when it appended nothing. Waiting on `position` waits for this command.
  *
  * It also keeps the `rows` that its append folded its events into, of every inline read model that handles one of
  * them, as the append wrote them, for [[Store.get]] to answer from (ADR 0060). They hold personal values in clear, so
  * they are no part of what this prints or compares. As they come from an append alone, only a store makes one.
  */
final case class Accepted[+Rep, +M] private[grimm] (reply: Rep, events: List[Event[Any, M]], position: Position)(
    private[grimm] val rows: Map[ReadModel.Id, List[Backend.Row]]
):
  /** The row of the read model `id` at the printed `key` as this command left it, if it folded an event into it. */
  private[grimm] def row(id: ReadModel.Id, key: List[String]): Option[Backend.Row] =
    rows.get(id).flatMap(_.find(_.key == key))
