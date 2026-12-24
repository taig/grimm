package io.taig.grimm

import scala.annotation.publicInBinary

/** The closed, flat set of event types of a bounded context, `T`, with its metadata `M`. No two of its event types
  * share a name, which is checked at compile time, also when sets are combined with `++`.
  */
final class Events[T <: Tuple, M] @publicInBinary private[grimm] (
    val types: List[EventType[?, ?, ?]],
    val metadata: Metadata[M]
):
  inline def ++[U <: Tuple](other: Events[U, M]): Events[Tuple.Concat[T, U], M] =
    distinct["event types", Tuple.Map[Tuple.Concat[T, U], EventType.Name]]
    new Events(types ++ other.types, metadata)

  def find(name: String): Option[EventType[?, ?, ?]] = types.find(_.name == name)

  /** Why `emitted` can't be stored, if one of them is of an event type that isn't the one this event set holds under
    * its name. The type of an event only carries the name of its event type, so the compiler can't tell (ADR 0043).
    */
  private[grimm] def foreign(emitted: List[Emitted[String]]): Option[ForeignEvent] =
    emitted.map(_.eventType).find(eventType => !types.exists(_ eq eventType)).map(found => ForeignEvent(found.name))

object Events:
  inline def apply[X, M](types: X)(using
      several: Several[X, EventType[?, ?, ?]],
      metadata: Metadata[M]
  ): Events[Several.Tupled[X], M] =
    distinct["event types", Tuple.Map[Several.Tupled[X], EventType.Name]]
    new Events(several.toList(types), metadata)
