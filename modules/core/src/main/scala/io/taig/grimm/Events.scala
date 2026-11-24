package io.taig.grimm

import scala.annotation.publicInBinary
import scala.compiletime.constValue
import scala.compiletime.erasedValue
import scala.compiletime.error

/** The closed, flat set of event types of a bounded context, `T`, with its metadata `M`. No two of its event types
  * share a name, which is checked at compile time, also when sets are combined with `++`.
  */
final class Events[T <: Tuple, M] @publicInBinary private[grimm] (
    val types: List[EventType[?, ?, ?]],
    val metadata: Metadata[M]
):
  inline def ++[U <: Tuple](other: Events[U, M]): Events[Tuple.Concat[T, U], M] =
    Events.distinct[Tuple.Map[Tuple.Concat[T, U], EventType.Name]]
    new Events(types ++ other.types, metadata)

  def find(name: String): Option[EventType[?, ?, ?]] = types.find(_.name == name)

object Events:
  inline def apply[X, M](types: X)(using
      several: Several[X, EventType[?, ?, ?]],
      metadata: Metadata[M]
  ): Events[Several.Tupled[X], M] =
    distinct[Tuple.Map[Several.Tupled[X], EventType.Name]]
    new Events(several.toList(types), metadata)

  private inline def distinct[Names <: Tuple]: Unit = inline erasedValue[Names] match
    case _: EmptyTuple => ()
    case _: (h *: t)   =>
      inline if constValue[Tuple.Contains[t, h]] then error("Two event types are named " + constValue[h])
      else distinct[t]
