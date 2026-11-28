package io.taig.grimm

import io.taig.otter.Json

/** An event type: a permanent literal name `N`, the current version's round-tripping schema for its data `A`, and the
  * tags derived from that data, whose tag type names are the union `T`.
  *
  * Only the current version exists so far. Older versions and their upcasters join here later.
  */
final class EventType[N <: String, A, T] private[grimm] (
    val name: N,
    val version: Int,
    val schema: Json[A],
    private[grimm] val selectors: List[TagSelector[A, ?]],
    val description: Option[String]
):
  /** Declares the tags every event of this type carries, each derived from its data by a field path:
    * `.tags(e => (Session.of(e.session), Voucher.optional(e.voucher), Administrator.always))`.
    */
  def tags[X](selectors: Path[A, A] => X)(using
      several: Several[X, TagSelector[A, ?]]
  ): EventType[N, A, TagSelector.Names[X]] =
    EventType(name, version, schema, several.toList(selectors(Path.root)), description)

  def description(text: String): EventType[N, A, T] = EventType(name, version, schema, selectors, Some(text))

  /** The tags of an event holding `data`, in declaration order, each once. */
  def tagsOf(data: A): List[Tag] = selectors.flatMap(_.derive(data)).distinct

  /** An event of this type, as `decide` emits it. */
  def apply(data: A): Emitted[N] = Emitted(this, data)

/** An event a decision emits, before the runtime gives it an id, a time recorded and the metadata. Covariant in its
  * type's name, so a `List[Emitted["Registered"]]` is a list of events of the types a command may emit.
  */
sealed abstract class Emitted[+N <: String]:
  type Data

  val eventType: EventType[? <: N, Data, ?]

  val data: Data

  def tags: List[Tag] = eventType.tagsOf(data)

object Emitted:
  def apply[N <: String, A](tpe: EventType[N, A, ?], value: A): Emitted[N] = new Emitted[N]:
    override type Data = A
    override val eventType: EventType[N, A, ?] = tpe
    override val data: A = value

object EventType:
  type Name[X] <: String = X match
    case EventType[n, ?, ?] => n

  /** The names of a single event type or a tuple of them, as a union. */
  type Names[X] <: String = X match
    case EventType[n, ?, ?]      => n
    case EmptyTuple              => Nothing
    case EventType[n, ?, ?] *: t => n | Names[t]
