package io.taig.grimm

import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary
import scala.compiletime.erasedValue
import scala.compiletime.summonInline

/** The complete declaration of one bounded context, with a permanent literal name `N`: its event set `T` and its
  * commands `C`, with the metadata `M`. Decision models and projections are reached through the commands that read
  * them.
  *
  * Every store and runner interprets this one value. It can be walked without its types: what a rule needs that the
  * types don't carry, [[validate]] checks.
  */
final class EventModel[N <: String, T <: Tuple, C <: Tuple, M] @publicInBinary private[grimm] (
    val name: N,
    val events: Events[T, M],
    val commands: List[Command[?, ?, ?, ?, ?, ?, ?, M]]
):
  /** The command named `name`, if the model has one. */
  def command(name: String): Option[Command[?, ?, ?, ?, ?, ?, ?, M]] = commands.find(_.name == name)

  /** Every decision model a command reads, and every model those nest, once, in the order the commands are declared and
    * each model before the ones it nests.
    */
  def decisionModels: List[DecisionModel[?, ?, ?, M]] = once(commands.flatMap(_.model.toList.flatMap(_.model.reached)))

  /** Every projection a decision model reads, once, in the order the decision models are reached. */
  def projections: List[Projection[?, ?, ?, ?, ?, M]] = once(
    commands.flatMap(_.model.toList.flatMap(_.model.projections))
  )

  /** Every rule of the model that the types can't check and that doesn't hold, in no particular order of importance.
    * Empty when the model is valid.
    */
  def validate: List[EventModel.Violation] =
    val names = duplicates(decisionModels.map(_.name), "decisionModel") ++
      duplicates(projections.map(_.name), "projection")
    // What a command emits is checked at compile time, through its type
    val consumed = projections.flatMap(projection => unknown(s"projection:${projection.name}", projection.handles))
    // The metadata an upcaster reads is typed by whichever `Metadata` was given where it was declared
    val foreign = events.types
      .filter(_.upcasts.exists(_.metadata.exists(_ ne events.metadata)))
      .map(eventType => EventModel.Violation.ForeignMetadata(s"eventType:${eventType.name}"))
    names ++ consumed ++ foreign

  private def duplicates(names: List[String], kind: String): List[EventModel.Violation] =
    names.diff(names.distinct).distinct.map(name => EventModel.Violation.DuplicateName(s"$kind:$name"))

  private def unknown(element: String, eventTypes: Iterable[String]): List[EventModel.Violation] =
    eventTypes.toList.filter(events.find(_).isEmpty).map(EventModel.Violation.UnknownEventType(element, _))

  /** `elements` without repeated references to the same declaration, so two declarations that merely share a name are
    * both kept.
    */
  private def once[A <: AnyRef](elements: List[A]): List[A] =
    elements.foldLeft(List.empty[A])((kept, element) => if kept.exists(_ eq element) then kept else kept :+ element)

object EventModel:
  /** The commands of an event model, as a tuple of their types. */
  type Commands[X] <: Tuple = X match
    case EventModel[?, ?, c, ?] => c

  /** The names of the event types of an event model's event set, as a union. */
  type EventTypeNames[X] = X match
    case EventModel[?, t, ?, ?] => Tuple.Union[Tuple.Map[t, EventType.Name]]

  /** The metadata of an event model. */
  type Meta[X] = X match
    case EventModel[?, ?, ?, m] => m

  /** Starts the declaration of the event model named `name`: `EventModel("Conference")(events, commands = (…))`. */
  def apply[N <: String & Singleton](name: N): Builder[N] = Builder(name)

  /** An event model being declared, before it has its elements. */
  final class Builder[N <: String] private[EventModel] (name: N):
    /** The event model of `events` and `commands`, a single command or a tuple of them. No two of its commands share a
      * name, and they only emit event types of `events`, which is checked at compile time.
      */
    inline def apply[T <: Tuple, M, X](events: Events[T, M], commands: X)(using
        several: Several[X, Command[?, ?, ?, ?, ?, ?, ?, M]]
    ): EventModel[N, T, Several.Tupled[X], M] =
      distinct["commands", Tuple.Map[Several.Tupled[X], Command.Name]]
      emitsOnly[Several.Tupled[X], Tuple.Union[Tuple.Map[T, EventType.Name]]]
      new EventModel(name, events, several.toList(commands))

  /** A rule of the event model that doesn't hold. Elements are named by their ids, such as `command:Borrow`. */
  enum Violation:
    /** Two different declarations of one kind share the id `element`. */
    case DuplicateName(element: String)

    /** `element` consumes `eventType`, which the event set doesn't contain. */
    case UnknownEventType(element: String, eventType: String)

    /** An upcaster of `element` reads the envelope with metadata other than the event set's. */
    case ForeignMetadata(element: String)

    /** The violation as a reader would want it explained. */
    def message: String = this match
      case DuplicateName(element)               => s"Two different declarations are named $element"
      case UnknownEventType(element, eventType) => s"$element consumes $eventType, which isn't in the event set"
      case ForeignMetadata(element)             =>
        s"An upcaster of $element reads metadata other than the event set's, declared under another given Metadata"

  /** Fails to compile unless every command of `Cs` only emits event types named in `Names`. Checked one command at a
    * time: a union over all of them doesn't reduce once a command that emits nothing contributes `Nothing`.
    */
  private inline def emitsOnly[Cs <: Tuple, Names]: Unit = inline erasedValue[Cs] match
    case _: EmptyTuple => ()
    case _: (c *: t)   =>
      summonInline[Emits[Command.Name[c], Command.Emits[c], Names]]
      emitsOnly[t, Names]

  /** Proof that the command `C` only emits event types whose names `E` are among the names `T`. */
  @implicitNotFound("The command ${C} emits an event type the event set doesn't contain: ${E} isn't among ${T}")
  sealed trait Emits[C, E, T]

  object Emits:
    given [C, E, T] => (E <:< T) => Emits[C, E, T] = new Emits[C, E, T] {}
