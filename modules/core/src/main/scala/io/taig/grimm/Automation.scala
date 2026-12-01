package io.taig.grimm

import cats.data.NonEmptySet

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.publicInBinary
import scala.collection.immutable.SortedSet
import scala.compiletime.constValue
import scala.compiletime.erasedValue
import scala.compiletime.error
import scala.compiletime.summonFrom

/** A declared reaction to the events that trigger it, as they occur: a permanent literal name `N`, the event types it
  * is triggered by, whose names are the union `T` and whose data is `A`, narrowed by bare tags it may name, the
  * decision model it reads, giving the state `S`, and the one command it issues, with the input `I`, emitting the event
  * types named `E` and supplied the values `Sup`.
  *
  * For each triggering event it reads its model at the head, unguarded, and builds the command's input from the event
  * and the state, or skips the event. The command it issues guards again, as every command does. The rejections it
  * lists, and a conflict if it lists [[Conflict]], are dropped: anything else stops it until the event succeeds.
  *
  * It is at least once (ADR 0004): the command's `fresh` values are derived from the triggering event's id, so an event
  * delivered again issues the command with the same ids.
  */
final class Automation[N <: String, T <: String, A, S, I, E <: String, Sup <: AnyNamedTuple, M] private[grimm] (
    val name: N,
    val triggers: List[EventType[?, ?, ?]],
    val narrowedBy: List[BareTagType[?]],
    val model: Option[DecisionModel.Bound[A, ?, S, M]],
    val command: Command[?, I, ?, ?, E, ?, Sup, M],
    private[grimm] val input: (Event[A, M], S, Unit) => Option[I],
    val drops: List[Rejection[?] | Conflict.type],
    private[grimm] val metadata: Event[A, M] => M
):
  /** What triggers this automation: an event of one of its event types that carries every bare tag it is narrowed by.
    */
  def trigger: QueryItem =
    QueryItem(NonEmptySet.fromSetUnsafe(SortedSet.from(triggers.map(_.name))), narrowedBy.map(_.tag).toSet)

  /** Whether this automation drops `outcome` of its command, so it moves on past the event. */
  def dropping(outcome: Rejected[String] | Conflict): Boolean = dropped.contains(Automation.named(outcome))

  /** The names of what this automation drops: the rejections it lists, and `Conflict` if it lists that. */
  def dropped: List[String] = drops.map:
    case rejection: Rejection[?] => rejection.name
    case Conflict                => Automation.conflict

object Automation:
  /** The name a dropped conflict is listed under. */
  val conflict: String = "Conflict"

  /** The name of an automation. */
  type Name[X] <: String = X match
    case Automation[n, ?, ?, ?, ?, ?, ?, ?] => n

  /** The names of the event types that trigger an automation, as a union. */
  type Triggers[X] <: String = X match
    case Automation[?, t, ?, ?, ?, ?, ?, ?] => t

  /** The name of `outcome`, as an automation lists it among what it drops: its rejection's, or `Conflict`. */
  def named(outcome: Rejected[String] | Conflict): String = outcome match
    case _: Conflict                => conflict
    case rejected: Rejected[String] => rejected.rejection.name

  /** The data of a single event type or of a tuple of them, as a union. */
  type Data[X] = X match
    case EventType[?, a, ?]      => a
    case EmptyTuple              => Nothing
    case EventType[?, a, ?] *: t => a | Data[t]

  /** An automation being declared, before it knows what triggers it. */
  final class Named[N <: String, M] @publicInBinary private[grimm] (name: N):
    /** Triggered by every event of `eventTypes`, a single event type or a tuple of them: `.triggeredBy(registered)`.
      */
    def triggeredBy[X](eventTypes: X)(using
        several: Several[X, EventType[?, ?, ?]]
    ): Triggered[N, EventType.Names[X], Data[X], NamedTuple.Empty, M] =
      Triggered(name, several.toList(eventTypes), narrowedBy = Nil, model = None)

    /** Triggered by the events of `eventTypes` that carry every bare tag of `tags`, a single bare tag type or a tuple
      * of them: `.triggeredBy(donated, Rare)`. Compiles only if every one of the event types declares every one of the
      * bare tag types, because otherwise what triggers it would match less than it says.
      */
    inline def triggeredBy[X, B](eventTypes: X, tags: B)(using
        several: Several[X, EventType[?, ?, ?]],
        bare: Several[B, BareTagType[?]]
    ): Triggered[N, EventType.Names[X], Data[X], NamedTuple.Empty, M] =
      carried[Several.Tupled[X], Tuple.Union[Tuple.Map[Several.Tupled[B], BareTagType.Name]]]
      Triggered(name, several.toList(eventTypes), bare.toList(tags), model = None)

  /** Fails to compile unless every event type of `Ts` declares every bare tag type named in `B`. */
  private inline def carried[Ts <: Tuple, B]: Unit = inline erasedValue[Ts] match
    case _: EmptyTuple  => ()
    case _: (h *: rest) => carriedBy[h, rest, B]

  private inline def carriedBy[H, Rest <: Tuple, B]: Unit = summonFrom:
    case _: Carries[EventType.Name[H], B, EventType.Tags[H]] => carried[Rest, B]
    case _                                                   =>
      error(
        "The event type " + constValue[EventType.Name[H]] +
          " doesn't declare every bare tag type the automation is narrowed by, so its trigger can't name both"
      )

  /** An automation that knows what triggers it, and reads the decision model giving the state `S`, if any. */
  final class Triggered[N <: String, T <: String, A, S, M] @publicInBinary private[grimm] (
      name: N,
      triggers: List[EventType[?, ?, ?]],
      narrowedBy: List[BareTagType[?]],
      model: Option[DecisionModel.Bound[A, ?, S, M]]
  ):
    /** The one decision model this automation reads, at the head and unguarded, with every parameter bound to a path
      * into the triggering event's data: `.reads(Registration)(e => (session = e.session, user = e.user))`.
      */
    def reads[P <: AnyNamedTuple, R <: AnyNamedTuple](model: DecisionModel[?, P, R, M])(
        bindings: Path[A, A] => NamedTuple.Map[DecisionModel.Values[P], [x] =>> Path[A, x]]
    ): Triggered[N, T, A, DecisionModel.State[R], M] =
      Triggered(name, triggers, narrowedBy, Some(model.bind(bindings)))

    /** The one decision model this automation reads, declared inline and named after the automation, each read keyed by
      * a path into the triggering event's data: `.reads(e => (abstract = AbstractStatus.of(e.session)))`.
      */
    inline def reads[Ns <: Tuple, Vs <: Tuple](declare: Path[A, A] => NamedTuple.NamedTuple[Ns, Vs])(using
        read: Tuple.Union[Vs] <:< (Read.OfKey[A, ?, M] | GlobalProjection[?, ?, ?, M])
    ): Triggered[N, T, A, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]], M] =
      val model = DecisionModel.inline[A, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]], M](
        name,
        Several.named(declare(Path.root))
      )
      Triggered(name, triggers, narrowedBy, Some(model))

    /** Issues `command` with the input `input` builds from the triggering event, the state and the port's response,
      * which is `()` while the automation calls no port, or skips the event with `None`.
      */
    def issues[I, E <: String, Sup <: AnyNamedTuple](command: Command[?, I, ?, ?, E, ?, Sup, M])(
        input: (Event[A, M], S, Unit) => Option[I]
    ): Issuing[N, T, A, S, I, E, Sup, M] =
      Issuing(name, triggers, narrowedBy, model, command, input, drops = Nil)

  /** An automation that issues a command, before it knows the metadata the command is issued with. */
  final class Issuing[
      N <: String,
      T <: String,
      A,
      S,
      I,
      E <: String,
      Sup <: AnyNamedTuple,
      M
  ] @publicInBinary private[grimm] (
      name: N,
      triggers: List[EventType[?, ?, ?]],
      narrowedBy: List[BareTagType[?]],
      model: Option[DecisionModel.Bound[A, ?, S, M]],
      command: Command[?, I, ?, ?, E, ?, Sup, M],
      input: (Event[A, M], S, Unit) => Option[I],
      drops: List[Rejection[?] | Conflict.type]
  ):
    /** What this automation drops of what its command can return, moving on past the event: rejections, and
      * [[Conflict]] for a command that lost every race: `.drops(AbstractChanged, Conflict)`. Anything else stops the
      * automation until the event succeeds.
      */
    def drops[X](outcomes: X)(using
        several: Several[X, Rejection[?] | Conflict.type]
    ): Issuing[N, T, A, S, I, E, Sup, M] =
      Issuing(name, triggers, narrowedBy, model, command, input, several.toList(outcomes))

    /** The metadata the command is issued with, from the triggering event: `.metadata(_ => Author(user = None))`. */
    def metadata(metadata: Event[A, M] => M): Automation[N, T, A, S, I, E, Sup, M] =
      Automation(name, triggers, narrowedBy, model, command, input, drops, metadata)
