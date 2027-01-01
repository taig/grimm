package io.taig.grimm

import cats.data.NonEmptySet

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary
import scala.collection.immutable.SortedSet
import scala.compiletime.summonAll
import scala.concurrent.duration.FiniteDuration

/** A declared reaction to the events that trigger it, as they occur: a permanent literal name `N`, the event types it
  * is triggered by, whose names are the union `T` and whose data is `A`, narrowed by bare tags it may name, the
  * decision model it reads, giving the state `S`, the port it calls, if any, as the tuple `P` of at most one port, and
  * the command it issues, if any, with the input `I`, emitting the event types named `E` and supplied the values `Sup`.
  * It calls a port, issues a command, or both.
  *
  * For each triggering event it reads its model, in however many read steps, at one head and unguarded. It builds the
  * port's request from the event and the state, or skips the event, and calls the port. It builds the command's input
  * from the event, the state and the port's response, or skips the event, and issues the command, which guards again,
  * as every command does. The rejections it lists are dropped. An event fails on any other, and on a port that raises
  * an error: it is set aside and tried again later, while the automation goes on with the events after it (ADR 0065).
  * It tries an event for `givesUpAfter`, counted from its first try, and gives up one that still fails then. Without
  * such a time it never gives up. It reads every event with the metadata `metadata`.
  *
  * It is at least once (ADR 0004): a port may be called again for an event, and the command's `fresh` values are
  * derived from the triggering event's id, so an event handled again issues the command with the same ids.
  */
final class Automation[
    N <: String,
    T <: String,
    A,
    S,
    P <: Tuple,
    I,
    E <: String,
    Sup <: AnyNamedTuple,
    M
] private[grimm] (
    val name: N,
    val metadata: Metadata[M],
    val triggers: List[EventType[?, ?, ?]],
    val narrowedBy: List[BareTagType[?]],
    val model: Option[DecisionModel.Bound[A, ?, S, M]],
    val call: Option[Automation.Call[A, S, M]],
    val issue: Option[Automation.Issue[A, S, I, E, Sup, M]],
    val givesUpAfter: Option[FiniteDuration]
):
  /** What triggers this automation: an event of one of its event types that carries every bare tag it is narrowed by.
    */
  val trigger: QueryItem =
    QueryItem(NonEmptySet.fromSetUnsafe(SortedSet.from(triggers.map(_.name))), narrowedBy.map(_.tag).toSet)

  /** The port this automation calls, if it calls one. */
  val port: Option[Port[?, ?, ?]] = call.map(_.port)

  /** The command this automation issues, if it issues one. */
  val command: Option[Command[?, I, ?, ?, E, ?, Sup, M]] = issue.map(_.command)

  /** The rejections of its command that this automation drops: none if it issues no command. */
  val drops: List[Rejection[?]] = issue.fold(Nil)(_.drops)

  /** Whether this automation drops what its command was `rejected` for, so it moves on past the event. */
  def dropping(rejected: Rejected[String]): Boolean = dropped.contains(rejected.rejection.name)

  /** The names of the rejections this automation drops. */
  val dropped: List[String] = drops.map(_.name)

object Automation:
  /** What an automation calls: the `port`, with the request `request` builds from the triggering event and the state,
    * or `None` to skip the event. The request is of the port's request type, which the typed declaration checked.
    */
  final class Call[A, S, M] private[grimm] (
      val port: Port[?, ?, ?],
      private[grimm] val request: (Event[A, M], S) => Option[Any]
  )

  /** What an automation issues: the `command`, with the input `input` builds from the triggering event, the state and
    * the port's response, `()` if it calls no port, or `None` to skip the event, the rejections it `drops`, and the
    * `metadata` it issues it with.
    */
  final class Issue[A, S, I, E <: String, Sup <: AnyNamedTuple, M] private[grimm] (
      val command: Command[?, I, ?, ?, E, ?, Sup, M],
      private[grimm] val input: (Event[A, M], S, Any) => Option[I],
      val drops: List[Rejection[?]],
      private[grimm] val metadata: Event[A, M] => M
  )

  /** The name of an automation. */
  type Name[X] <: String = X match
    case Automation[n, ?, ?, ?, ?, ?, ?, ?, ?] => n

  /** The names of the event types that trigger an automation, as a union. */
  type Triggers[X] <: String = X match
    case Automation[?, t, ?, ?, ?, ?, ?, ?, ?] => t

  /** The ports an automation calls, as a tuple of at most one. */
  type Ports[X] <: Tuple = X match
    case Automation[?, ?, ?, ?, p, ?, ?, ?, ?] => p

  /** The requests an automation that calls the ports `P`, a tuple of at most one, makes: those of its port, or
    * `Nothing` if it calls none.
    */
  type Request[P <: Tuple] = P match
    case EmptyTuple                  => Nothing
    case Port[?, q, ?] *: EmptyTuple => q

  /** The data of a single event type or of a tuple of them, as a union. */
  type Data[X] = X match
    case EventType[?, a, ?]      => a
    case EmptyTuple              => Nothing
    case EventType[?, a, ?] *: t => a | Data[t]

  extension [N <: String, T <: String, A, S, PN <: String, Q, R, M](
      automation: Automation[N, T, A, S, Port[PN, Q, R] *: EmptyTuple, Nothing, Nothing, NamedTuple.Empty, M]
  )
    /** Issues `command` after calling the port, with the input `input` builds from the triggering event, the state and
      * the port's response `R`, or skips the event with `None`.
      */
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def issues[I, E <: String, Sup <: AnyNamedTuple](command: Command[?, I, ?, ?, E, ?, Sup, M])(
        input: (Event[A, M], S, R) => Option[I]
    ): Issuing[N, T, A, S, Port[PN, Q, R] *: EmptyTuple, I, E, Sup, M] =
      // The response is the one the port's handler answered the request this automation built with
      val answered = (event: Event[A, M], state: S, response: Any) => input(event, state, response.asInstanceOf[R])
      Issuing(
        automation.name,
        automation.metadata,
        automation.triggers,
        automation.narrowedBy,
        automation.model,
        automation.call
      )(
        command,
        answered,
        drops = Nil,
        automation.givesUpAfter
      )

    /** Gives an event up that still fails once `after` has passed since its first try, as [[Issuing.givesUp]] does:
      * `.calls(Mailer)((event, state) => …).givesUp(after = 1.day)`.
      */
    def givesUp(
        after: FiniteDuration
    ): Automation[N, T, A, S, Port[PN, Q, R] *: EmptyTuple, Nothing, Nothing, NamedTuple.Empty, M] =
      Automation(
        automation.name,
        automation.metadata,
        automation.triggers,
        automation.narrowedBy,
        automation.model,
        automation.call,
        automation.issue,
        givesUpAfter = Some(after)
      )

  /** An automation being declared, before it knows what triggers it. */
  final class Named[N <: String, M] @publicInBinary private[grimm] (name: N, schema: Metadata[M]):
    /** Triggered by every event of `eventTypes`, a single event type or a tuple of them: `.triggeredBy(registered)`.
      */
    def triggeredBy[X](eventTypes: X)(using
        several: Several[X, EventType[?, ?, ?]]
    ): Triggered[N, EventType.Names[X], Data[X], M] =
      Triggered(name, schema, several.toList(eventTypes), narrowedBy = Nil)

    /** Triggered by the events of `eventTypes` that carry every bare tag of `tags`, a single bare tag type or a tuple
      * of them: `.triggeredBy(donated, Rare)`. Compiles only if every one of the event types declares every one of the
      * bare tag types, because otherwise what triggers it would match less than it says.
      */
    inline def triggeredBy[X, B](eventTypes: X, tags: B)(using
        several: Several[X, EventType[?, ?, ?]],
        bare: Several[B, BareTagType[?]]
    ): Triggered[N, EventType.Names[X], Data[X], M] =
      carried[Several.Tupled[X], Tuple.Union[Tuple.Map[Several.Tupled[B], BareTagType.Name]]]
      Triggered(name, schema, several.toList(eventTypes), bare.toList(tags))

  /** Fails to compile unless every event type of `Ts` declares every bare tag type named in `B`. The proofs are
    * summoned at once, as those that [[EventModel]] checks its commands by are, to stay within the compiler's limit of
    * successive inlines.
    */
  private inline def carried[Ts <: Tuple, B]: Unit =
    // Only their existence is the proof
    val _ = summonAll[Tuple.Map[Ts, [T] =>> Narrowed[EventType.Name[T], B, EventType.Tags[T]]]]

  /** Proof that the event type `E` declares every bare tag type named in `B`, which its tag type names `T` include. */
  @implicitNotFound(
    "The event type ${E} doesn't declare every bare tag type the automation is narrowed by, ${B}, so its trigger can't name both"
  )
  sealed trait Narrowed[E, B, T]

  object Narrowed:
    given [E, B, T] => (B <:< T) => Narrowed[E, B, T] = new Narrowed[E, B, T] {}

  /** What an automation reacts to and with what: what triggers it, and the decision model giving the state `S` it
    * reads, if any. It isn't an automation yet, until it calls a port, issues a command, or both.
    */
  sealed class Builder[N <: String, T <: String, A, S, M] @publicInBinary private[grimm] (
      name: N,
      schema: Metadata[M],
      triggers: List[EventType[?, ?, ?]],
      narrowedBy: List[BareTagType[?]],
      model: Option[DecisionModel.Bound[A, ?, S, M]]
  ):
    /** Calls `port` with the request `request` builds from the triggering event and the state, or skips the event with
      * `None` before the call: `.calls(Translator)((event, state) => Option.when(…)(…))`. That is an automation
      * already, which may go on to issue a command with the port's response.
      */
    def calls[PN <: String, Q, R](port: Port[PN, Q, R])(
        request: (Event[A, M], S) => Option[Q]
    ): Automation[N, T, A, S, Port[PN, Q, R] *: EmptyTuple, Nothing, Nothing, NamedTuple.Empty, M] =
      Automation(
        name,
        schema,
        triggers,
        narrowedBy,
        model,
        Some(Call(port, request)),
        issue = None,
        givesUpAfter = None
      )

    /** Issues `command` with the input `input` builds from the triggering event, the state and `()`, which stands for
      * the response of the port it doesn't call, or skips the event with `None`.
      */
    def issues[I, E <: String, Sup <: AnyNamedTuple](command: Command[?, I, ?, ?, E, ?, Sup, M])(
        input: (Event[A, M], S, Unit) => Option[I]
    ): Issuing[N, T, A, S, EmptyTuple, I, E, Sup, M] =
      val answered = (event: Event[A, M], state: S, _: Any) => input(event, state, ())
      Issuing(name, schema, triggers, narrowedBy, model, call = None)(
        command,
        answered,
        drops = Nil,
        givesUpAfter = None
      )

  /** An automation being declared that knows what triggers it, before it reads anything, which it may do once, with
    * either form of `reads`.
    */
  final class Triggered[N <: String, T <: String, A, M] @publicInBinary private[grimm] (
      name: N,
      schema: Metadata[M],
      triggers: List[EventType[?, ?, ?]],
      narrowedBy: List[BareTagType[?]]
  ) extends Builder[N, T, A, NamedTuple.Empty, M](name, schema, triggers, narrowedBy, model = None):
    /** The one decision model this automation reads, at the head and unguarded, with every parameter bound to a path
      * into the triggering event's data: `.reads(Registration)(event => (session = event.session, user = event.user))`.
      * A named model has its own read steps, and the automation that reads it can't add one.
      */
    def reads[P <: AnyNamedTuple, R <: AnyNamedTuple](model: DecisionModel[?, P, R, M])(
        bindings: Path[A, A] => NamedTuple.Map[DecisionModel.Values[P], [x] =>> Path[A, x]]
    ): Builder[N, T, A, DecisionModel.State[R], M] =
      Builder(name, schema, triggers, narrowedBy, Some(model.bind(bindings)))

    /** The one decision model this automation reads, declared inline and named after the automation, each read keyed by
      * a path into the triggering event's data: `.reads(event => (abstract = AbstractStatus.of(event.session)))`.
      */
    inline def reads[Ns <: Tuple, Vs <: Tuple](declare: Path[A, A] => NamedTuple.NamedTuple[Ns, Vs])(using
        read: Tuple.Union[Vs] <:< Read.Inline[A, M]
    ): Reading[N, T, A, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]], M] =
      Reading(name, schema, triggers, narrowedBy, DecisionModel.inline(name, Several.named(declare(Path.root))))

  /** An automation being declared that reads a model it declares inline, in the read steps so far, giving the state
    * `S`.
    */
  final class Reading[N <: String, T <: String, A, S <: AnyNamedTuple, M] @publicInBinary private[grimm] (
      name: N,
      schema: Metadata[M],
      triggers: List[EventType[?, ?, ?]],
      narrowedBy: List[BareTagType[?]],
      model: DecisionModel.Bound[A, ?, S, M]
  ) extends Builder[N, T, A, S, M](name, schema, triggers, narrowedBy, Some(model)):
    /** What this automation reads next, each read keyed by a path into the state of the read steps before it, or a
      * global projection read as it is: `.thenReads(state => (email = Contact.of(state.chair)))`. What it reads joins
      * that state, which the request, the input and a further read step get.
      *
      * Every read step reads up to the same head, and unguarded, as the first does: an event that changes any of it
      * after that conflicts with nothing. What has to hold when the issued command appends, the command reads itself.
      */
    inline def thenReads[Ns <: Tuple, Vs <: Tuple](declare: Path[S, S] => NamedTuple.NamedTuple[Ns, Vs])(using
        read: Tuple.Union[Vs] <:< Read.Inline[S, M]
    ): Reading[N, T, A, NamedTuple.Concat[S, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]]], M] =
      distinct["reads", Tuple.Concat[NamedTuple.Names[S], Ns]]
      following(Several.named(declare(Path.root)))

    @publicInBinary private[grimm] def following[R <: AnyNamedTuple](
        step: DecisionModel.ReadStep[M]
    ): Reading[N, T, A, R, M] = Reading(name, schema, triggers, narrowedBy, model.following(step))

  /** An automation that issues a command, before it knows the metadata the command is issued with. */
  final class Issuing[
      N <: String,
      T <: String,
      A,
      S,
      P <: Tuple,
      I,
      E <: String,
      Sup <: AnyNamedTuple,
      M
  ] @publicInBinary private[grimm] (
      name: N,
      schema: Metadata[M],
      triggers: List[EventType[?, ?, ?]],
      narrowedBy: List[BareTagType[?]],
      model: Option[DecisionModel.Bound[A, ?, S, M]],
      call: Option[Call[A, S, M]]
  )(
      command: Command[?, I, ?, ?, E, ?, Sup, M],
      input: (Event[A, M], S, Any) => Option[I],
      drops: List[Rejection[?]],
      givesUpAfter: Option[FiniteDuration]
  ):
    /** The rejections of its command that this automation drops, moving on past the event, a single one or a tuple of
      * them: `.drops(AbstractChanged)`. The event fails on any other and is tried again later.
      */
    def drops[X](rejections: X)(using several: Several[X, Rejection[?]]): Issuing[N, T, A, S, P, I, E, Sup, M] =
      Issuing(name, schema, triggers, narrowedBy, model, call)(command, input, several.toList(rejections), givesUpAfter)

    /** Gives an event up that still fails once `after` has passed since its first try: `.givesUp(after = 1.day)`. Only
      * a signal tells of it, so a failure that the application should record belongs in the port's response. An
      * automation that doesn't say so never gives up.
      *
      * The time doesn't count from when the event was appended, so each one is tried at least once, even if `after` is
      * zero.
      */
    def givesUp(after: FiniteDuration): Issuing[N, T, A, S, P, I, E, Sup, M] =
      Issuing(name, schema, triggers, narrowedBy, model, call)(command, input, drops, givesUpAfter = Some(after))

    /** The metadata the command is issued with, from the triggering event: `.metadata(_ => Author(user = None))`. */
    def metadata(metadata: Event[A, M] => M): Automation[N, T, A, S, P, I, E, Sup, M] =
      Automation(
        name,
        schema,
        triggers,
        narrowedBy,
        model,
        call,
        Some(Issue(command, input, drops, metadata)),
        givesUpAfter
      )
