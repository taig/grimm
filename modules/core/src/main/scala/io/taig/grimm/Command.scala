package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JsonComponent

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary

/** A command accepted with `events`, possibly none, and a `reply`. */
final case class Accept[+E <: String, +Rep](events: List[Emitted[E]], reply: Rep)

/** A command: a permanent literal name `N`, the type `I` of its input and `Rep` of its reply, the state `S` of the one
  * decision model it reads, the event types `E` it may emit, the rejections `Rej` it may return and the values `Sup` it
  * is supplied. Only `decide` is a function. The type of its reply follows from it, and the rest of its signature from
  * the declaration.
  *
  * It is all that a store needs to execute it. A command that has scenarios is given its [[schemas]] on top.
  */
sealed class Command[
    N <: String,
    I,
    Rep,
    S,
    E <: String,
    Rej <: Rejected[String],
    Sup <: AnyNamedTuple,
    M
] private[grimm] (
    val name: N,
    val metadata: Metadata[M],
    val model: Option[DecisionModel.Bound[I, ?, S, M]],
    val emits: List[EventType[?, ?, ?]],
    val rejects: List[Rejection[?]],
    val supplies: List[(String, Supply[?])],
    val decide: (I, S, Sup, M) => Either[Rej, Accept[E, Rep]]
):
  /** This command with the schemas of its input and its reply, which its scenarios write both through:
    * `.schemas(input = createConference, reply = ConferenceId.schema)`. They end its declaration, so that a stored
    * scenario finds them by the command's name.
    */
  def schemas[Answer >: Rep](
      input: Json[I],
      reply: Json[Answer]
  ): Command.WithSchemas[N, I, Answer, S, E, Rej, Sup, M] =
    Command.WithSchemas(name, metadata, model, emits, rejects, supplies, decide, input, reply)

  /** This command with the schema of its input, for one whose reply is `Unit`. */
  def schemas(input: Json[I])(using
      @implicitNotFound("The command replies with ${Rep}, so it is given the schema of its reply as well: reply = …")
      unit: Rep <:< Unit
  ): Command.WithSchemas[N, I, Unit, S, E, Rej, Sup, M] =
    val decide = unit.liftCo[[Answer] =>> (I, S, Sup, M) => Either[Rej, Accept[E, Answer]]](this.decide)
    Command.WithSchemas(name, metadata, model, emits, rejects, supplies, decide, input, JsonComponent.RNil)

object Command:
  /** A command that is given the schemas of its input and its reply, so it can have scenarios, which hold both as JSON.
    */
  final class WithSchemas[
      N <: String,
      I,
      Rep,
      S,
      E <: String,
      Rej <: Rejected[String],
      Sup <: AnyNamedTuple,
      M
  ] private[grimm] (
      name: N,
      metadata: Metadata[M],
      model: Option[DecisionModel.Bound[I, ?, S, M]],
      emits: List[EventType[?, ?, ?]],
      rejects: List[Rejection[?]],
      supplies: List[(String, Supply[?])],
      decide: (I, S, Sup, M) => Either[Rej, Accept[E, Rep]],
      val input: Json[I],
      val reply: Json[Rep]
  ) extends Command[N, I, Rep, S, E, Rej, Sup, M](name, metadata, model, emits, rejects, supplies, decide)

  /** The name of a command. */
  type Name[X] <: String = X match
    case Command[n, ?, ?, ?, ?, ?, ?, ?] => n

  /** The names of the event types a command may emit, as a union. */
  type Emits[X] <: String = X match
    case Command[?, ?, ?, ?, e, ?, ?, ?] => e

  /** The type of the command `X` as a store executes it: without its schemas, whether it is given them or not. */
  type Executable[X] = X match
    case Command[n, i, a, s, e, r, v, m] => Command[n, i, a, s, e, r, v, m]

  /** A command being declared that takes an `I`, before it has a name. */
  final class Unnamed[I] private[grimm]:
    def apply[N <: String & Singleton, M](name: N)(using metadata: Metadata[M]): Named[N, I, M] = Named(name, metadata)

  /** A command being declared, before it has a `decide`. */
  sealed class Builder[
      N <: String,
      I,
      S,
      E <: String,
      Rej <: Rejected[String],
      Sup <: AnyNamedTuple,
      M
  ] @publicInBinary private[grimm] (
      name: N,
      metadata: Metadata[M],
      model: Option[DecisionModel.Bound[I, ?, S, M]],
      emits: List[EventType[?, ?, ?]],
      rejects: List[Rejection[?]],
      supplies: List[(String, Supply[?])]
  ):
    /** The event types `decide` may emit: `.emits(registered, voucherRedeemed)`. The compiler holds `decide` to their
      * names, and the interpreter to the event types themselves: an event of another one of the same name is a
      * [[ForeignEvent]].
      */
    def emits[X](types: X)(using
        several: Several[X, EventType[?, ?, ?]]
    ): Builder[N, I, S, EventType.Names[X], Rej, Sup, M] =
      Builder(name, metadata, model, several.toList(types), rejects, supplies)

    /** The rejections `decide` may return, alone or in groups, which may hold further groups: `.rejects(SessionFull,
      * Chairing.refusals)`. One that several groups hold counts once.
      */
    def rejects[X](rejections: X)(using
        group: Rejection.Group[X]
    ): Builder[N, I, S, E, Rejection.Values[X], Sup, M] =
      // A rejection is only equal to itself, so two of one name are both kept, which `EventModel#validate` finds
      Builder(name, metadata, model, emits, group.toList(rejections).distinct, supplies)

    /** The values the runtime supplies, by name: `.supplies((now = now, registration = fresh(registrationId)))`. */
    inline def supplies[Ns <: Tuple, Vs <: Tuple](values: NamedTuple.NamedTuple[Ns, Vs])(using
        supply: Tuple.Union[Vs] <:< Supply[?]
    ): Builder[N, I, S, E, Rej, NamedTuple.NamedTuple[Ns, Tuple.Map[Vs, Supply.Value]], M] =
      Builder(name, metadata, model, emits, rejects, Several.named(values))

    /** What the command decides for an input, the state it reads, the values it is supplied and the caller's metadata:
      * one of the rejections it lists, or acceptance, with events of the types it emits and a reply, whose type `Rep`
      * is the command's.
      */
    def decide[Rep](
        decide: (I, S, Sup, M) => Either[Rej, Accept[E, Rep]]
    ): Command[N, I, Rep, S, E, Rej, Sup, M] =
      Command(name, metadata, model, emits, rejects, supplies, decide)

  /** A command being declared, before it reads anything, which it may do once, with either form of `reads`. */
  final class Named[N <: String, I, M] @publicInBinary private[grimm] (
      name: N,
      metadata: Metadata[M]
  ) extends Builder[N, I, NamedTuple.Empty, Nothing, Nothing, NamedTuple.Empty, M](
        name,
        metadata,
        model = None,
        emits = Nil,
        rejects = Nil,
        supplies = Nil
      ):
    /** The one decision model this command reads, with every parameter bound to a path into the input, with exactly the
      * parameter's shape: `.reads(Registration)(input => (session = input.session, user = input.user))`. What every
      * step of it selects becomes the append condition. A named model has its own steps, and the command that reads it
      * can't add one.
      */
    def reads[P <: AnyNamedTuple, R <: AnyNamedTuple](model: DecisionModel[?, P, R, M])(
        bindings: Path[I, I] => NamedTuple.Map[DecisionModel.Values[P], [x] =>> Path[I, x]]
    ): Builder[N, I, DecisionModel.State[R], Nothing, Nothing, NamedTuple.Empty, M] =
      Builder(name, metadata, Some(model.bind(bindings)), emits = Nil, rejects = Nil, supplies = Nil)

    /** The one decision model this command reads, declared inline and named after the command, each read keyed by a
      * path into the input, or a global projection read as it is: `.reads(input => (seats = Seats.of(input.session),
      * owner = UserIdentity.holder.of(input.identity), totals = Totals))`.
      */
    inline def reads[Ns <: Tuple, Vs <: Tuple](declare: Path[I, I] => NamedTuple.NamedTuple[Ns, Vs])(using
        read: Tuple.Union[Vs] <:< Read.Inline[I, M]
    ): Reading[N, I, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]], M] =
      Reading(name, metadata, DecisionModel.inline(name, Several.named(declare(Path.root))))

  /** A command being declared that reads a model it declares inline, in the steps so far, giving the state `S`. */
  final class Reading[N <: String, I, S <: AnyNamedTuple, M] @publicInBinary private[grimm] (
      name: N,
      metadata: Metadata[M],
      model: DecisionModel.Bound[I, ?, S, M]
  ) extends Builder[N, I, S, Nothing, Nothing, NamedTuple.Empty, M](
        name,
        metadata,
        Some(model),
        emits = Nil,
        rejects = Nil,
        supplies = Nil
      ):
    /** What this command reads next, each read keyed by a path into the state of the steps before it, or a global
      * projection read as it is: `.thenReads(state => (conference = ConferenceStatus.of(state.seats.conference)))`.
      * What it reads joins that state, which `decide` and a further step get.
      *
      * Every step reads up to the same head, and the append condition holds what each of them read: if an event changes
      * any of it before the append, the command reads and decides again.
      */
    inline def thenReads[Ns <: Tuple, Vs <: Tuple](declare: Path[S, S] => NamedTuple.NamedTuple[Ns, Vs])(using
        read: Tuple.Union[Vs] <:< Read.Inline[S, M]
    ): Reading[N, I, NamedTuple.Concat[S, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]]], M] =
      distinct["reads", Tuple.Concat[NamedTuple.Names[S], Ns]]
      following(Several.named(declare(Path.root)))

    @publicInBinary private[grimm] def following[T <: AnyNamedTuple](
        step: DecisionModel.ReadStep[M]
    ): Reading[N, I, T, M] = Reading(name, metadata, model.following(step))
