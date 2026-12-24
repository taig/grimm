package io.taig.grimm

import io.taig.otter.Json

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.publicInBinary

/** A command accepted with `events`, possibly none, and a `reply`. */
final case class Accept[+E <: String, +Rep](events: List[Emitted[E]], reply: Rep)

/** A command: a permanent literal name `N`, its input `I` and reply `Rep`, the state `S` of the one decision model it
  * reads, the event types `E` it may emit, the rejections `Rej` it may return and the values `Sup` it is supplied. Only
  * `decide` is a function, and its signature follows from the rest.
  */
final class Command[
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
    val input: Json[I],
    val reply: Json[Rep],
    val metadata: Metadata[M],
    val model: Option[DecisionModel.Bound[I, ?, S, M]],
    val emits: List[EventType[?, ?, ?]],
    val rejects: List[Rejection[?]],
    val supplies: List[(String, Supply[?])],
    val decide: (I, S, Sup, M) => Either[Rej, Accept[E, Rep]]
)

object Command:
  /** The name of a command. */
  type Name[X] <: String = X match
    case Command[n, ?, ?, ?, ?, ?, ?, ?] => n

  /** The names of the event types a command may emit, as a union. */
  type Emits[X] <: String = X match
    case Command[?, ?, ?, ?, e, ?, ?, ?] => e

  /** A command being declared, before it has a `decide`. */
  sealed class Builder[
      N <: String,
      I,
      Rep,
      S,
      E <: String,
      Rej <: Rejected[String],
      Sup <: AnyNamedTuple,
      M
  ] @publicInBinary private[grimm] (
      name: N,
      input: Json[I],
      reply: Json[Rep],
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
    ): Builder[N, I, Rep, S, EventType.Names[X], Rej, Sup, M] =
      Builder(name, input, reply, metadata, model, several.toList(types), rejects, supplies)

    /** The rejections `decide` may return: `.rejects(SessionFull, ScheduleOverlap)`. */
    def rejects[X](rejections: X)(using
        several: Several[X, Rejection[?]]
    ): Builder[N, I, Rep, S, E, Rejection.Values[X], Sup, M] =
      Builder(name, input, reply, metadata, model, emits, several.toList(rejections), supplies)

    /** The values the runtime supplies, by name: `.supplies((now = now, registration = fresh(registrationId)))`. */
    inline def supplies[Ns <: Tuple, Vs <: Tuple](values: NamedTuple.NamedTuple[Ns, Vs])(using
        supply: Tuple.Union[Vs] <:< Supply[?]
    ): Builder[N, I, Rep, S, E, Rej, NamedTuple.NamedTuple[Ns, Tuple.Map[Vs, Supply.Value]], M] =
      Builder(name, input, reply, metadata, model, emits, rejects, Several.named(values))

    def decide(
        decide: (I, S, Sup, M) => Either[Rej, Accept[E, Rep]]
    ): Command[N, I, Rep, S, E, Rej, Sup, M] =
      Command(name, input, reply, metadata, model, emits, rejects, supplies, decide)

  /** A command being declared, before it reads anything, which it may do once, with either form of `reads`. */
  final class Named[N <: String, I, Rep, M] @publicInBinary private[grimm] (
      name: N,
      input: Json[I],
      reply: Json[Rep],
      metadata: Metadata[M]
  ) extends Builder[N, I, Rep, NamedTuple.Empty, Nothing, Nothing, NamedTuple.Empty, M](
        name,
        input,
        reply,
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
    ): Builder[N, I, Rep, DecisionModel.State[R], Nothing, Nothing, NamedTuple.Empty, M] =
      Builder(name, input, reply, metadata, Some(model.bind(bindings)), emits = Nil, rejects = Nil, supplies = Nil)

    /** The one decision model this command reads, declared inline and named after the command, each read keyed by a
      * path into the input, or a global projection read as it is: `.reads(input => (seats = Seats.of(input.session),
      * owner = UserIdentity.holder.of(input.identity), totals = Totals))`.
      */
    inline def reads[Ns <: Tuple, Vs <: Tuple](declare: Path[I, I] => NamedTuple.NamedTuple[Ns, Vs])(using
        read: Tuple.Union[Vs] <:< Read.Inline[I, M]
    ): Reading[N, I, Rep, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]], M] =
      Reading(name, input, reply, metadata, DecisionModel.inline(name, Several.named(declare(Path.root))))

  /** A command being declared that reads a model it declares inline, in the steps so far, giving the state `S`. */
  final class Reading[N <: String, I, Rep, S <: AnyNamedTuple, M] @publicInBinary private[grimm] (
      name: N,
      input: Json[I],
      reply: Json[Rep],
      metadata: Metadata[M],
      model: DecisionModel.Bound[I, ?, S, M]
  ) extends Builder[N, I, Rep, S, Nothing, Nothing, NamedTuple.Empty, M](
        name,
        input,
        reply,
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
    ): Reading[N, I, Rep, NamedTuple.Concat[S, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]]], M] =
      distinct["reads", Tuple.Concat[NamedTuple.Names[S], Ns]]
      following(Several.named(declare(Path.root)))

    @publicInBinary private[grimm] def following[T <: AnyNamedTuple](
        step: DecisionModel.ReadStep[M]
    ): Reading[N, I, Rep, T, M] = Reading(name, input, reply, metadata, model.following(step))
