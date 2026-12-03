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
  final class Builder[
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
    /** The one decision model this command reads, with every parameter bound to a path into the input, with exactly the
      * parameter's shape: `.reads(Registration)(input => (session = input.session, user = input.user))`. Its query
      * becomes the append condition.
      */
    def reads[P <: AnyNamedTuple, R <: AnyNamedTuple](model: DecisionModel[?, P, R, M])(
        bindings: Path[I, I] => NamedTuple.Map[DecisionModel.Values[P], [x] =>> Path[I, x]]
    ): Builder[N, I, Rep, DecisionModel.State[R], E, Rej, Sup, M] =
      Builder(name, input, reply, metadata, Some(model.bind(bindings)), emits, rejects, supplies)

    /** The one decision model this command reads, declared inline and named after the command, each read keyed by a
      * path into the input, or a global projection read as it is: `.reads(input => (seats = Seats.of(input.session),
      * owner = UserIdentity.holder.of(input.identity), totals = Totals))`.
      */
    inline def reads[Ns <: Tuple, Vs <: Tuple](declare: Path[I, I] => NamedTuple.NamedTuple[Ns, Vs])(using
        read: Tuple.Union[Vs] <:< (Read.OfKey[I, ?, M] | GlobalProjection[?, ?, ?, M])
    ): Builder[N, I, Rep, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]], E, Rej, Sup, M] =
      val model = DecisionModel.inline[I, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]], M](
        name,
        Several.named(declare(Path.root))
      )
      Builder(name, input, reply, metadata, Some(model), emits, rejects, supplies)

    /** The event types `decide` may emit: `.emits(registered, voucherRedeemed)`. */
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
