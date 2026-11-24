package io.taig.grimm

import io.taig.otter.Json

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.publicInBinary
import scala.compiletime.constValueTuple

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
    /** The one decision model this command reads, bound to its input. Its query becomes the append condition. */
    def reads[S2](model: DecisionModel.Bound[I, ?, S2, M]): Builder[N, I, Rep, S2, E, Rej, Sup, M] =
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
      val names = constValueTuple[Ns].toList.map(_.toString)
      Builder(
        name,
        input,
        reply,
        metadata,
        model,
        emits,
        rejects,
        names.zip(Several.elements(values.toTuple).map(supply))
      )

    def decide(
        decide: (I, S, Sup, M) => Either[Rej, Accept[E, Rep]]
    ): Command[N, I, Rep, S, E, Rej, Sup, M] =
      Command(name, input, reply, metadata, model, emits, rejects, supplies, decide)
