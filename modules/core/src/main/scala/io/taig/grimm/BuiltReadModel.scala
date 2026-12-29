package io.taig.grimm

import io.taig.otter.Json

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.publicInBinary
import scala.compiletime.constValue
import scala.compiletime.error

/** A read model whose lookups `L` are declared one after the other on a value, each a member under its name. It is the
  * form that a [[ReadModel]]'s object replaces (ADR 0064), and is gone once nothing uses it anymore (#167).
  */
final class BuiltReadModel[N <: String, S, K, D <: Delivery, M, L <: AnyNamedTuple] private[grimm] (
    projection: Projection[N, S, K, ?, M],
    schema: Json[S],
    version: Int,
    delivery: D,
    declared: List[Lookup[N, K, S, ?, ?]]
)(using EventType.Positive[version.type])
    extends ReadModel[N, S, K, D, M](projection, schema, version, delivery),
      Selectable:
  type Fields = L

  declared.foreach(declare)

  /** The lookup named `name`, which `Fields` only offers for a lookup this read model declares. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  def selectDynamic(name: String): Lookup[N, K, S, ?, ?] =
    lookups.find(_.name == name).getOrElse(throw new NoSuchElementException(s"${this.name} has no lookup $name"))

  /** Declares the lookup `name`, unique among this read model's lookups and none of its other members:
    * `.lookup("bySlug")(state => Equal(state.slug, Slug.schema)).single`, or `.lookup("byRating")(state =>
    * (Equal(state.published, boolean), Descending(state.rating, int), Ascending(state.title, string))).paged`.
    */
  inline def lookup[LN <: String & Singleton](name: LN): BuiltReadModel.Declaring[N, S, K, D, M, L, LN] =
    inline if constValue[Tuple.Contains[NamedTuple.Names[L], LN]] then
      error("The read model " + constValue[N] + " has two lookups named " + constValue[LN])
    else inline if constValue[Tuple.Contains[BuiltReadModel.Members, LN]] then
      error("A lookup can't be named " + constValue[LN] + ", which is a member of every read model")
    else BuiltReadModel.Declaring(this, name)

object BuiltReadModel:
  /** What a lookup can't be named, because a read model has a member of that name already, its own or inherited, which
    * a member selection would find instead.
    */
  type Members = (
      "projection",
      "schema",
      "version",
      "delivery",
      "lookups",
      "name",
      "id",
      "selectDynamic",
      "lookup",
      "toString",
      "hashCode",
      "equals",
      "getClass",
      "eq",
      "ne",
      "wait",
      "notify",
      "notifyAll",
      "synchronized",
      "isInstanceOf",
      "asInstanceOf"
  )

  /** A lookup named `LN` of `readModel`, before its parts. */
  final class Declaring[
      N <: String,
      S,
      K,
      D <: Delivery,
      M,
      L <: AnyNamedTuple,
      LN <: String
  ] @publicInBinary private[BuiltReadModel] (
      readModel: BuiltReadModel[N, S, K, D, M, L],
      name: LN
  ):
    /** Its parts, from the state's root: one filter or ordering, or a tuple of them. Every filter must hold, and each
      * ordering decides between the rows that tie in those written before it. [[Near]] takes no other ordering.
      */
    inline def apply[P](parts: Path[S, S] => P)(using
        several: Several[P, Lookup.Part[S]]
    ): Filtered[N, S, K, D, M, L, LN, Lookup.Arguments[P], Several.Tupled[P]] =
      inline if constValue[Lookup.Nearness[Several.Tupled[P]]] && constValue[Lookup.Orderings[Several.Tupled[P]]] > 1
      then
        error(
          "The lookup " + constValue[LN] +
            " has a Near, which orders its rows by distance alone, so it takes no other ordering"
        )
      else Filtered(readModel, name, several.toList(parts(Path.root[S])))

  /** A lookup named `LN` of `readModel` with its parts, of the types `P`, taking the arguments `A`, before its answer.
    */
  final class Filtered[
      N <: String,
      S,
      K,
      D <: Delivery,
      M,
      L <: AnyNamedTuple,
      LN <: String,
      A,
      P <: Tuple
  ] @publicInBinary private[BuiltReadModel] (
      readModel: BuiltReadModel[N, S, K, D, M, L],
      name: LN,
      parts: List[Lookup.Part[S]]
  ):
    /** Answered by the one row that matches, if any. */
    def single: BuiltReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, Option]]] = answer(Lookup.Answer.Single)

    /** Answered by every row that matches, in order. */
    def list: BuiltReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, List]]] = answer(Lookup.Answer.Every)

    /** Answered by the rows that match, in order, one page at a time. */
    def paged: BuiltReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, Paged]]] = answer(Lookup.Answer.Pages)

    /** Answered by how many of the rows that match hold each element of a set, and, if asked, by the highest value
      * among them: `.counted(state => Per(state.topics, string).highest(state.changed, instant))`. It takes filters
      * only, as an ordering would decide nothing. [[Near]] is a filter as well, so it may be one of them, though its
      * rows are counted in no order.
      */
    inline def counted[E, C](
        counting: Path[S, S] => Lookup.Counting[S, E, C]
    ): BuiltReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, Lookup.Counted[E, C]]]] =
      inline if constValue[Lookup.Ordered[P]] then
        error("The lookup " + constValue[LN] + " counts its rows, so it takes filters only, and no ordering")
      else answer(Lookup.Answer.Counts(counting(Path.root[S])))

    @publicInBinary private[grimm] def answer[Q[_]](
        answer: Lookup.Answer[S, Q]
    ): BuiltReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, Q]]] =
      BuiltReadModel(
        readModel.projection,
        readModel.schema,
        readModel.version,
        readModel.delivery,
        readModel.lookups :+ Lookup.of(name, readModel, parts, answer)
      )(using EventType.Positive.proven)

  /** The lookups `L` and one more, `X` named `LN`. */
  type With[L <: AnyNamedTuple, LN <: String, X] =
    NamedTuple.Concat[L, NamedTuple.NamedTuple[LN *: EmptyTuple, X *: EmptyTuple]]
