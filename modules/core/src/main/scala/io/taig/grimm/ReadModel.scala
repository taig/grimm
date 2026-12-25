package io.taig.grimm

import io.taig.otter.Json

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.publicInBinary
import scala.compiletime.constValue
import scala.compiletime.error

/** Durable state kept up to date by a projection, one row per key of the tag types the projection is kept by, or one
  * row for a global projection, so the application can answer lookups. Its name is its projection's, `N`, and `K` is
  * what it is fetched by: a value of the kept-by tag type, or `Unit` for a global projection.
  *
  * A row is its key, the state as JSON through `schema`, and the position of the last event folded into it. Every
  * change to the declaration is a new `version`, but for its delivery and for which filters of a lookup are optional.
  *
  * Its lookups `L` are its members, each under its name: `Directory.bySlug`.
  */
final class ReadModel[N <: String, S, K, D <: Delivery, M, L <: AnyNamedTuple] private[grimm] (
    val projection: Projection[N, S, ?, M],
    val schema: Json[S],
    val version: Int,
    val delivery: D,
    val lookups: List[Lookup[N, K, S, ?, ?]]
) extends Selectable:
  type Fields = L

  /** The name, its projection's. */
  val name: N = projection.name

  /** The name and version, which identify the stored rows. */
  val id: ReadModel.Id = ReadModel.Id(name, version)

  /** The lookup named `name`, which `Fields` only offers for a lookup this read model declares. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  def selectDynamic(name: String): Lookup[N, K, S, ?, ?] =
    lookups.find(_.name == name).getOrElse(throw new NoSuchElementException(s"${this.name} has no lookup $name"))

  /** Declares the lookup `name`, unique among this read model's lookups and none of its other members:
    * `.lookup("bySlug")(state => Equal(state.slug, Slug.schema)).single`, or `.lookup("byRating")(state =>
    * (Equal(state.published, boolean), Descending(state.rating, int), Ascending(state.title, string))).paged`.
    */
  inline def lookup[LN <: String & Singleton](name: LN): ReadModel.Declaring[N, S, K, D, M, L, LN] =
    inline if constValue[Tuple.Contains[NamedTuple.Names[L], LN]] then
      error("The read model " + constValue[N] + " has two lookups named " + constValue[LN])
    else inline if constValue[Tuple.Contains[ReadModel.Members, LN]] then
      error("A lookup can't be named " + constValue[LN] + ", which is a member of every read model")
    else ReadModel.Declaring(this, name)

object ReadModel:
  /** A read model's identity: its name and version. */
  final case class Id(name: String, version: Int):
    /** Shown as `Agenda v1`. */
    val show: String = s"$name v$version"

  /** The name of a read model, from its type. */
  type Name[X] <: String = X match
    case ReadModel[n, ?, ?, ?, ?, ?] => n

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
  ] @publicInBinary private[ReadModel] (
      readModel: ReadModel[N, S, K, D, M, L],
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
  ] @publicInBinary private[ReadModel] (
      readModel: ReadModel[N, S, K, D, M, L],
      name: LN,
      parts: List[Lookup.Part[S]]
  ):
    /** Answered by the one row that matches, if any. */
    def single: ReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, Option]]] = answer(Lookup.Answer.Single)

    /** Answered by every row that matches, in order. */
    def list: ReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, List]]] = answer(Lookup.Answer.Every)

    /** Answered by the rows that match, in order, one page at a time. */
    def paged: ReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, Paged]]] = answer(Lookup.Answer.Pages)

    /** Answered by how many of the rows that match hold each element of a set, and, if asked, by the highest value
      * among them: `.counted(state => Per(state.topics, string).highest(state.changed, instant))`. It takes filters
      * only, as an ordering would decide nothing. [[Near]] is a filter as well, so it may be one of them, though its
      * rows are counted in no order.
      */
    inline def counted[E, C](
        counting: Path[S, S] => Lookup.Counting[S, E, C]
    ): ReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, Lookup.Counted[E, C]]]] =
      inline if constValue[Lookup.Ordered[P]] then
        error("The lookup " + constValue[LN] + " counts its rows, so it takes filters only, and no ordering")
      else answer(Lookup.Answer.Counts(counting(Path.root[S])))

    @publicInBinary private[grimm] def answer[Q[_]](
        answer: Lookup.Answer[S, Q]
    ): ReadModel[N, S, K, D, M, With[L, LN, Lookup[N, K, S, A, Q]]] =
      val filters = parts.collect { case filter: Lookup.Filter[S, ?] => filter }
      val orderings = parts.collect { case ordering: Lookup.Ordering[S] => ordering }
      ReadModel(
        readModel.projection,
        readModel.schema,
        readModel.version,
        readModel.delivery,
        readModel.lookups :+ Lookup(name, readModel, filters, orderings, answer)
      )

  /** The lookups `L` and one more, `X` named `LN`. */
  type With[L <: AnyNamedTuple, LN <: String, X] =
    NamedTuple.Concat[L, NamedTuple.NamedTuple[LN *: EmptyTuple, X *: EmptyTuple]]

/** How a read model is kept up to date. */
sealed trait Delivery

object Delivery:
  /** In the same commit as the append that writes its events, so a command followed by a fetch reads its own write. */
  case object Inline extends Delivery

  /** After the append, by a runner that catches it up from its checkpoint, so an append never waits for its folds. A
    * caller reads its own write by awaiting the position it wrote.
    */
  case object Async extends Delivery
