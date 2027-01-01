package io.taig.grimm

import io.taig.otter.Json

import java.time.Instant
import scala.annotation.publicInBinary
import scala.collection.mutable.ListBuffer
import scala.compiletime.constValue
import scala.compiletime.error

/** Durable state kept up to date by a projection, one row per key of the tag types the projection is kept by, or one
  * row for a global projection, so the application can answer lookups. Its name is its projection's, `N`, and `K` is
  * what it is fetched by: a value of the kept-by tag type, or `Unit` for a global projection.
  *
  * A row is its key, the state as JSON through `schema`, and the position of the last event folded into it. Every
  * change to the declaration is a new `version`, a positive literal, but for its delivery and for which filters of a
  * lookup are optional.
  *
  * One with lookups is an object, and each of its lookups is a `val` in it, named after the `val`. Its type holds none
  * of them, so using one costs the compiler the same however many there are (ADR 0064):
  * {{{
  * object Directory extends ReadModel(Listing, listing, version = 1, Inline):
  *   val bySlug = lookup(state => Equal(state.slug, Slug.schema)).single
  *   val byRating = lookup(state => (Equal(state.published, boolean), Descending(state.rating, int))).paged
  * }}}
  * Inside the object, the members of every read model (`name`, `schema`, `version`, `id`, `projection`, `delivery`)
  * hide an outer value of the same name or clash with it, so such a value is written with its owner, as `Slug.schema`
  * is.
  *
  * One without lookups is a value: `readModel(Listing, listing, version = 1, Inline)`.
  */
abstract class ReadModel[N <: String, S, K, D <: Delivery, M](
    final val projection: Projection[N, S, K, ?, M],
    final val schema: Json[S],
    final val version: Int,
    final val delivery: D
)(using EventType.Positive[version.type]):
  /** The name, its projection's. */
  final val name: N = projection.name

  /** The name and version, which identify the stored rows. */
  final val id: ReadModel.Id = ReadModel.Id(name, version)

  /** The lookups declared so far, which are all of them once the object is initialized. */
  private val declared: ListBuffer[Lookup[N, K, S, ?, ?]] = ListBuffer.empty

  /** Its lookups, in the order they are declared. */
  final def lookups: List[Lookup[N, K, S, ?, ?]] = declared.toList

  /** Adds `lookup` after the ones declared so far. */
  final private[grimm] def declare(lookup: Lookup[N, K, S, ?, ?]): Unit =
    val _ = declared.append(lookup)

  /** Declares a lookup of this read model by its parts, from the state's root: one filter or ordering, or a tuple of
    * them. Every filter must hold, and each ordering decides between the rows that tie in those written before it.
    * [[Near]] takes no other ordering. How it answers ends the declaration, which is the whole right-hand side of a
    * `val` of this read model's object: `val bySlug = lookup(state => Equal(state.slug, Slug.schema)).single`.
    */
  final inline def lookup[P](parts: Path[S, S] => P)(using
      several: Several[P, Lookup.Part[S]]
  ): ReadModel.Answerable[this.type, N, S, K, D, P] =
    inline if constValue[Lookup.Nearness[Several.Tupled[P]]] && constValue[Lookup.Orderings[Several.Tupled[P]]] > 1
    then error("A lookup with a Near orders its rows by distance alone, so it takes no other ordering")
    else ReadModel.Answerable(this, several.toList(parts(Path.root[S])))

object ReadModel:
  /** A read model's identity: its name and version. */
  final case class Id(name: String, version: Int):
    /** Shown as `Agenda v1`. */
    val show: String = s"$name v$version"

  /** The name of a read model, from its type. */
  type Name[X] <: String = X match
    case ReadModel[n, ?, ?, ?, ?] => n

  /** What a read model is besides an object of its own, from its type. */
  type Base[X] = X match
    case ReadModel[n, s, k, d, m] => ReadModel[n, s, k, d, m]

  /** A lookup of the read model `R` with its parts, one or a tuple of them, of the type `P`, before its answer. */
  final class Answerable[R, N <: String, S, K, D <: Delivery, P] @publicInBinary private[grimm] (
      readModel: ReadModel[N, S, K, D, ?],
      parts: List[Lookup.Part[S]]
  ):
    private val filters: List[Lookup.Filter[S, ?]] = parts.collect { case filter: Lookup.Filter[S, ?] => filter }

    private val orderings: List[Lookup.Ordering[S]] = parts.collect { case ordering: Lookup.Ordering[S] => ordering }

    /** Answered by the one row that matches, if any. */
    inline def single: Lookup[N, K, S, Lookup.Arguments[P], Option] = answer(LookupName.of[R], Lookup.Answer.Single)

    /** Answered by every row that matches, in order. */
    inline def list: Lookup[N, K, S, Lookup.Arguments[P], List] = answer(LookupName.of[R], Lookup.Answer.Every)

    /** Answered by the rows that match, in order, one page at a time. */
    inline def paged: Lookup[N, K, S, Lookup.Arguments[P], Paged] = answer(LookupName.of[R], Lookup.Answer.Pages)

    /** Answered by how many of the rows that match hold each element of a set, and, if asked, by the highest value
      * among them: `.counted(state => Per(state.topics, string).highest(state.changed, instant))`. It takes filters
      * only, as an ordering would decide nothing. [[Near]] is a filter as well, so it may be one of them, though its
      * rows are counted in no order.
      */
    inline def counted[E, C](
        counting: Path[S, S] => Lookup.Counting[S, E, C]
    ): Lookup[N, K, S, Lookup.Arguments[P], Lookup.Counted[E, C]] =
      inline if constValue[Lookup.Ordered[Several.Tupled[P]]] then
        error("A lookup that counts its rows takes filters only, and no ordering")
      else answer(LookupName.of[R], Lookup.Answer.Counts(counting(Path.root[S])))

    /** Answered by the rows that are due, the most urgent first, one page at a time: those whose instant at `at` isn't
      * later than a given time, which the lookup takes after the arguments of its filters. That instant decides between
      * the rows that tie in the orderings, the earliest first, and nothing but the key decides after it. An instant
      * that may be absent doesn't compile, as a row without one would never be due.
      *
      * `lookup(open => Descending(open.priority, int)).due(open => open.due)` finds what has the highest priority
      * first, and of that what has been due the longest.
      */
    inline def due(at: Path[S, S] => Path[S, Instant]): Lookup.Due[N, K, S, Lookup.Timed[S, P], D] =
      inline if constValue[Lookup.Nearness[Several.Tupled[P]]] then
        error("A lookup with a Near orders its rows by distance alone, so it takes no other ordering")
      else due(LookupName.of[R], at(Path.root[S]))

    @publicInBinary private[grimm] def due(
        name: String,
        at: Path[S, Instant]
    ): Lookup.Due[N, K, S, Lookup.Timed[S, P], D] =
      declared(Lookup.Due(name, readModel, filters, orderings, Lookup.DueBy(at)))

    @publicInBinary private[grimm] def answer[Q[_]](
        name: String,
        answer: Lookup.Answer[S, Q]
    ): Lookup[N, K, S, Lookup.Arguments[P], Q] =
      declared(Lookup(name, readModel, filters, orderings, answer))

    /** `lookup`, which the read model knows from now on. */
    private def declared[L <: Lookup[N, K, S, ?, ?]](lookup: L): L =
      readModel.declare(lookup)
      lookup

/** How a read model is kept up to date. */
sealed trait Delivery

object Delivery:
  /** In the same commit as the append that writes its events, so a command followed by a fetch reads its own write. */
  case object Inline extends Delivery

  /** After the append, by a runner that catches it up from its checkpoint, so an append never waits for its folds. A
    * caller reads its own write by awaiting the position it wrote.
    */
  case object Async extends Delivery
