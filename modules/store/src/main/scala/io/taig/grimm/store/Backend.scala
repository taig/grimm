package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Resource
import cats.effect.Sync
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import io.taig.grimm.Delivery
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel

import scala.annotation.tailrec

/** The port a store's backend implements: events as JSON, in one total order, the rows of the read models it is built
  * with, and the registry of every read model version stored.
  *
  * Every append takes one store-wide lock, so positions are commit order: once [[head]] returns `p`, no event at or
  * below `p` ever appears.
  */
trait Backend[F[_]]:
  /** The position of the last event appended, or [[Position.start]] while there is none. */
  def head: F[Position]

  /** The events `query` selects whose positions are after `after` and at most `upTo`, in position order, as they are
    * stored: their personal values encrypted. Read up to a head, it returns the same events every time.
    */
  def read(query: Query, after: Position, upTo: Position): Stream[F, StoredEvent]

  /** Appends `events` in order, after every event stored, unless `condition` selects an event: then it appends nothing
    * and returns [[Backend.Conflict]]. Without a condition, it always appends. An id that is stored already, or that
    * occurs twice in `events`, is a [[Defect]] raised in `F`.
    *
    * Under the same lock and in the same commit, it folds the appended events, revealed by the reveal pass, into every
    * inline read model that handles one of them, by [[Backend.ReadModel.fold]], and moves its checkpoint to the last of
    * them. A fold that fails is a [[Defect.Unfoldable]] raised in `F`, and nothing is appended. Every inline read model
    * was [[register]]ed before.
    */
  def append(
      events: NonEmptyList[NewEvent],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, NonEmptyList[Position]]]

  /** The state of the row of the read model `id` at `key`, one printed value per kept-by tag type, if any event was
    * folded into it.
    */
  def get(id: ReadModel.Id, key: List[String]): F[Option[Json]]

  /** The rows of the read model `id` that its lookup named `lookup` matches with `arguments`, one per filter in the
    * order they are declared, in the lookup's order: at most `limit` of them, and only those past `after` in that
    * order.
    *
    * A row matches a filter by its derived column for the filter's path, and a row whose column holds no value matches
    * no argument:
    *
    *   - [[io.taig.grimm.Lookup.Kind.Equal]]: the column holds a value equal to the argument as JSON
    *   - [[io.taig.grimm.Lookup.Kind.Range]]: the column's scalar lies within the argument's bounds, `{"lower":
    *     {"value": …, "inclusive": …} | null, "upper": … | null}`, compared by [[Backend.values]]
    *   - [[io.taig.grimm.Lookup.Kind.Contains]]: the column holds an array with an element equal to the argument
    *   - [[io.taig.grimm.Lookup.Kind.Near]]: the column's point, `[x, y, z]`, lies within the argument, `{"center": [x,
    *     y, z], "within": …, "margin": …}`: its [[Sphere.chord]] from the center is at most `within`. Every point
    *     within differs from the center by at most `margin` in each coordinate, which an index may use to narrow the
    *     rows down before it computes a chord
    *   - [[io.taig.grimm.Lookup.Kind.Overlaps]]: the column's span, `{"start": …, "end": …}`, which starts before it
    *     ends, overlaps the argument's bounds, `{"lower": {"value": …, "inclusive": …} | null, "upper": … | null}`: it
    *     starts before the upper bound, or at it if that is inclusive, and ends after the lower bound. Bounds that hold
    *     no instant are always written with two equal, exclusive values, and overlap nothing
    *
    * Rows come in the order of the ordering's column by [[Backend.values]], ascending or descending, rows without a
    * value last, and then by their keys by [[Backend.keys]] in the same direction. A nearness part, which is a filter
    * and the ordering at once, orders by the [[Sphere.chord]] between each row's point and its argument's center,
    * nearest first, then by the keys ascending. Without an ordering, rows come in the ascending order of their keys.
    *
    * A row comes past `after` if it comes after a row whose ordering's value is `after`'s and whose key is `after`'s:
    * for a nearness ordering, `after`'s value is a point, `[x, y, z]`, whose chord from the center the row's is
    * compared with.
    */
  def lookup(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Json],
      after: Option[Backend.After],
      limit: Option[Int]
  ): F[List[Backend.Row]]

  /** Every read model version stored, declared or not, in no particular order. */
  def versions: F[List[Backend.Version]]

  /** Stores `readModel`'s version with its fingerprint, without rows, at the start and not current, unless it is stored
    * already.
    */
  def register(readModel: Backend.ReadModel): F[Unit]

  /** Folds every event `readModel` handles after its version's checkpoint, up to `upTo`, into its rows, each batch
    * revealed by the reveal pass first, and moves the checkpoint to `upTo`, even if nothing matched. Its version is
    * [[register]]ed. The checkpoint never moves back, and the fold-once rule holds, so a catch-up racing another one,
    * or an append, folds no event twice.
    */
  def catchUp(readModel: Backend.ReadModel, upTo: Position): F[Unit]

  /** Makes `readModel`'s version the current one of its name, so the read model's view shows it, and drops every other
    * stored version of that name, all in one step. Its version is [[register]]ed. What the application's own objects
    * depend on is never replaced or dropped, but refused as a [[Defect.InUse]], leaving everything as it was.
    */
  def replace(readModel: Backend.ReadModel): F[Unit]

object Backend:
  /** An append's condition selected an event, so nothing was appended. */
  case object Conflict

  type Conflict = Conflict.type

  /** The reveal pass: a batch of stored events with every personal value in its plaintext form, decrypted or shredded,
    * fetching the keys of the whole batch at once. A backend runs it on every batch it folds, inside an append and in a
    * catch-up, never caching a key from one batch to the next, so a key destroyed in between shreds the next batch.
    */
  type Reveal[F[_]] = Chunk[StoredEvent] => F[Chunk[StoredEvent]]

  /** How a store builds what it is acquired over: its `keys`, which its personal values are encrypted under, and its
    * backend, opened with the read models it keeps, derived once from the event model by the store, and the reveal pass
    * over those keys. A store acquires its key store first, and every key read goes through that one, never through the
    * backend's connections (ADR 0005).
    */
  final class Factory[F[_]](
      val keys: Resource[F, KeyStore[F]],
      val open: (List[ReadModel], Reveal[F]) => Resource[F, Backend[F]]
  ):
    /** This factory, its backends changed by `f`. */
    def map(f: Backend[F] => Backend[F]): Factory[F] =
      Factory(keys, (readModels, reveal) => open(readModels, reveal).map(f))

    /** The backend alone, keeping no read models, over this factory's keys. */
    def backend(using Sync[F]): Resource[F, Backend[F]] =
      keys.flatMap(keys => open(Nil, Encryption.reveal(keys)))

  /** A read model version as the registry stores it: its `fingerprint`, the `checkpoint` up to which every event is
    * folded into its rows, and whether it is the `current` one of its name, which at most one version is.
    */
  final case class Version(
      id: io.taig.grimm.ReadModel.Id,
      fingerprint: Fingerprint,
      checkpoint: Position,
      current: Boolean
  )

  /** A row of a read model: its `key`, one printed value per kept-by tag type, its state as JSON, and the position of
    * the last event folded into it.
    */
  final case class Row(key: List[String], state: Json, position: Position)

  /** A row as a fold wrote it, with its derived `columns` by path: each value the row's state holds there, written as
    * JSON. A column without a value is missing.
    */
  final case class Folded(row: Row, columns: Map[List[String], Json])

  /** A lookup as a backend answers it: its `name`, its filters, in the order their arguments come, and its ordering, if
    * any, which a nearness part is among the filters as well.
    */
  final case class Lookup(name: String, filters: List[Part], ordering: Option[Part]):
    /** The filters and then the ordering, unless it is one of them. */
    def parts: List[Part] = filters ++ ordering.filterNot(filters.contains)

    /** The index of the argument the ordering measures distances from, if it is a filter as well, as a nearness part
      * is.
      */
    def measuredFrom: Option[Int] = ordering.map(filters.indexOf).filter(_ >= 0)

  /** A part of the lookup kind `kind` over the derived column at `column`, the path into the state it is named after.
    */
  final case class Part(kind: io.taig.grimm.Lookup.Kind, column: List[String])

  /** A derived column: the path into the state it is named after, and what its values are. */
  final case class Column(path: List[String], holds: Holds)

  /** What a derived column's values are: a scalar, if its schema writes one JSON type that has an order, a point or a
    * span, which a nearness or an overlap part reads, or any other JSON, which is only ever compared for equality.
    */
  enum Holds:
    /** Text, compared code point by code point. */
    case Text

    /** A number, compared by value. */
    case Number

    /** A boolean, `false` before `true`. */
    case Boolean

    /** A date-time, compared chronologically to the microsecond. The store writes every value, argument and cursor of
      * one as canonical text, `uuuu-MM-ddTHH:mm:ss.SSSSSSZ` in UTC between the years 1 and 9999, which has one width,
      * so it compares chronologically as text, code point by code point, and holds no more precision than Postgres.
      */
    case Instant

    /** A point on the Earth, which the store writes as its unit vector, `[x, y, z]`, so that every backend measures
      * distances by the same arithmetic, [[Sphere.chord]], and never by trigonometry of its own.
      */
    case Point

    /** A span of time from `start` up to, but excluding, `end`, `{"start": …, "end": …}`, each a date-time's canonical
      * text. The store writes no value for a span that doesn't end after it starts.
      */
    case Span

    /** Any other JSON. */
    case Document

    /** Whether these values are one scalar, which ranges and orderings compare. */
    def scalar: scala.Boolean = this match
      case Text | Number | Boolean | Instant => true
      case Point | Span | Document           => false

  /** Where a page ended: at a row whose ordering's value is `ordering`, none if it has none or the lookup doesn't
    * order, and whose key is `key`.
    */
  final case class After(ordering: Option[Json], key: List[String])

  /** The order of a column's scalars: text code point by code point, as Postgres compares text in the `C` collation,
    * numbers by value, and `false` before `true`. A date-time's canonical text is text that compares chronologically.
    * Values of different JSON types are never compared.
    */
  val values: Ordering[Json] = (left, right) =>
    (left.asString, right.asString) match
      case (Some(left), Some(right)) => text.compare(left, right)
      case _                         =>
        (left.asNumber.flatMap(_.toBigDecimal), right.asNumber.flatMap(_.toBigDecimal)) match
          case (Some(left), Some(right)) => left.compare(right)
          case _ => java.lang.Boolean.compare(left.asBoolean.contains(true), right.asBoolean.contains(true))

  /** Text compared code point by code point, as Postgres compares it in the `C` collation. */
  private val text: Ordering[String] = (left, right) =>
    @tailrec
    def compare(l: Int, r: Int): Int =
      if l >= left.length || r >= right.length then java.lang.Boolean.compare(l < left.length, r < right.length)
      else
        val (a, b) = (left.codePointAt(l), right.codePointAt(r))
        if a != b then Integer.compare(a, b) else compare(l + Character.charCount(a), r + Character.charCount(b))
    compare(0, 0)

  /** The order of rows by their keys: value by value, each code point by code point, as Postgres compares text in the
    * `C` collation.
    */
  val keys: Ordering[List[String]] = Ordering.Implicits.seqOrdering(using text)

  /** A read model as a backend keeps it: the rows of its `id`, keyed by one text value per tag type in `keys` (none for
    * a global projection's single row), maintained by its `delivery`, and the [[Fingerprint]] of its declaration. Its
    * `lookups` filter on and order by its derived `columns`, each named by its path into the state.
    *
    * The store derives it from the declaration, so a backend never sees a typed value: it asks which rows an event
    * routes to, and steps a row's JSON state with an event, which also writes the row's columns.
    */
  final class ReadModel private[grimm] (
      val id: io.taig.grimm.ReadModel.Id,
      val fingerprint: Fingerprint,
      val delivery: Delivery,
      val keys: List[String],
      val handles: Set[String],
      val columns: List[Column],
      val lookups: List[Lookup],
      route: StoredEvent => List[List[String]],
      step: (Option[Json], StoredEvent, List[String]) => Either[String, (Json, Map[List[String], Json])]
  ):
    /** The keys of the rows `event` folds into: none unless the read model handles its event type. */
    def routes(event: StoredEvent): List[List[String]] = if handled(event) then route(event) else Nil

    /** Whether this read model handles `event`'s type. */
    def handled(event: StoredEvent): Boolean = handles.contains(event.eventType)

    /** Folds `events`, in order, into the rows they route to, starting from `rows`, and returns every row that changed,
      * with its columns. A row missing from `rows` starts at the projection's initial state.
      *
      * The fold-once rule holds: an event is only folded into a row whose position is below the event's. A failing
      * handler or a row that doesn't decode fails the whole fold, naming the read model's version and the event's
      * position.
      */
    def fold(rows: List[Row], events: Iterable[StoredEvent]): Either[Defect.Unfoldable, List[Folded]] =
      val start = (rows.map(row => row.key -> Folded(row, Map.empty)).toMap, List.empty[List[String]])
      events.toList
        .foldLeftM(start): (folded, event) =>
          routes(event).foldLeftM(folded):
            case ((current, changed), key) =>
              val row = current.get(key).map(_.row)
              if row.exists(_.position >= event.position) then Right((current, changed))
              else
                step(row.map(_.state), event, key)
                  .leftMap(Defect.Unfoldable(id, event.position, _))
                  .map: (state, columns) =>
                    (current.updated(key, Folded(Row(key, state, event.position), columns)), key :: changed)
        .map((current, changed) => changed.distinct.reverse.flatMap(current.get))

    /** The lookup named `name`, if this read model declares one. */
    def lookup(name: String): Option[Lookup] = lookups.find(_.name == name)

    /** Whether the backend folds this read model inside the append. */
    def inline: Boolean = delivery == Delivery.Inline
