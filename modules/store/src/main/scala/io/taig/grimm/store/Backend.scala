package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.taig.grimm.Delivery
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel

/** The port a store's backend implements: events as JSON, in one total order, and the rows of the read models it is
  * built with.
  *
  * Every append takes one store-wide lock, so positions are commit order: once [[head]] returns `p`, no event at or
  * below `p` ever appears.
  */
trait Backend[F[_]]:
  /** The position of the last event appended, or [[Position.start]] while there is none. */
  def head: F[Position]

  /** The events `query` selects whose positions are after `after` and at most `upTo`, in position order. Read up to a
    * head, it returns the same events every time.
    */
  def read(query: Query, after: Position, upTo: Position): Stream[F, StoredEvent]

  /** Appends `events` in order, after every event stored, unless `condition` selects an event: then it appends nothing
    * and returns [[Backend.Conflict]]. Without a condition, it always appends. An id that is stored already, or that
    * occurs twice in `events`, is a [[Defect]] raised in `F`.
    *
    * Under the same lock and in the same commit, it folds the appended events into every inline read model that handles
    * them, by [[Backend.ReadModel.fold]]. A fold that fails is a [[Defect.Unfoldable]] raised in `F`, and nothing is
    * appended.
    */
  def append(
      events: NonEmptyList[NewEvent],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, NonEmptyList[Position]]]

  /** The state of the row of the read model `id` at `key`, one printed value per kept-by tag type, if any event was
    * folded into it.
    */
  def get(id: ReadModel.Id, key: List[String]): F[Option[Json]]

object Backend:
  /** An append's condition selected an event, so nothing was appended. */
  case object Conflict

  type Conflict = Conflict.type

  /** How a store builds its backend: from the read models it keeps, derived once from the event model by the store. */
  type Factory[F[_]] = List[ReadModel] => Resource[F, Backend[F]]

  /** A row of a read model: its `key`, one printed value per kept-by tag type, its state as JSON, and the position of
    * the last event folded into it.
    */
  final case class Row(key: List[String], state: Json, position: Position)

  /** A read model as a backend keeps it: the rows of its `id`, keyed by one text value per tag type in `keys` (none for
    * a global projection's single row), maintained by its `delivery`.
    *
    * The store derives it from the declaration, so a backend never sees a typed value: it asks which rows an event
    * routes to, and steps a row's JSON state with an event.
    */
  final class ReadModel private[grimm] (
      val id: io.taig.grimm.ReadModel.Id,
      val delivery: Delivery,
      val keys: List[String],
      val handles: Set[String],
      route: StoredEvent => List[List[String]],
      step: (Option[Json], StoredEvent, List[String]) => Either[String, Json]
  ):
    /** The keys of the rows `event` folds into: none unless the read model handles its event type. */
    def routes(event: StoredEvent): List[List[String]] = if handles.contains(event.eventType) then route(event) else Nil

    /** Folds `events`, in order, into the rows they route to, starting from `rows`, and returns every row that changed.
      * A row missing from `rows` starts at the projection's initial state.
      *
      * The fold-once rule holds: an event is only folded into a row whose position is below the event's. A failing
      * handler or a row that doesn't decode fails the whole fold, naming the read model's version and the event's
      * position.
      */
    def fold(rows: List[Row], events: Iterable[StoredEvent]): Either[Defect.Unfoldable, List[Row]] =
      val start = (rows.map(row => row.key -> row).toMap, List.empty[List[String]])
      events.toList
        .foldLeftM(start): (folded, event) =>
          routes(event).foldLeftM(folded):
            case ((current, changed), key) =>
              val row = current.get(key)
              if row.exists(_.position >= event.position) then Right((current, changed))
              else
                step(row.map(_.state), event, key)
                  .leftMap(Defect.Unfoldable(id, event.position, _))
                  .map(state => (current.updated(key, Row(key, state, event.position)), key :: changed))
        .map((current, changed) => changed.distinct.reverse.flatMap(current.get))

    /** Whether the backend folds this read model inside the append. */
    def inline: Boolean = delivery == Delivery.Inline
