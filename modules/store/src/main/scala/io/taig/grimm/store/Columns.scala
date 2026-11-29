package io.taig.grimm.store

import io.circe.Json
import io.taig.grimm.Lookup
import io.taig.grimm.ReadModel
import io.taig.otter.JsonCirce

/** The columns a read model derives from its lookups: one per path into the state that a filter uses, in the order the
  * paths are first used, written through the schema of the filter that uses it first. A store writes them with every
  * row it folds, and never asks the database to compute them.
  */
private[store] object Columns:
  /** The filter that derives each column of `readModel`. */
  def apply[S](readModel: ReadModel[?, S, ?, ?, ?, ?]): List[Lookup.Filter[S, ?]] =
    readModel.lookups.flatMap(_.filters).distinctBy(_.path)

  /** The first path of `readModel` that two of its filters read through different schemas, which would write its one
    * column in two ways, so that one filter's arguments never match.
    */
  def conflict(readModel: ReadModel[?, ?, ?, ?, ?, ?]): Option[Defect.Conflicting] =
    readModel.lookups
      .flatMap(_.filters)
      .groupBy(_.path)
      .collectFirst:
        case (path, filters) if filters.map(filter => Fingerprint.render(filter.schema)).distinct.sizeIs > 1 =>
          Defect.Conflicting(readModel.id, path)

  /** The columns of a row of `readModel` whose state is `state`, by path: each value `filter` finds there, written as
    * JSON, unless it finds none or it is written as `null`, which no argument matches either way.
    */
  def write[S](columns: List[Lookup.Filter[S, ?]], state: S): Map[List[String], Json] =
    columns.flatMap(filter => value(filter, state).map(filter.path -> _)).toMap

  private def value[S, A](filter: Lookup.Filter[S, A], state: S): Option[Json] =
    filter.read(state).map(JsonCirce.encoder(filter.schema)(_)).filterNot(_.isNull)

  /** The `arguments` of `lookup` as a backend receives them: one JSON value per filter, written through its schema. */
  def arguments[A](lookup: Lookup[?, ?, ?, A, ?], arguments: A): List[Json] =
    lookup.arguments(arguments)([X] =>
      (schema: io.taig.otter.Json[X], argument: X) => JsonCirce.encoder(schema)(argument)
    )
