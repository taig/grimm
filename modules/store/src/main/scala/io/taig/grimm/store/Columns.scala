package io.taig.grimm.store

import io.circe.Json
import io.taig.grimm.Cursor
import io.taig.grimm.Lookup
import io.taig.grimm.ReadModel
import io.taig.otter.JsonCirce

/** The columns a read model derives from its lookups: one per path into the state that a part uses, in the order the
  * paths are first used, written through the schema of the part that uses it first. A store writes them with every row
  * it folds, and never asks the database to compute them.
  */
private[store] object Columns:
  /** The part that derives each column of `readModel`. */
  def apply[S](readModel: ReadModel[?, S, ?, ?, ?, ?]): List[Lookup.Part[S]] =
    readModel.lookups.flatMap(_.parts).distinctBy(_.path)

  /** The columns of `readModel` as a backend keeps them, each with the scalar its schema writes, if it writes one. */
  def backend(readModel: ReadModel[?, ?, ?, ?, ?, ?]): List[Backend.Column] =
    Columns(readModel).map(part => Backend.Column(part.path, scalar(part.column.schema)))

  /** The first path of `readModel` that two of its parts read through different schemas, which would write its one
    * column in two ways, so that one part's arguments never match.
    */
  def conflict(readModel: ReadModel[?, ?, ?, ?, ?, ?]): Option[Defect.Conflicting] =
    readModel.lookups
      .flatMap(_.parts)
      .groupBy(_.path)
      .collectFirst:
        case (path, parts) if parts.map(part => Fingerprint.render(part.column.schema)).distinct.sizeIs > 1 =>
          Defect.Conflicting(readModel.id, path)

  /** The first part of `readModel` that compares values its schema doesn't write as one scalar: a range or an ordering
    * over text, numbers or booleans is the same in every store, over anything else it isn't.
    */
  def unorderable(readModel: ReadModel[?, ?, ?, ?, ?, ?]): Option[Defect.Unorderable] =
    readModel.lookups
      .flatMap(lookup => lookup.parts.map(lookup.name -> _))
      .collectFirst:
        case (lookup, part) if compares(part.kind) && scalar(part.column.schema).isEmpty =>
          Defect.Unorderable(readModel.id, lookup, part.path)

  /** Whether a part of the kind `kind` compares values by their order, not only by equality. */
  private def compares(kind: Lookup.Kind): Boolean = kind match
    case Lookup.Kind.Range | Lookup.Kind.Ascending | Lookup.Kind.Descending => true
    case Lookup.Kind.Equal | Lookup.Kind.Contains                           => false

  /** The scalar `schema` writes, from the JSON Schema it renders: one JSON type with an order, besides `null`. */
  def scalar[A](schema: io.taig.otter.Json[A]): Option[Backend.Scalar] =
    def types(schema: Json): List[String] =
      val cursor = schema.hcursor
      cursor
        .downField("type")
        .focus
        .toList
        .flatMap(types => types.asString.toList ++ types.asArray.toList.flatten.flatMap(_.asString)) ++
        cursor.downField("anyOf").focus.flatMap(_.asArray).toList.flatten.flatMap(types)
    types(Fingerprint.render(schema)).filterNot(_ == "null").distinct match
      case List("string")                                        => Some(Backend.Scalar.Text)
      case List("integer") | List("number")                      => Some(Backend.Scalar.Number)
      case List("integer", "number") | List("number", "integer") => Some(Backend.Scalar.Number)
      case List("boolean")                                       => Some(Backend.Scalar.Boolean)
      case _                                                     => None

  /** The columns of a row of `readModel` whose state is `state`, by path: each value `part` finds there, written as
    * JSON, unless it finds none or it is written as `null`, which no argument matches either way.
    */
  def write[S](columns: List[Lookup.Part[S]], state: S): Map[List[String], Json] =
    columns.flatMap(part => value(part, state).map(part.path -> _)).toMap

  /** The value `part` finds in `state`, written as JSON, unless it finds none or it is written as `null`. */
  def value[S](part: Lookup.Part[S], state: S): Option[Json] = part.column match
    case column: Lookup.Column[S, c] => column.read(state).map(JsonCirce.encoder(column.schema)(_)).filterNot(_.isNull)

  /** The `arguments` of `lookup` as a backend receives them: one JSON value per filter, written through its schema. */
  def arguments[A](lookup: Lookup[?, ?, ?, A, ?], arguments: A): List[Json] =
    lookup.arguments(arguments)([X] =>
      (schema: io.taig.otter.Json[X], argument: X) => JsonCirce.encoder(schema)(argument)
    )

  /** Whether `cursor` points into `lookup`'s rows: it holds a value per kept-by tag type, and an ordering's value only
    * if the lookup orders, of the scalar its ordering writes.
    */
  def points(lookup: Lookup[?, ?, ?, ?, ?], cursor: Cursor): Boolean =
    val ordering = lookup.ordering.flatMap(ordering => scalar(ordering.column.schema))
    cursor.key.sizeIs == lookup.readModel.projection.keptBy.size && cursor.ordering.forall: value =>
      ordering.contains(value match
        case Cursor.Value.Text(_)    => Backend.Scalar.Text
        case Cursor.Value.Number(_)  => Backend.Scalar.Number
        case Cursor.Value.Boolean(_) => Backend.Scalar.Boolean)

  /** An ordering's value as a cursor holds it: always a scalar, since a store refuses to order by anything else. */
  def cursor(value: Json): Option[Cursor.Value] =
    value.asString
      .map(Cursor.Value.Text(_))
      .orElse(value.asNumber.flatMap(_.toBigDecimal).map(Cursor.Value.Number(_)))
      .orElse(value.asBoolean.map(Cursor.Value.Boolean(_)))

  /** An ordering's value a cursor holds, as JSON. */
  def json(value: Cursor.Value): Json = value match
    case Cursor.Value.Text(text)     => Json.fromString(text)
    case Cursor.Value.Number(number) => Json.fromBigDecimal(number)
    case Cursor.Value.Boolean(value) => Json.fromBoolean(value)
