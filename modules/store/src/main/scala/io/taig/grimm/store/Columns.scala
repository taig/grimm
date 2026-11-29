package io.taig.grimm.store

import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Cursor
import io.taig.grimm.Lookup
import io.taig.grimm.ReadModel
import io.taig.otter.JsonCirce

/** The columns a read model derives from its lookups: one per path into the state that a part uses, in the order the
  * paths are first used, written through the schema of the part that uses it first. A store writes them with every row
  * it folds, and never asks the database to compute them.
  *
  * A date-time column's values, the arguments compared with it and a cursor's value in it are written as [[DateTime]]'s
  * canonical text, so every backend compares them chronologically at the same precision.
  */
private[store] object Columns:
  /** The part that derives each column of `readModel`. */
  def apply[S](readModel: ReadModel[?, S, ?, ?, ?, ?]): List[Lookup.Part[S]] =
    readModel.lookups.flatMap(_.parts).distinctBy(_.path)

  /** The part that derives each column of `readModel`, with the scalar its schema writes, if it writes one. */
  def derived[S](readModel: ReadModel[?, S, ?, ?, ?, ?]): List[(Lookup.Part[S], Option[Backend.Scalar])] =
    Columns(readModel).map(part => part -> scalar(part.column.schema))

  /** The columns of `readModel` as a backend keeps them, each with the scalar its schema writes, if it writes one. */
  def backend(readModel: ReadModel[?, ?, ?, ?, ?, ?]): List[Backend.Column] =
    derived(readModel).map((part, scalar) => Backend.Column(part.path, scalar))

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
    * over text, numbers, booleans or date-times is the same in every store, over anything else it isn't.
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

  /** The scalar `schema` writes, from the JSON Schema it renders: one JSON type with an order, besides `null`, and a
    * date-time if every string it writes has the format `date-time`.
    */
  def scalar[A](schema: io.taig.otter.Json[A]): Option[Backend.Scalar] =
    // Each type the schema allows, with the format it is declared with, if any
    def types(schema: Json): List[(String, Option[String])] =
      val cursor = schema.hcursor
      val format = cursor.downField("format").focus.flatMap(_.asString)
      cursor
        .downField("type")
        .focus
        .toList
        .flatMap(types => types.asString.toList ++ types.asArray.toList.flatten.flatMap(_.asString))
        .map(_ -> format) ++
        cursor.downField("anyOf").focus.flatMap(_.asArray).toList.flatten.flatMap(types)
    val written = types(Fingerprint.render(schema)).filterNot(_._1 == "null")
    written.map(_._1).distinct match
      case List("string") if written.forall(_._2.contains("date-time")) => Some(Backend.Scalar.Instant)
      case List("string")                                               => Some(Backend.Scalar.Text)
      case List("integer") | List("number")                             => Some(Backend.Scalar.Number)
      case List("integer", "number") | List("number", "integer")        => Some(Backend.Scalar.Number)
      case List("boolean")                                              => Some(Backend.Scalar.Boolean)
      case _                                                            => None

  /** The columns of a row whose state is `state`, by path: each value its part finds there, written as JSON, unless it
    * finds none or it is written as `null`, which no argument matches either way. A date-time outside what every store
    * holds fails.
    */
  def write[S](
      columns: List[(Lookup.Part[S], Option[Backend.Scalar])],
      state: S
  ): Either[String, Map[List[String], Json]] =
    columns
      .flatTraverse((part, scalar) => value(part, scalar, state).map(_.map(part.path -> _).toList))
      .map(_.toMap)

  /** The value `part`, whose column holds `scalar`, finds in `state`, written as JSON, unless it finds none or it is
    * written as `null`. A date-time is its canonical text, and fails outside what every store holds.
    */
  def value[S](part: Lookup.Part[S], scalar: Option[Backend.Scalar], state: S): Either[String, Option[Json]] =
    part.column match
      case column: Lookup.Column[S, c] =>
        column
          .read(state)
          .map(JsonCirce.encoder(column.schema)(_))
          .filterNot(_.isNull)
          .traverse(canonical(scalar, _))

  /** `value` of a column of `scalar` as every backend compares it: a date-time as its canonical text. */
  private def canonical(scalar: Option[Backend.Scalar], value: Json): Either[String, Json] = scalar match
    case Some(Backend.Scalar.Instant) =>
      value.asString.toRight(s"$value isn't a date-time").flatMap(DateTime.canonical).map(Json.fromString)
    case _ => Right(value)

  /** The `arguments` of `lookup` as JSON: one value per filter, written through its schema. */
  def arguments[A](lookup: Lookup[?, ?, ?, A, ?], arguments: A): List[Json] =
    lookup.arguments(arguments)([X] =>
      (schema: io.taig.otter.Json[X], argument: X) => JsonCirce.encoder(schema)(argument)
    )

  /** The `arguments` of `lookup` as JSON as a backend receives them: a date-time, or a range's bound of one, as its
    * canonical text. A date-time outside what every store holds fails.
    */
  def comparable(lookup: Lookup[?, ?, ?, ?, ?], arguments: List[Json]): Either[String, List[Json]] =
    lookup.filters
      .zip(arguments)
      .traverse: (filter, argument) =>
        val written = scalar(filter.column.schema)
        filter.kind match
          case Lookup.Kind.Range =>
            List("lower", "upper").foldLeftM(argument): (bounds, side) =>
              val value = bounds.hcursor.downField(side).downField("value")
              value.focus.fold(Right(bounds))(canonical(written, _).map(value.set(_).top.getOrElse(bounds)))
          case _ => canonical(written, argument)

  /** Where `cursor` ends as a backend seeks past it, unless it doesn't point into `lookup`'s rows: it holds a value per
    * kept-by tag type, and an ordering's value only if the lookup orders, of the scalar its ordering writes, and a
    * date-time only within what every store holds.
    */
  def after(lookup: Lookup[?, ?, ?, ?, ?], cursor: Cursor): Option[Backend.After] =
    val ordering = lookup.ordering.flatMap(ordering => scalar(ordering.column.schema))
    val seek: Option[Option[Json]] = cursor.ordering.traverse: held =>
      (ordering, held) match
        case (Some(Backend.Scalar.Text), Cursor.Value.Text(text))          => Some(Json.fromString(text))
        case (Some(Backend.Scalar.Number), Cursor.Value.Number(number))    => Some(Json.fromBigDecimal(number))
        case (Some(Backend.Scalar.Boolean), Cursor.Value.Boolean(boolean)) => Some(Json.fromBoolean(boolean))
        case (Some(Backend.Scalar.Instant), Cursor.Value.Instant(instant)) =>
          DateTime.print(instant).toOption.map(Json.fromString)
        case _ => None
    seek
      .filter(_ => cursor.key.sizeIs == lookup.readModel.projection.keptBy.size)
      .map(Backend.After(_, cursor.key))

  /** An ordering's value of `scalar` as a cursor holds it: always a scalar, since a store refuses to order by anything
    * else.
    */
  def cursor(scalar: Option[Backend.Scalar], value: Json): Option[Cursor.Value] = scalar match
    case Some(Backend.Scalar.Instant) =>
      value.asString.flatMap(DateTime.parse(_).toOption).map(Cursor.Value.Instant(_))
    case _ =>
      value.asString
        .map(Cursor.Value.Text(_))
        .orElse(value.asNumber.flatMap(_.toBigDecimal).map(Cursor.Value.Number(_)))
        .orElse(value.asBoolean.map(Cursor.Value.Boolean(_)))
