package io.taig.grimm.store

import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Circle
import io.taig.grimm.CodePoints
import io.taig.grimm.Cursor
import io.taig.grimm.Lookup
import io.taig.grimm.NormalForm
import io.taig.grimm.Per
import io.taig.grimm.Point
import io.taig.grimm.ReadModel
import io.taig.grimm.Storable
import io.taig.otter.JsonCirce
import io.taig.otter.JsonSchema

/** The columns a read model derives from its lookups: one per path into the state that a part uses, or that a lookup
  * counts by, in the order the paths are first used, written through the schema of what uses it first. A store writes
  * them with every row it folds, and never asks the database to compute them.
  *
  * Every value a backend compares is written in the one form every backend compares alike: a date-time column's values,
  * the arguments compared with it and a cursor's value in it as [[DateTime]]'s canonical text, a point as its unit
  * vector from [[Sphere]], a span as the canonical texts of its start and end, and texts that are found by their
  * beginnings as those beginnings.
  */
private[store] object Columns:
  /** What derives each column of `readModel`. */
  def apply[S](readModel: ReadModel[?, S, ?, ?, ?]): List[Lookup.Derived[S]] =
    readModel.lookups.flatMap(_.derived).distinctBy(_.path)

  /** What derives each column of `readModel`, with what the column holds. */
  def derived[S](readModel: ReadModel[?, S, ?, ?, ?]): List[(Lookup.Derived[S], Backend.Holds)] =
    Columns(readModel).map(derived => derived -> holds(derived))

  /** The columns of `readModel` as a backend keeps them. */
  def backend(readModel: ReadModel[?, ?, ?, ?, ?]): List[Backend.Column] =
    derived(readModel).map((derived, holds) => Backend.Column(derived.path, holds))

  /** What the column that `derived` derives holds: a point for a nearness part, a span for an overlap part, the
    * beginnings of texts for a part that finds rows by them, and otherwise the scalar its schema writes, an array of
    * plain values, or any JSON if it writes neither.
    */
  def holds(derived: Lookup.Derived[?]): Backend.Holds =
    val kind = derived match
      case part: Lookup.Part[?]                   => Some(part.kind)
      case _: Per[?, ?] | _: Per.Highest[?, ?, ?] => None
    kind match
      case Some(Lookup.Kind.Near)       => Backend.Holds.Point
      case Some(Lookup.Kind.Overlaps)   => Backend.Holds.Span
      case Some(Lookup.Kind.StartsWith) => Backend.Holds.Beginnings
      case _                            =>
        val schema = Fingerprint.render(derived.column.schema)
        scalar(schema).getOrElse:
          if plainValues(schema) then Backend.Holds.PlainValues else Backend.Holds.Document

  /** The first path of `readModel` that its lookups derive two different columns from, through different schemas, of
    * different values or from different paths within the value, so that the arguments for one never match the other.
    */
  def conflict(readModel: ReadModel[?, ?, ?, ?, ?]): Option[Defect.Conflicting] =
    readModel.lookups
      .flatMap(_.derived)
      .groupBy(_.path)
      .collectFirst:
        case (path, derived) if derived.map(described).distinct.sizeIs > 1 => Defect.Conflicting(readModel.id, path)

  /** What tells the column that `derived` derives apart from another one at its path. */
  private def described(derived: Lookup.Derived[?]): (Json, Backend.Holds, List[List[String]]) =
    (Fingerprint.render(derived.column.schema), holds(derived), derived.column.inner)

  /** The first path that a lookup of `readModel` compares values at that their schema doesn't write as one scalar: a
    * range, an ordering or a highest value over text, numbers, booleans or date-times is the same in every store, over
    * anything else it isn't.
    */
  def unorderable(readModel: ReadModel[?, ?, ?, ?, ?]): Option[Defect.Unorderable] =
    readModel.lookups
      .flatMap(lookup => lookup.derived.map(lookup.name -> _))
      .collectFirst:
        case (lookup, derived) if compares(derived) && scalar(Fingerprint.render(derived.column.schema)).isEmpty =>
          Defect.Unorderable(readModel.id, lookup, derived.path)

  /** Whether the values in the column that `derived` derives are compared by their scalar order, not only by equality.
    */
  private def compares(derived: Lookup.Derived[?]): Boolean = derived match
    case part: Lookup.Part[?] =>
      part.kind match
        case Lookup.Kind.Range | Lookup.Kind.Ascending | Lookup.Kind.Descending | Lookup.Kind.Due => true
        case Lookup.Kind.Equal | Lookup.Kind.Contains | Lookup.Kind.ContainsNone | Lookup.Kind.StartsWith |
            Lookup.Kind.Near | Lookup.Kind.Overlaps =>
          false
    case _: Per.Highest[?, ?, ?] => true
    case _: Per[?, ?]            => false

  /** The scalar that `schema`, a rendered JSON Schema, is of: one JSON type with an order, besides `null`, and a
    * date-time if every string has the format `date-time`.
    */
  private def scalar(schema: Json): Option[Backend.Holds] =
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
    val written = types(schema).filterNot(_._1 == "null")
    written.map(_._1).distinct match
      case List("string") if written.forall(_._2.contains("date-time")) => Some(Backend.Holds.Instant)
      case List("string")                                               => Some(Backend.Holds.Text)
      case List("integer") | List("number")                             => Some(Backend.Holds.Number)
      case List("integer", "number") | List("number", "integer")        => Some(Backend.Holds.Number)
      case List("boolean")                                              => Some(Backend.Holds.Boolean)
      case _                                                            => None

  /** Whether `schema`, a rendered JSON Schema, is of arrays of plain values: whose elements are all texts, all numbers
    * or all booleans. If it leaves the type of an element open, as it does for any JSON, the element may be an object
    * or an array, so the answer is no.
    */
  private def plainValues(schema: Json): Boolean =
    // Every type that `schema` allows, or none if it leaves one open. A definition is followed once, as it may refer to
    // itself
    def types(schema: Json, definitions: Map[Json, Json]): Option[List[String]] =
      val cursor = schema.hcursor
      def alternatives = cursor.get[List[Json]]("anyOf").toOption.flatMap(_.flatTraverse(types(_, definitions)))
      def referred =
        for
          reference <- cursor.downField("$ref").focus.map(reference => JsonSchema.obj("$ref" -> reference))
          definition <- definitions.get(reference)
          types <- types(definition, definitions - reference)
        yield types
      cursor.get[String]("type").toOption.map(List(_)).orElse(alternatives).orElse(referred)
    val cursor = schema.hcursor
    val definitions = cursor
      .get[Map[String, Json]]("$defs")
      .getOrElse(Map.empty)
      .map: (name, definition) =>
        JsonSchema.ref("$defs", name) -> definition
    val elements = cursor.downField("items").focus.flatMap(types(_, definitions))
    cursor.get[String]("type").contains("array") && elements
      .map(_.distinct)
      .exists:
        case List("string") | List("boolean") => true
        case types                            => types.nonEmpty && types.forall(Set("integer", "number"))

  /** The columns of a row whose state is `state`, by path: each value that is found there, as a backend compares it,
    * unless it finds none, it is written as `null`, or it is an empty span, which no argument matches either way. A
    * value outside what every store holds fails.
    */
  def write[S](columns: List[(Lookup.Derived[S], Backend.Holds)], state: S): Either[String, Map[List[String], Json]] =
    columns
      .flatTraverse((derived, holds) => value(derived, holds, state).map(_.map(derived.path -> _).toList))
      .map(_.toMap)

  /** The value that `derived`, whose column holds `holds`, finds in `state`, as a backend compares it, unless it finds
    * none, it is written as `null`, or it is an empty span. It fails outside what every store holds.
    */
  def value[S](derived: Lookup.Derived[S], holds: Backend.Holds, state: S): Either[String, Option[Json]] =
    written(derived, state).flatTraverse(column(holds, _))

  /** The value `derived` finds in `state`, written through its schema, unless it finds none or it is written as `null`.
    */
  private def written[S](derived: Lookup.Derived[S], state: S): Option[Json] =
    derived.column match
      case column: Lookup.Column[S, c] =>
        column.read(state).map(JsonCirce.encoder(column.schema)(_)).filterNot(_.isNull)

  /** The `value` of a column that holds `holds` as a backend compares it: a point as its unit vector, a span as its
    * canonical start and end, or none if it is empty, and texts as their beginnings.
    */
  private def column(holds: Backend.Holds, value: Json): Either[String, Option[Json]] = holds match
    case Backend.Holds.Point => point(value).map(point => Some(Sphere.vector(point).json))
    case Backend.Holds.Span  =>
      (instant(value.hcursor.downField("start").focus), instant(value.hcursor.downField("end").focus)).mapN:
        (start, end) =>
          Option.when(start < end)(Json.obj("start" -> Json.fromString(start), "end" -> Json.fromString(end)))
    case Backend.Holds.Beginnings => beginnings(value).map(Some(_))
    case _                        => canonical(holds, value).map(Some(_))

  /** The beginnings of `texts`, an array of them, as [[Limits.beginnings]] says what counts of each. It fails if there
    * are more than one row holds, or if any text, however far into it, is one that no store holds.
    */
  private def beginnings(texts: Json): Either[String, Json] =
    canonical(Backend.Holds.Beginnings, texts)
      .flatMap(_.as[List[String]].leftMap(_.getMessage))
      .flatMap(Limits.beginnings(_).leftMap(held => s"it holds $held, which no store holds"))
      .map(beginnings => Json.fromValues(beginnings.map(Json.fromString)))

  /** `value` of a column of `holds` as every backend compares it: a date-time as its canonical text, and anything else
    * in its [[NormalForm]], as a row's state is. It fails outside what every store holds, and for a number longer than
    * an index holds. A number that isn't finite is outside as well, which its schema writes as text.
    */
  private def canonical(holds: Backend.Holds, value: Json): Either[String, Json] =
    def stored = Storable.json(value).bimap(held => s"it holds $held, which no store holds", NormalForm(_))
    holds match
      case Backend.Holds.Instant                  => instant(Some(value)).map(Json.fromString)
      case Backend.Holds.Number if value.isString => Left("it is a number that isn't finite, which no store holds")
      case Backend.Holds.Number                   =>
        stored.flatMap: number =>
          number.asNumber
            .flatMap(_.toBigDecimal)
            .traverse_(Limits.number)
            .bimap(held => s"it is $held, which no store compares", _ => number)
      case _ => stored

  /** The canonical text of the date-time `value`, which fails outside what every store holds. */
  private def instant(value: Option[Json]): Either[String, String] =
    value.flatMap(_.asString).toRight(s"${value.getOrElse(Json.Null)} isn't a date-time").flatMap(DateTime.canonical)

  /** The point `value` writes through [[Point.schema]]. */
  private def point(value: Json): Either[String, Point] =
    JsonCirce.decoder(Point.schema).decodeJson(value).leftMap(_.getMessage)

  /** The `arguments` of `lookup` as JSON: one value per filter, written through its schema. */
  def arguments[A](lookup: Lookup[?, ?, ?, A, ?], arguments: A): List[Json] =
    lookup.arguments(arguments)([X] =>
      (schema: io.taig.otter.Json[X], argument: X) => JsonCirce.encoder(schema)(argument)
    )

  /** Arguments of `lookup` as JSON as a backend receives them, `None` for a filter that is left out, or that its
    * argument leaves out. A value outside what every store holds fails. What the lookup's declaration says about them
    * is worked out once, and not for each of the arguments again.
    */
  def comparable(lookup: Lookup[?, ?, ?, ?, ?]): List[Json] => Either[String, List[Option[Json]]] =
    val filters = lookup.filters.fproduct(comparable)
    arguments =>
      // A `traverse` is safe for a list of any length, which a lookup's few filters don't need, and with thousands of
      // arguments most of what a count takes would go into that
      filters
        .zip(arguments)
        .foldRight[Either[String, List[Option[Json]]]](Right(Nil)):
          case (((filter, comparable), argument), rest) =>
            val compared = filter match
              case _: Lookup.Optional[?, ?] => argument.asObject.flatMap(_("value"))
              case _                        => Some(argument)
            for
              argument <- compared.traverse(comparable)
              rest <- rest
            yield argument.filter(narrows(filter, _)) :: rest

  /** Whether `filter` narrows the rows down with `argument`, given as a backend receives it. Every filter does, but for
    * two that are as good as left out if their argument is empty: one by the beginnings of texts whose argument has
    * none that counts (ADR 0052), and one by what a row doesn't hold whose argument has no element (ADR 0061).
    */
  private def narrows(filter: Lookup.Filter[?, ?], argument: Json): Boolean = filter.kind match
    case Lookup.Kind.StartsWith   => Backend.texts(argument).nonEmpty
    case Lookup.Kind.ContainsNone => argument.asArray.exists(_.nonEmpty)
    case _                        => true

  /** The argument that `filter` compares with as a backend receives it: a date-time, or a bound of one, as its
    * canonical text, bounds that an overlap compares with and that hold no instant as two equal, exclusive bounds, a
    * circle as [[Sphere.json]] writes it, and texts that rows are found by the beginnings of as a row's own are
    * written.
    */
  private def comparable(filter: Lookup.Filter[?, ?]): Json => Either[String, Json] = filter.kind match
    case Lookup.Kind.Range =>
      val holds = Columns.holds(filter)
      bounds(holds, _)
    case Lookup.Kind.Overlaps   => bounds(Backend.Holds.Instant, _).map(nonEmpty)
    case Lookup.Kind.Near       => JsonCirce.decoder(Circle.schema).decodeJson(_).bimap(_.getMessage, Sphere.json)
    case Lookup.Kind.StartsWith => beginnings
    case _                      =>
      val holds = Columns.holds(filter)
      canonical(holds, _)

  /** The `bounds` of values of `holds`, each value as every backend compares it. */
  private def bounds(holds: Backend.Holds, bounds: Json): Either[String, Json] =
    List("lower", "upper").foldLeftM(bounds): (bounds, side) =>
      val value = bounds.hcursor.downField(side).downField("value")
      value.focus.fold(Right(bounds))(canonical(holds, _).map(value.set(_).top.getOrElse(bounds)))

  /** `bounds` of canonical date-times, unless they hold no instant: then two equal, exclusive bounds, which every
    * backend can build a range of without failing, and which overlap nothing.
    */
  private def nonEmpty(bounds: Json): Json =
    def side(name: String): Option[(String, Boolean)] =
      val bound = bounds.hcursor.downField(name)
      (
        bound.downField("value").focus.flatMap(_.asString),
        bound.downField("inclusive").focus.flatMap(_.asBoolean)
      ).tupled
    (side("lower"), side("upper")) match
      case (Some((lower, inclusive)), Some((upper, upperInclusive)))
          if lower > upper || (lower == upper && !(inclusive && upperInclusive)) =>
        val empty = Json.obj("value" -> Json.fromString(lower), "inclusive" -> Json.False)
        Json.obj("lower" -> empty, "upper" -> empty)
      case _ => bounds

  /** Where `cursor` ends as a backend seeks past it, unless it doesn't point into `lookup`'s rows: it holds a value per
    * kept-by tag type, and one per ordering, or that the row has none, of what that ordering's column holds, and a
    * date-time only within what every store holds.
    */
  def after(lookup: Lookup[?, ?, ?, ?, ?], cursor: Cursor): Option[Backend.After] =
    Option
      .when(
        cursor.key.sizeIs == lookup.readModel.projection.keptBy.size &&
          cursor.orderings.sizeIs == lookup.orderings.size
      )(lookup.orderings.map(holds).zip(cursor.orderings))
      .flatMap(_.traverse((holds, held) => held.traverse(sought(holds, _))))
      .map(Backend.After(_, cursor.key))

  /** The `value` a cursor holds of an ordering whose column holds `holds`, as a backend compares it, if such a column
    * can hold it.
    */
  private def sought(holds: Backend.Holds, value: Cursor.Value): Option[Json] = (holds, value) match
    case (Backend.Holds.Text, Cursor.Value.Text(text))          => Some(Json.fromString(text))
    case (Backend.Holds.Number, Cursor.Value.Number(number))    => Some(Json.fromBigDecimal(number))
    case (Backend.Holds.Boolean, Cursor.Value.Boolean(boolean)) => Some(Json.fromBoolean(boolean))
    case (Backend.Holds.Instant, Cursor.Value.Instant(instant)) =>
      DateTime.print(instant).toOption.map(Json.fromString)
    case (Backend.Holds.Point, Cursor.Value.Point(point)) if point.latitude.isFinite && point.longitude.isFinite =>
      Some(Sphere.vector(point).json)
    case _ => None

  /** The value a cursor holds of `ordering`, whose column holds `holds`, at a row whose state is `state`: a scalar, or
    * a point, whose distance a nearness ordering orders by.
    */
  def cursor[S](ordering: Lookup.Part[S], holds: Backend.Holds, state: S): Either[String, Option[Cursor.Value]] =
    holds match
      case Backend.Holds.Point =>
        written(ordering, state).traverse(point).map(_.map(Cursor.Value.Point(_)))
      case Backend.Holds.Instant =>
        value(ordering, holds, state).map(
          _.flatMap(_.asString).flatMap(DateTime.parse(_).toOption).map(Cursor.Value.Instant(_))
        )
      case _ =>
        value(ordering, holds, state).map: value =>
          value.flatMap: value =>
            value.asString
              .map(Cursor.Value.Text(_))
              .orElse(value.asNumber.flatMap(_.toBigDecimal).map(Cursor.Value.Number(_)))
              .orElse(value.asBoolean.map(Cursor.Value.Boolean(_)))

  /** What `counting` says of each element that a backend `counted` rows by, unless an element or a highest value
    * doesn't read through its schema.
    *
    * Elements that are told apart as JSON may be equal once they are read, such as texts that compare without their
    * case. A row's set holds only one of those that are, so each row counts for one, and their counts add up. Of such
    * elements, the one that comes first as text is kept, in whatever order the backend gives them.
    *
    * A highest number is read in its shortest form, so that it is the same whichever row it comes from.
    */
  def counts[E, C](
      counting: Lookup.Counting[?, E, C],
      counted: List[Backend.Counted]
  ): Either[String, Map[E, C]] =
    val read = [X] =>
      (schema: io.taig.otter.Json[X], json: Json) => JsonCirce.decoder(schema).decodeJson(json).leftMap(_.getMessage)
    counted
      .traverse(one => read(counting.per.element, one.element).tupleRight(one))
      .flatMap: elements =>
        elements
          .groupBy((element, _) => element)
          .values
          .toList
          .traverse: same =>
            val (element, _) = same.minBy((_, one) => one.element.noSpaces)(using CodePoints)
            val forms = same.map((_, one) => one)
            val highest = forms.flatMap(_.highest).maxOption(using Backend.values).map(NormalForm.shortest)
            counting.said(forms.foldMap(_.count), highest)(read).tupleLeft(element)
      .map(_.toMap)
