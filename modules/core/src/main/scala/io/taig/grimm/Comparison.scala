package io.taig.grimm

import cats.syntax.all.*
import io.circe.Json
import io.taig.otter.Json as Schema
import io.taig.otter.JsonCirce
import io.taig.otter.JsonSchema
import io.taig.otter.JsonSchemaProfile
import io.taig.otter.codec.JsonSchemaRenderer

/** Whether a lookup finds a row, decided the same way wherever it is: by every store, and by what has no store, as the
  * Pure runner when it asks whether a [[Job]]'s row is due (ADR 0068).
  *
  * A lookup finds rows by the values that its parts derive from their states, each in a column of its own. Every value
  * that is compared is written in the one form that every backend compares alike: a date-time column's values, the
  * arguments compared with it and a cursor's value in it as [[DateTime]]'s canonical text, a point as its unit vector
  * from [[Sphere]], a span as the canonical texts of its start and end, and texts that are found by their beginnings as
  * those beginnings.
  */
private[grimm] object Comparison:
  /** What a derived column's values are: a scalar, if its schema writes one JSON type that has an order, a point, a
    * span or the beginnings of texts, which a nearness, an overlap or a beginnings part reads, or any other JSON, which
    * is only ever compared for equality, arrays of plain values apart from the rest.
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

    /** What texts begin with, an array of texts that are only ever compared by their own beginnings. The store writes
      * what [[Limits.beginnings]] leaves of them: each once, none empty, none longer than an index holds, and together
      * no more than a `tsvector` and a `tsquery` hold.
      */
    case Beginnings

    /** An array whose elements are all texts, all numbers or all booleans. No such element contains another one without
      * being equal to it, as an object or an array may, so a backend that tests for containment needn't compare the
      * elements as well (ADR 0054).
      */
    case PlainValues

    /** Any other JSON. */
    case Document

    /** Whether these values are one scalar, which ranges and orderings compare. */
    def scalar: scala.Boolean = this match
      case Text | Number | Boolean | Instant                  => true
      case Point | Span | Beginnings | PlainValues | Document => false

  /** The order of a column's scalars: text code point by code point, as Postgres compares text in the `C` collation,
    * numbers by value, and `false` before `true`. A date-time's canonical text is text that compares chronologically.
    * Values of different JSON types are never compared.
    */
  val values: Ordering[Json] = (left, right) =>
    (left.asString, right.asString) match
      case (Some(left), Some(right)) => CodePoints.compare(left, right)
      case _                         =>
        (left.asNumber.flatMap(_.toBigDecimal), right.asNumber.flatMap(_.toBigDecimal)) match
          case (Some(left), Some(right)) => left.compare(right)
          case _ => java.lang.Boolean.compare(left.asBoolean.contains(true), right.asBoolean.contains(true))

  /** The texts in the array `beginnings`, a value of a column that holds [[Holds.Beginnings]] or the argument of a
    * filter over one.
    */
  def texts(beginnings: Json): Vector[String] = beginnings.asArray.toVector.flatten.flatMap(_.asString)

  /** Whether `lookup` finds a row whose state is `state` with `arguments`, or why no store can tell, as one of them is
    * outside what every store holds.
    */
  def finds[S, A](lookup: Lookup[?, ?, S, A, ?])(arguments: A, state: S): Either[String, Boolean] =
    for
      arguments <- comparable(lookup)(Comparison.arguments(lookup, arguments))
      columns <- write(lookup.filters.map(filter => filter -> holds(filter)), state)
    yield matches(lookup.filters.map(filter => (filter.kind, filter.path)), arguments)(columns)

  /** `schema` as otter renders it to JSON Schema, which tells two schemas apart. */
  def render[A](schema: Schema[A]): Json =
    JsonSchemaRenderer.writer(JsonSchemaProfile.Draft202012).render(schema).value

  /** What the column that `derived` derives holds: a point for a nearness part, a span for an overlap part, the
    * beginnings of texts for a part that finds rows by them, and otherwise the scalar its schema writes, an array of
    * plain values, or any JSON if it writes neither.
    */
  def holds(derived: Lookup.Derived[?]): Holds =
    val kind = derived match
      case part: Lookup.Part[?]                   => Some(part.kind)
      case _: Per[?, ?] | _: Per.Highest[?, ?, ?] => None
    kind match
      case Some(Lookup.Kind.Near)       => Holds.Point
      case Some(Lookup.Kind.Overlaps)   => Holds.Span
      case Some(Lookup.Kind.StartsWith) => Holds.Beginnings
      case _                            =>
        val schema = render(derived.column.schema)
        scalar(schema).getOrElse:
          if plainValues(schema) then Holds.PlainValues else Holds.Document

  /** The scalar that `schema`, a rendered JSON Schema, is of: one JSON type with an order, besides `null`, and a
    * date-time if every string has the format `date-time`.
    */
  def scalar(schema: Json): Option[Holds] =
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
      case List("string") if written.forall(_._2.contains("date-time")) => Some(Holds.Instant)
      case List("string")                                               => Some(Holds.Text)
      case List("integer") | List("number")                             => Some(Holds.Number)
      case List("integer", "number") | List("number", "integer")        => Some(Holds.Number)
      case List("boolean")                                              => Some(Holds.Boolean)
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
  def write[S](columns: List[(Lookup.Derived[S], Holds)], state: S): Either[String, Map[List[String], Json]] =
    columns
      .flatTraverse((derived, holds) => value(derived, holds, state).map(_.map(derived.path -> _).toList))
      .map(_.toMap)

  /** The value that `derived`, whose column holds `holds`, finds in `state`, as a backend compares it, unless it finds
    * none, it is written as `null`, or it is an empty span. It fails outside what every store holds.
    */
  def value[S](derived: Lookup.Derived[S], holds: Holds, state: S): Either[String, Option[Json]] =
    written(derived, state).flatTraverse(column(holds, _))

  /** The value `derived` finds in `state`, written through its schema, unless it finds none or it is written as `null`.
    */
  def written[S](derived: Lookup.Derived[S], state: S): Option[Json] =
    derived.column match
      case column: Lookup.Column[S, c] =>
        column.read(state).map(JsonCirce.encoder(column.schema)(_)).filterNot(_.isNull)

  /** The `value` of a column that holds `holds` as a backend compares it: a point as its unit vector, a span as its
    * canonical start and end, or none if it is empty, and texts as their beginnings.
    */
  private def column(holds: Holds, value: Json): Either[String, Option[Json]] = holds match
    case Holds.Point => point(value).map(point => Some(Sphere.vector(point).json))
    case Holds.Span  =>
      (instant(value.hcursor.downField("start").focus), instant(value.hcursor.downField("end").focus)).mapN:
        (start, end) =>
          Option.when(start < end)(Json.obj("start" -> Json.fromString(start), "end" -> Json.fromString(end)))
    case Holds.Beginnings => beginnings(value).map(Some(_))
    case _                => canonical(holds, value).map(Some(_))

  /** The beginnings of `texts`, an array of them, as [[Limits.beginnings]] says what counts of each. It fails if there
    * are more than one row holds, or if any text, however far into it, is one that no store holds.
    */
  private def beginnings(texts: Json): Either[String, Json] =
    canonical(Holds.Beginnings, texts)
      .flatMap(_.as[List[String]].leftMap(_.getMessage))
      .flatMap(Limits.beginnings(_).leftMap(held => s"it holds $held, which no store holds"))
      .map(beginnings => Json.fromValues(beginnings.map(Json.fromString)))

  /** `value` of a column of `holds` as every backend compares it: a date-time as its canonical text, and anything else
    * in its [[NormalForm]], as a row's state is. It fails outside what every store holds, and for a number longer than
    * an index holds. A number that isn't finite is outside as well, which its schema writes as text.
    */
  private def canonical(holds: Holds, value: Json): Either[String, Json] =
    def stored = Storable.json(value).bimap(held => s"it holds $held, which no store holds", NormalForm(_))
    holds match
      case Holds.Instant                  => instant(Some(value)).map(Json.fromString)
      case Holds.Number if value.isString => Left("it is a number that isn't finite, which no store holds")
      case Holds.Number                   =>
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
  def point(value: Json): Either[String, Point] =
    JsonCirce.decoder(Point.schema).decodeJson(value).leftMap(_.getMessage)

  /** The `arguments` of `lookup` as JSON: one value per filter, written through its schema. */
  def arguments[A](lookup: Lookup[?, ?, ?, A, ?], arguments: A): List[Json] =
    lookup.arguments(arguments)([X] => (schema: Schema[X], argument: X) => JsonCirce.encoder(schema)(argument))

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
    case Lookup.Kind.StartsWith   => texts(argument).nonEmpty
    case Lookup.Kind.ContainsNone => argument.asArray.exists(_.nonEmpty)
    case _                        => true

  /** The argument that `filter` compares with as a backend receives it: a date-time, or a bound of one, as its
    * canonical text, bounds that an overlap compares with and that hold no instant as two equal, exclusive bounds, a
    * circle as [[Sphere.json]] writes it, and texts that rows are found by the beginnings of as a row's own are
    * written.
    */
  private def comparable(filter: Lookup.Filter[?, ?]): Json => Either[String, Json] = filter.kind match
    case Lookup.Kind.Range =>
      val holds = Comparison.holds(filter)
      bounds(holds, _)
    case Lookup.Kind.Overlaps   => bounds(Holds.Instant, _).map(nonEmpty)
    case Lookup.Kind.Near       => JsonCirce.decoder(Circle.schema).decodeJson(_).bimap(_.getMessage, Sphere.json)
    case Lookup.Kind.StartsWith => beginnings
    case _                      =>
      val holds = Comparison.holds(filter)
      canonical(holds, _)

  /** The `bounds` of values of `holds`, each value as every backend compares it. */
  private def bounds(holds: Holds, bounds: Json): Either[String, Json] =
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

  /** Whether a row holds in its derived `columns` what each of `filters`, a kind over the column at a path, matches its
    * one of `arguments` with. A row without a value in a filter's column matches no argument, but for a filter by what
    * a row doesn't hold, which it matches whatever the argument. Every row matches a filter that is left out.
    */
  def matches(filters: List[(Lookup.Kind, List[String])], arguments: List[Option[Json]])(
      columns: Map[List[String], Json]
  ): Boolean =
    filters
      .zip(arguments)
      .collect { case ((kind, path), Some(argument)) => (kind, columns.get(path), argument) }
      .forall: (kind, value, argument) =>
        kind match
          case Lookup.Kind.Equal        => value.contains(argument)
          case Lookup.Kind.Range        => value.exists(within(_, argument))
          case Lookup.Kind.Contains     => value.exists(contains(_, argument))
          case Lookup.Kind.ContainsNone => !value.flatMap(_.asArray).orEmpty.exists(contains(argument, _))
          case Lookup.Kind.StartsWith   => value.exists(startsWith(_, argument))
          case Lookup.Kind.Near         => value.exists(near(_, argument))
          case Lookup.Kind.Overlaps     => value.exists(overlaps(_, argument))
          case Lookup.Kind.Due          => value.exists(values.lteq(_, argument))
          // An ordering is never among the filters
          case Lookup.Kind.Ascending | Lookup.Kind.Descending => true

  /** Whether the array `elements` has one that is equal to `element`. */
  private def contains(elements: Json, element: Json): Boolean = elements.asArray.exists(_.contains(element))

  /** Whether each text in the array `beginnings` begins one of those in the array `value`. */
  private def startsWith(value: Json, beginnings: Json): Boolean =
    val held = texts(value)
    texts(beginnings).forall(beginning => held.exists(_.startsWith(beginning)))

  /** Whether the point `value`, `[x, y, z]`, lies within `circle`, `{"center": [x, y, z], "within": …}`: its chord from
    * the center is at most the greatest one within. The margin only ever narrows down what an index scans.
    */
  private def near(value: Json, circle: Json): Boolean =
    (Sphere.Vector.read(value), center(circle), circle.hcursor.downField("within").focus.flatMap(_.asNumber))
      .mapN((point, center, within) => Sphere.chord(point, center) <= within.toDouble)
      .contains(true)

  /** The center of `circle`, `{"center": [x, y, z], …}`. */
  def center(circle: Json): Option[Sphere.Vector] =
    circle.hcursor.downField("center").focus.flatMap(Sphere.Vector.read)

  /** Whether the span `value`, `{"start": …, "end": …}`, which starts before it ends, overlaps `bounds`, `{"lower":
    * {"value": …, "inclusive": …} | null, "upper": … | null}`, all canonical date-times: the bounds hold an instant,
    * the span ends after the lower bound and starts before the upper bound, or at it if that is inclusive.
    */
  private def overlaps(value: Json, bounds: Json): Boolean =
    def bound(side: String): Option[(String, Boolean)] =
      val bound = bounds.hcursor.downField(side)
      (
        bound.downField("value").focus.flatMap(_.asString),
        bound.downField("inclusive").focus.flatMap(_.asBoolean)
      ).tupled
    val (lower, upper) = (bound("lower"), bound("upper"))
    val held = (lower, upper) match
      case (Some((lower, inclusive)), Some((upper, upperInclusive))) =>
        lower < upper || (lower == upper && inclusive && upperInclusive)
      case _ => true
    (value.hcursor.get[String]("start").toOption, value.hcursor.get[String]("end").toOption)
      .mapN: (start, end) =>
        held && lower.forall((lower, _) => lower < end) &&
          upper.forall((upper, inclusive) => start < upper || (inclusive && start == upper))
      .contains(true)

  /** Whether `value` lies within `bounds`, `{"lower": {"value": …, "inclusive": …} | null, "upper": … | null}`. */
  private def within(value: Json, bounds: Json): Boolean =
    def bound(side: String)(holds: Int => Boolean): Boolean =
      bounds.hcursor
        .downField(side)
        .focus
        .filterNot(_.isNull)
        .forall: bound =>
          val compared = bound.hcursor.downField("value").focus.map(values.compare(value, _))
          val inclusive = bound.hcursor.downField("inclusive").focus.flatMap(_.asBoolean).contains(true)
          compared.exists(compared => holds(compared) || (inclusive && compared == 0))
    bound("lower")(_ > 0) && bound("upper")(_ < 0)
