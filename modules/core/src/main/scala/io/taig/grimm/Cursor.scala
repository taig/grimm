package io.taig.grimm

import cats.syntax.all.*

import java.nio.charset.StandardCharsets
import java.util.Base64
import scala.util.Try

/** Where a page of a paged lookup ended: at the row whose key is `key`, and whose value in each of the lookup's
  * orderings is in `orderings`, none where the row has no value. The next page starts past it, in the lookup's order.
  * Opaque to the application, which [[Cursor.print]]s it to hand it out and [[Cursor.parse]]s it back.
  */
opaque type Cursor = Cursor.At

object Cursor:
  final private[grimm] case class At(orderings: List[Option[Value]], key: List[String])

  /** An ordering's value: one scalar, since a store refuses to order by anything else, or the point a nearness part
    * orders by the distance of.
    */
  private[grimm] enum Value:
    case Text(value: String)
    case Number(value: BigDecimal)
    case Boolean(value: scala.Boolean)

    /** A date-time, which a store holds to the microsecond. */
    case Instant(value: java.time.Instant)

    /** A point, whose distance from a nearness lookup's center the next page starts past. */
    case Point(point: io.taig.grimm.Point)

  /** The cursor at a row with the value of each ordering in `orderings`, none where it has none, and the key `key`. */
  private[grimm] def apply(orderings: List[Option[Value]], key: List[String]): Cursor = At(orderings, key)

  /** The cursor `text` is the printed form of, if it is one, and points where a row can be: a value that no store holds
    * doesn't read, since no row has it (ADR 0037).
    */
  def parse(text: String): Option[Cursor] =
    val parts = if text.isEmpty then Nil else text.split("\\.", -1).toList
    parts
      .traverse(decoded(_).flatMap(Storable.text(_).toOption))
      .flatMap: parts =>
        val (orderings, key) = parts.span(!_.startsWith("k"))
        (orderings.traverse(ordering), key.traverse(keyValue)).mapN(At(_, _))

  /** The ordering's value that `part` of a printed cursor stands for, which may be that the row has none, if it is one.
    */
  private def ordering(part: String): Option[Option[Value]] = part match
    case "-"         => Some(None)
    case s"t$text"   => Some(Some(Value.Text(text)))
    case s"n$number" =>
      Try(BigDecimal(number)).toOption
        .flatMap(Storable.number(_).toOption)
        .map(number => Some(Value.Number(number)))
    case "btrue"      => Some(Some(Value.Boolean(true)))
    case "bfalse"     => Some(Some(Value.Boolean(false)))
    case s"i$instant" => Try(java.time.Instant.parse(instant)).toOption.map(instant => Some(Value.Instant(instant)))
    // No row is at a point without finite coordinates, and stores would seek past one differently
    case s"p$latitude,$longitude" =>
      (latitude.toDoubleOption, longitude.toDoubleOption)
        .mapN(io.taig.grimm.Point(_, _))
        .filter(point => point.latitude.isFinite && point.longitude.isFinite)
        .map(point => Some(Value.Point(point)))
    case _ => None

  /** The key value that `part` of a printed cursor stands for, if it is one. */
  private def keyValue(part: String): Option[String] = Option.when(part.startsWith("k"))(part.drop(1))

  extension (cursor: Cursor)
    /** The cursor as URL-safe text, which [[parse]] reads back: the value of every ordering and then every key value,
      * each in base64 and each saying what it is, so that where the orderings end and the key begins is never in doubt.
      */
    def print: String =
      val orderings = cursor.orderings.map:
        case None                       => "-"
        case Some(Value.Text(text))     => s"t$text"
        case Some(Value.Number(number)) => s"n${number.bigDecimal.toString}"
        case Some(Value.Boolean(value)) => s"b$value"
        case Some(Value.Instant(value)) => s"i$value"
        case Some(Value.Point(point))   => s"p${point.latitude},${point.longitude}"
      (orderings ++ cursor.key.map(value => s"k$value")).map(encoded).mkString(".")

    /** The value of each ordering at the row the cursor points at, none where the row has none. */
    private[grimm] def orderings: List[Option[Value]] = cursor.orderings

    /** The key of the row the cursor points at, one printed value per kept-by tag type. */
    private[grimm] def key: List[String] = cursor.key

  /** `text` as URL-safe base64 of its UTF-8 bytes, without padding. */
  private def encoded(text: String): String =
    Base64.getUrlEncoder.withoutPadding.encodeToString(text.getBytes(StandardCharsets.UTF_8))

  /** The text whose UTF-8 bytes `text` is the URL-safe base64 of, if it is. */
  private def decoded(text: String): Option[String] =
    Try(new String(Base64.getUrlDecoder.decode(text), StandardCharsets.UTF_8)).toOption
