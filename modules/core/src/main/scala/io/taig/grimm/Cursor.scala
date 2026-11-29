package io.taig.grimm

import cats.syntax.all.*

import java.nio.charset.StandardCharsets
import java.util.Base64
import scala.util.Try

/** Where a page of a paged lookup ended: at the row whose ordering's value is `ordering`, none if the row has no value
  * there or the lookup doesn't order, and whose key is `key`. The next page starts past it, in the lookup's order.
  * Opaque to the application, which [[Cursor.print]]s it to hand it out and [[Cursor.parse]]s it back.
  */
opaque type Cursor = Cursor.At

object Cursor:
  final private[grimm] case class At(ordering: Option[Value], key: List[String])

  /** An ordering's value, which is always one scalar: a store refuses to order by anything else. */
  private[grimm] enum Value:
    case Text(value: String)
    case Number(value: BigDecimal)
    case Boolean(value: scala.Boolean)

    /** A date-time, which a store holds to the microsecond. */
    case Instant(value: java.time.Instant)

  /** The cursor at a row with the ordering's value `ordering` and the key `key`. */
  private[grimm] def apply(ordering: Option[Value], key: List[String]): Cursor = At(ordering, key)

  /** The cursor `text` is the printed form of, if it is one. */
  def parse(text: String): Option[Cursor] =
    text.split("\\.", -1).toList.traverse(decoded) match
      case Some(ordering :: key) =>
        val value = ordering match
          case ""           => Some(None)
          case s"t$text"    => Some(Some(Value.Text(text)))
          case s"n$number"  => Try(BigDecimal(number)).toOption.map(number => Some(Value.Number(number)))
          case "btrue"      => Some(Some(Value.Boolean(true)))
          case "bfalse"     => Some(Some(Value.Boolean(false)))
          case s"i$instant" =>
            Try(java.time.Instant.parse(instant)).toOption.map(instant => Some(Value.Instant(instant)))
          case _ => None
        value.map(At(_, key))
      case _ => None

  extension (cursor: Cursor)
    /** The cursor as URL-safe text, which [[parse]] reads back: the ordering's value and every key value, each in
      * base64.
      */
    def print: String =
      val ordering = cursor.ordering.fold(""):
        case Value.Text(text)     => s"t$text"
        case Value.Number(number) => s"n${number.bigDecimal.toString}"
        case Value.Boolean(value) => s"b$value"
        case Value.Instant(value) => s"i$value"
      (ordering :: cursor.key).map(encoded).mkString(".")

    /** The ordering's value at the row the cursor points at, if it has one. */
    private[grimm] def ordering: Option[Value] = cursor.ordering

    /** The key of the row the cursor points at, one printed value per kept-by tag type. */
    private[grimm] def key: List[String] = cursor.key

  /** `text` as URL-safe base64 of its UTF-8 bytes, without padding. */
  private def encoded(text: String): String =
    Base64.getUrlEncoder.withoutPadding.encodeToString(text.getBytes(StandardCharsets.UTF_8))

  /** The text whose UTF-8 bytes `text` is the URL-safe base64 of, if it is. */
  private def decoded(text: String): Option[String] =
    Try(new String(Base64.getUrlDecoder.decode(text), StandardCharsets.UTF_8)).toOption
