package io.taig.grimm

import io.circe.Json
import io.circe.JsonNumber

import scala.annotation.tailrec

/** The one form every store keeps JSON in, whatever form it was written in. It is the form Postgres gives a `jsonb`
  * back in, so a store gives back what it received (ADR 0040):
  *
  *   - The keys of an object are ordered: a shorter key before a longer one, counted in the bytes of UTF-8, and keys of
  *     one length code point by code point.
  *   - A number is written in plain digits, without an exponent, and a zero without a sign: `100` for `1E+2`, `0.0` for
  *     `-0.0`. The zeros after its decimal point stay, so `1.50` keeps its scale.
  *
  * Its numbers are the ones circe's parser reads from that text, since what a [[JsonNumber]] converts to depends on
  * what it was made from as well: `0.00` is a `BigDecimal` of two decimal places if it was made from one, and of none
  * if it was parsed.
  */
private[grimm] object NormalForm:
  /** `json` in this form, but for the numbers in it that no store holds, which stay as they are. */
  def apply(json: Json): Json = written(json, plain)

  /** `json` in this form, but without the zeros that end the decimals of its numbers, which don't tell two numbers
    * apart: JSON that is equal and that a store holds is the same text in it.
    */
  def shortest(json: Json): Json = written(json, number => trimmed(plain(number)))

  /** `json` with the keys of its objects ordered and each of its numbers as `form` writes it. */
  private def written(json: Json, form: JsonNumber => JsonNumber): Json = json.fold(
    json,
    _ => json,
    number => Json.fromJsonNumber(form(number)),
    _ => json,
    values => Json.fromValues(values.map(written(_, form))),
    fields => Json.fromFields(fields.toList.map((key, value) => key -> written(value, form)).sortBy(_._1)(using order))
  )

  /** `number`, written in plain digits, without the zeros that end its decimals. One in another form stays as it is. */
  private def trimmed(number: JsonNumber): JsonNumber =
    val digits = number.toString
    if digits.contains('.') && !exponential(digits) then
      parsed(digits.substring(0, digits.lastIndexWhere(_ != '0') + 1).stripSuffix("."))
    else number

  /** `number` in plain digits, unless no store holds it, since its digits might be more than fit into memory. */
  private def plain(number: JsonNumber): JsonNumber =
    val written = number.toString
    // Any other number is written in plain digits already
    if exponential(written) || written.startsWith("-0") then
      Storable.number(number).fold(_ => number, held => parsed(held.bigDecimal.toPlainString))
    else parsed(written)

  /** Whether `number` is written with an exponent. */
  private def exponential(number: String): Boolean = number.exists(char => char == 'e' || char == 'E')

  /** The number circe's parser reads from `digits`. */
  private def parsed(digits: String): JsonNumber =
    if digits.contains('.') then JsonNumber.fromDecimalStringUnsafe(digits)
    else JsonNumber.fromIntegralStringUnsafe(digits)

  private val order: Ordering[String] = (left, right) =>
    val bySize = Integer.compare(size(left), size(right))
    if bySize != 0 then bySize else CodePoints.compare(left, right)

  /** How many bytes `text` has in UTF-8, where each half of a surrogate pair makes up two of its four. */
  private def size(text: String): Int =
    @tailrec
    def size(index: Int, bytes: Int): Int =
      if index == text.length then bytes
      else
        val char = text.charAt(index)
        size(index + 1, bytes + (if char < 0x80 then 1 else if char < 0x800 || char.isSurrogate then 2 else 3))
    size(index = 0, bytes = 0)
