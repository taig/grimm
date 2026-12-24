package io.taig.grimm

import io.circe.Json

import scala.util.Try

/** What every store holds. Postgres's `text`, `jsonb` and `numeric` hold less than a JVM's strings and JSON's numbers
  * do, so whatever an application hands a store is checked here before a backend sees it, and every store refuses the
  * same (ADR 0037).
  *
  * Each check returns the value, or what it holds that no store does, never quoting it, since what is refused may be
  * personal.
  */
private[grimm] object Storable:
  /** `text`, unless it holds U+0000, which Postgres has no place for, or half of a surrogate pair, which UTF-8 can't
    * write.
    */
  def text(text: String): Either[String, String] =
    if text.contains('\u0000') then Left("text with U+0000")
    else if text.indices.exists(halved(text, _)) then Left("text with half of a surrogate pair")
    else Right(text)

  /** `number`, unless it isn't one of Postgres's `numeric`s, which have up to 131072 digits before the decimal point
    * and up to 16383 after it, counting the zeros it is written with.
    */
  def number(number: BigDecimal): Either[String, BigDecimal] =
    Either.cond(number.scale <= 16383 && number.precision.toLong - number.scale <= 131072, number, tooLong)

  /** `json`, unless a text, an object's key or a number somewhere in it isn't held. */
  def json(json: Json): Either[String, Json] = refusal(json).toLeft(json)

  private val tooLong: String = "a number of more than 131072 digits before the decimal point or 16383 after it"

  /** What `json` holds that no store does, if anything. */
  private def refusal(json: Json): Option[String] = json.fold(
    None,
    _ => None,
    // As it is written, since the zeros after its decimal point count, which circe's own conversion drops. One whose
    // exponent the JVM can't read has more digits than any store holds as well
    written => Try(BigDecimal(written.toString)).toOption.toRight(tooLong).flatMap(number).left.toOption,
    text(_).left.toOption,
    _.iterator.flatMap(refusal).nextOption(),
    _.toIterable.iterator.flatMap((key, value) => text(key).left.toOption.orElse(refusal(value))).nextOption()
  )

  /** Whether the character of `text` at `index` is one half of a surrogate pair whose other half isn't beside it. */
  private def halved(text: String, index: Int): Boolean =
    val char = text.charAt(index)
    (char.isHighSurrogate && !text.lift(index + 1).exists(_.isLowSurrogate)) ||
    (char.isLowSurrogate && !text.lift(index - 1).exists(_.isHighSurrogate))
