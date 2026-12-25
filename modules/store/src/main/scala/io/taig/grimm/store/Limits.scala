package io.taig.grimm.store

import java.nio.charset.StandardCharsets

/** How long a value gets that an index holds whole, in every store (ADR 0039), and how many texts one row is found by
  * the beginnings of (ADR 0052). In Postgres, an entry of a B-tree has up to 2704 bytes for all of its columns
  * together, and whether a longer value fits depends on how well it compresses. So a store refuses by the value's
  * length alone, before its backend sees it.
  *
  * No check quotes the value, which may be personal (ADR 0036).
  */
private[grimm] object Limits:
  /** The bytes a tag's value has at most, in UTF-8. A row's key holds one value per tag type its projection is kept by,
    * and five of this length fit one entry.
    */
  val bytes: Int = 512

  /** The significant digits a number that a lookup compares has at most, which take no more than [[bytes]] either:
    * Postgres's `numeric` keeps four digits in two bytes, and leaves out the zeros around them.
    */
  val digits: Int = 1000

  /** How many characters of a text an index holds. None has more than 4 bytes in UTF-8, so they take no more than
    * [[bytes]] either.
    */
  val characters: Int = bytes / 4

  /** The bytes that the beginnings of texts take at most together, of a row and of an argument alike, in UTF-8 and with
    * one more for each. A `tsvector` holds as many without those, but a `tsquery` ends each text with a byte, so a row
    * holds no more than can be asked for.
    */
  val bytesTogether: Int = 1048575

  /** The `value` of a tag, or what it has that no store holds, if it is longer than [[bytes]]. */
  def tag(value: String): Either[String, String] =
    Either.cond(value.getBytes(StandardCharsets.UTF_8).length <= bytes, value, s"more than $bytes bytes")

  /** A `number` that a lookup compares, or what it is that no store compares, if it has more than [[digits]]. */
  def number(number: BigDecimal): Either[String, BigDecimal] =
    val significant = number.bigDecimal.stripTrailingZeros.precision
    Either.cond(significant <= digits, number, s"a number of more than $digits significant digits")

  /** What a store compares of `texts` by their beginnings: the first [[characters]] of each, every beginning once and
    * no empty one. Or what they are that no store holds, if these take more than [[bytesTogether]].
    */
  def beginnings(texts: List[String]): Either[String, List[String]] =
    val distinct = texts.map(beginning).filter(_.nonEmpty).distinct
    val size = distinct.foldLeft(0L)((size, text) => size + text.getBytes(StandardCharsets.UTF_8).length + 1)
    Either.cond(size <= bytesTogether, distinct, s"texts whose beginnings take more than $bytesTogether bytes")

  /** The first [[characters]] of `text`, never half of a surrogate pair. */
  private def beginning(text: String): String =
    text.substring(0, text.offsetByCodePoints(0, text.codePointCount(0, text.length).min(characters)))
