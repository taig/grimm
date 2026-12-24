package io.taig.grimm

import io.circe.Json

import scala.annotation.tailrec

/** The one order every store keeps the keys of an object in, whatever order they were written in: a shorter key before
  * a longer one, counted in the bytes of UTF-8, and keys of one length code point by code point. It is the order
  * Postgres keeps the keys of a `jsonb` in, so it gives them back in the order it received them (ADR 0040).
  */
private[grimm] object KeyOrder:
  /** `json` with the keys of every object in it in this order. */
  def apply(json: Json): Json = json.arrayOrObject(
    json,
    values => Json.fromValues(values.map(apply)),
    fields => Json.fromFields(fields.toList.map((key, value) => key -> apply(value)).sortBy(_._1)(using order))
  )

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
