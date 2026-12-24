package io.taig.grimm

import scala.annotation.tailrec

/** Text compared code point by code point, as Postgres compares it in the `C` collation, and as its bytes in UTF-8
  * compare.
  */
private[grimm] object CodePoints extends Ordering[String]:
  override def compare(left: String, right: String): Int =
    @tailrec
    def compare(leftIndex: Int, rightIndex: Int): Int =
      if leftIndex >= left.length || rightIndex >= right.length then
        java.lang.Boolean.compare(leftIndex < left.length, rightIndex < right.length)
      else
        val (leftCodePoint, rightCodePoint) = (left.codePointAt(leftIndex), right.codePointAt(rightIndex))
        if leftCodePoint != rightCodePoint then Integer.compare(leftCodePoint, rightCodePoint)
        else compare(leftIndex + Character.charCount(leftCodePoint), rightIndex + Character.charCount(rightCodePoint))
    compare(0, 0)
