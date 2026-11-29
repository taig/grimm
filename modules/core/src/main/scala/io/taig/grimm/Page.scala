package io.taig.grimm

/** Which page a paged lookup answers with: at most `size` rows, those past the row `after` points at, or the first ones
  * without it.
  */
final case class Page(size: Int, after: Option[Cursor] = None)

/** A page of rows a paged lookup answered with, in order, and the cursor at its last row if more rows follow. */
final case class Paged[X](rows: List[X], next: Option[Cursor])
