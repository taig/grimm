package io.taig.grimm.store

import cats.Order

/** The number of a [[Backend.Tenure]], which tells it from every other one of its store: each is the [[next]] of the one
  * it ends. A store that is refused a write names it, and the one that it was opened in (ADR 0056).
  */
opaque type TenureNumber = Long

object TenureNumber:
  /** The number of the tenure that the first application version begins in a store. */
  val first: TenureNumber = 1L

  /** The number `value`, which a backend stored. */
  def apply(value: Long): TenureNumber = value

  extension (number: TenureNumber)
    /** The number as a backend stores it. */
    def value: Long = number

    /** The number of the tenure that ends this one. */
    def next: TenureNumber = number + 1

  given Order[TenureNumber] = Order[Long]

  given Ordering[TenureNumber] = Ordering.Long
