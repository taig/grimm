package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

/** The argument of a [[Range]] or an [[Overlaps]] filter: the values from `lower` up to `upper`, each bound inclusive
  * or exclusive, and unbounded on a side without one.
  */
final case class Bounds[A](lower: Option[Bound[A]] = None, upper: Option[Bound[A]] = None)

object Bounds:
  /** From `lower`, inclusive, up to `upper`, exclusive. */
  def between[A](lower: A, upper: A): Bounds[A] = Bounds(Some(Bound.inclusive(lower)), Some(Bound.exclusive(upper)))

  /** Exactly `value`: at a single instant, for [[Overlaps]]. */
  def at[A](value: A): Bounds[A] = Bounds(Some(Bound.inclusive(value)), Some(Bound.inclusive(value)))

  /** From `value` on, inclusive. */
  def atLeast[A](value: A): Bounds[A] = Bounds(lower = Some(Bound.inclusive(value)))

  /** Above `value`, exclusive. */
  def above[A](value: A): Bounds[A] = Bounds(lower = Some(Bound.exclusive(value)))

  /** Up to `value`, inclusive. */
  def atMost[A](value: A): Bounds[A] = Bounds(upper = Some(Bound.inclusive(value)))

  /** Below `value`, exclusive. */
  def below[A](value: A): Bounds[A] = Bounds(upper = Some(Bound.exclusive(value)))

  /** `{"lower": {"value": …, "inclusive": …} | null, "upper": … | null}`, each value written through `schema`. */
  def schema[A](schema: Json[A]): Json.Record[Bounds[A]] =
    val bound = (field("value", schema) :* field("inclusive", boolean)).to[Bound[A]]
    (field("lower", bound).nullable :* field("upper", bound).nullable).to[Bounds[A]]

/** One end of [[Bounds]]: `value`, and whether it is itself within them. */
final case class Bound[A](value: A, inclusive: Boolean)

object Bound:
  /** `value`, itself within the bounds. */
  def inclusive[A](value: A): Bound[A] = Bound(value, inclusive = true)

  /** `value`, itself outside the bounds. */
  def exclusive[A](value: A): Bound[A] = Bound(value, inclusive = false)
