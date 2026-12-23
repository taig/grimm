package io.taig.grimm

import scala.annotation.implicitNotFound

/** Proof that an `X`, what a path leads to, holds the keys of a read that is keyed by the tag type named `K`, whose
  * values are `V`: how many, and so in which shape `C` the read gives its state (see [[Shape]]).
  *
  * An `X` is a value itself, a parameter, or any nesting of `Option`s and sets around one, however a path came by them.
  */
@implicitNotFound(
  "${X} holds no key of the tag type ${K}: a read is keyed by a value of the type ${V}, by an optional one or by a set of them"
)
sealed trait Keys[X, K <: String, V, C]:
  /** The keys in `value`, or `None` if they are absent, because something optional on the way to them is. */
  private[grimm] def in(value: X): Option[Set[V]]

object Keys:
  private def apply[X, K <: String, V, C](find: X => Option[Set[V]]): Keys[X, K, V, C] =
    new Keys[X, K, V, C]:
      override private[grimm] def in(value: X): Option[Set[V]] = find(value)

  given value: [K <: String, V] => Keys[V, K, V, Shape.One] = Keys(value => Some(Set(value)))

  /** What is reached through something optional is optional, once. */
  given optional: [X, K <: String, V, C] => (inner: Keys[X, K, V, C]) => Keys[Option[X], K, V, Shape.Optionally[C]] =
    Keys(_.flatMap(inner.in))

  /** What is found in several is one set, without what is absent in any of them. */
  given each: [X, K <: String, V, C] => (inner: Keys[X, K, V, C]) => Keys[Set[X], K, V, Shape.Each[V]] =
    Keys(values => Some(values.flatMap(inner.in(_).getOrElse(Set.empty))))

  given parameter: [K <: String, V] => Keys[Parameter[K, V], K, V, Shape.One] =
    Keys(parameter => Some(Set(Parameter.value(parameter))))

  given optionalParameter: [K <: String, V] => Keys[Parameter.Optional[K, V], K, V, Shape.Optional] =
    Keys(Parameter.optional(_).map(Set(_)))

  given eachParameter: [K <: String, V] => Keys[Parameter.Each[K, V], K, V, Shape.Each[V]] =
    Keys(parameter => Some(Parameter.each(parameter)))

/** The shape a read gives its state in, which is the shape of what keys it: an `Option` around it if the path to the
  * keys goes through something optional, and in it a `Map` from each key to its state if the path goes through several.
  * The shape `C` is a [[Parameter.Cardinality]] as a type, with the type of the keys of a `Map`, and a `Shape[C]` says
  * which.
  */
final class Shape[C] private (private[grimm] val cardinality: Parameter.Cardinality)

object Shape:
  final class One private ()
  final class Optional private ()
  final class Each[V] private ()
  final class OptionalEach[V] private ()

  given one: Shape[One] = Shape(Parameter.Cardinality.One)
  given optional: Shape[Optional] = Shape(Parameter.Cardinality.Optional)
  given each: [V] => Shape[Each[V]] = Shape(Parameter.Cardinality.Each)
  given optionalEach: [V] => Shape[OptionalEach[V]] = Shape(Parameter.Cardinality.OptionalEach)

  /** The state `S` of a read, in the shape `C`. */
  type State[C, S] = C match
    case One             => S
    case Optional        => Option[S]
    case Each[v]         => Map[v, S]
    case OptionalEach[v] => Option[Map[v, S]]

  /** The shape `C` once it is reached through something optional. */
  type Optionally[C] = C match
    case One             => Optional
    case Optional        => Optional
    case Each[v]         => OptionalEach[v]
    case OptionalEach[v] => OptionalEach[v]

  /** Proof that a read keyed by both a `C` and a `D` has the shape `B`. There is none if both are several, as nothing
    * says which of them the states would be under.
    */
  sealed trait Both[C, D, B]

  object Both:
    given one: [D] => Both[One, D, D] = new Both[One, D, D] {}
    given optional: [D] => Both[Optional, D, Optionally[D]] = new Both[Optional, D, Optionally[D]] {}
    given each: [V] => Both[Each[V], One, Each[V]] = new Both[Each[V], One, Each[V]] {}
    given eachOptional: [V] => Both[Each[V], Optional, OptionalEach[V]] =
      new Both[Each[V], Optional, OptionalEach[V]] {}
    given optionalEach: [V] => Both[OptionalEach[V], One, OptionalEach[V]] =
      new Both[OptionalEach[V], One, OptionalEach[V]] {}
    given optionalEachOptional: [V] => Both[OptionalEach[V], Optional, OptionalEach[V]] =
      new Both[OptionalEach[V], Optional, OptionalEach[V]] {}
