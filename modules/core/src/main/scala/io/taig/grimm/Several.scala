package io.taig.grimm

import scala.compiletime.constValueTuple

/** Evidence that `X` is one `B`, or a tuple of them, so a declaration can take `emits(registered)` as well as
  * `emits(registered, ended)` and still keep the precise type of every element.
  */
trait Several[-X, +B]:
  def toList(value: X): List[B]

object Several:
  /** `X` as a tuple, whether it was one value or several. */
  type Tupled[X] <: Tuple = X match
    case EmptyTuple => EmptyTuple
    case h *: t     => h *: t
    case _          => X *: EmptyTuple

  given one: [B] => Several[B, B] = List(_)

  given tuple: [X <: Tuple, B] => (element: Tuple.Union[X] <:< B) => Several[X, B] = elements(_).map(element)

  /** The values of a named tuple, each under its name, in declaration order. */
  inline def named[Ns <: Tuple, Vs <: Tuple, B](tuple: NamedTuple.NamedTuple[Ns, Vs])(using
      element: Tuple.Union[Vs] <:< B
  ): List[(String, B)] = constValueTuple[Ns].toList.map(_.toString).zip(elements(tuple.toTuple).map(element))

  /** The elements of a tuple, typed as the union of its element types. `Tuple#toList` types them by the tuple's
    * singleton type, which a match type can't reduce while `X` is abstract.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def elements[X <: Tuple](tuple: X): List[Tuple.Union[X]] = tuple.productIterator.toList.asInstanceOf
