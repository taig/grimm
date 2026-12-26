package io.taig.grimm

import scala.compiletime.constValue
import scala.compiletime.erasedValue
import scala.compiletime.error

/** Fails to compile if two of the literal names `Names` are equal, naming the `Kind` of what they name. */
private[grimm] inline def distinct[Kind <: String, Names <: Tuple]: Unit = inline erasedValue[Duplicate[Names]] match
  case _: EmptyTuple  => ()
  case _: (name *: ?) => error("Two " + constValue[Kind] + " are named " + constValue[name])

/** The first of `Names` that is in there again, alone in a tuple, or the empty tuple if there is none.
  *
  * A match type, because it is expanded where a model is declared: an inline method that calls itself once per name
  * would run into the compiler's limit of 32 successive inlines there, `-Xmax-inlines`, whatever Grimm is built with.
  */
private[grimm] type Duplicate[Names <: Tuple] <: Tuple = Names match
  case EmptyTuple => EmptyTuple
  case h *: t     =>
    Tuple.Contains[t, h] match
      case true  => h *: EmptyTuple
      case false => Duplicate[t]
