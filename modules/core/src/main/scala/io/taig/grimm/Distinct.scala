package io.taig.grimm

import scala.compiletime.constValue
import scala.compiletime.erasedValue
import scala.compiletime.error

/** Fails to compile if two of the literal names `Names` are equal, naming the `Kind` of what they name. */
private[grimm] inline def distinct[Kind <: String, Names <: Tuple]: Unit = inline erasedValue[Names] match
  case _: EmptyTuple => ()
  case _: (h *: t)   =>
    inline if constValue[Tuple.Contains[t, h]] then error("Two " + constValue[Kind] + " are named " + constValue[h])
    else distinct[Kind, t]
