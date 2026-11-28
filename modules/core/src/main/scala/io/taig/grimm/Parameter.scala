package io.taig.grimm

/** A parameter's value `V`, labelled with the name `K` of its tag type, so a projection can only be read for a
  * parameter of the tag type it is kept by, and never for another tag type that happens to share the value type. It has
  * no fields, so a path can't reach through it to the bare value either.
  */
opaque type Parameter[K <: String, V] = V

object Parameter:
  /** The parameter of a tag type. */
  type Of[X] = X match
    case TagType[k, v] => Parameter[k, v]

  extension [K <: String, V](parameter: Parameter[K, V]) private[grimm] def value: V = parameter
