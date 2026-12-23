package io.taig.grimm

/** A parameter's value `V`, labelled with the name `K` of its tag type, so a projection can only be read for a
  * parameter of the tag type it is kept by, and never for another tag type that happens to share the value type. It has
  * no fields, so a path can't reach through it to the bare value either.
  */
opaque type Parameter[K <: String, V] = V

object Parameter:
  /** An optional parameter's value, if it is bound to one, labelled like [[Parameter]]. */
  opaque type Optional[K <: String, V] = Option[V]

  /** An each parameter's values, labelled like [[Parameter]]. */
  opaque type Each[K <: String, V] = Set[V]

  /** How many values of its tag type a parameter takes, and so what a projection read for it gives. */
  enum Cardinality:
    /** Exactly one value, which the read folds for. */
    case One

    /** At most one value, so the read gives an `Option`: empty when the parameter is bound to no value. */
    case Optional

    /** A set of values, so the read gives a `Map` with the state for each of them. */
    case Each

    /** A set of values, if there is one, so the read gives an `Option` of a `Map`. No parameter is declared to take
      * one, but what a path leads to can be one.
      */
    case OptionalEach

    /** Whether there may be none, because something optional is absent. */
    private[grimm] def optional: Boolean = this == Optional || this == OptionalEach

    /** Whether there may be several. */
    private[grimm] def several: Boolean = this == Each || this == OptionalEach

    /** This cardinality once it is reached through something optional. */
    private[grimm] def optionally: Cardinality = if several then OptionalEach else Optional

    /** The cardinality of a read keyed by both this and `other`, at most one of which is several. */
    private[grimm] def and(other: Cardinality): Cardinality =
      val both = if several || other.several then Each else One
      if optional || other.optional then both.optionally else both

  /** A parameter as a decision model declares it: its tag type and how many values it takes. */
  final case class Declaration(tagType: TagType[?, ?], cardinality: Cardinality)

  /** How a decision model takes a parameter: `Session`, `Voucher.optional` or `User.each`. */
  type Declared = TagType[?, ?] | TagType.Optional[?, ?] | TagType.Each[?, ?]

  private[grimm] def declaration(declared: Declared): Declaration = declared match
    case tagType: TagType[?, ?]           => Declaration(tagType, Cardinality.One)
    case optional: TagType.Optional[?, ?] => Declaration(optional.tagType, Cardinality.Optional)
    case each: TagType.Each[?, ?]         => Declaration(each.tagType, Cardinality.Each)

  private[grimm] def value[K <: String, V](parameter: Parameter[K, V]): V = parameter

  private[grimm] def optional[K <: String, V](parameter: Optional[K, V]): Option[V] = parameter

  private[grimm] def each[K <: String, V](parameter: Each[K, V]): Set[V] = parameter

  /** The parameter that a declaration `X` takes, as the model's reads see it. */
  type Of[X] = X match
    case TagType[k, v]          => Parameter[k, v]
    case TagType.Optional[k, v] => Optional[k, v]
    case TagType.Each[k, v]     => Each[k, v]

  /** What a binding of the declaration `X` reads: a value, an optional value or a set of values. */
  type Value[X] = X match
    case TagType[?, v]          => v
    case TagType.Optional[?, v] => Option[v]
    case TagType.Each[?, v]     => Set[v]
