package io.taig.grimm

import cats.data.NonEmptyList

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.publicInBinary
import scala.compiletime.constValueTuple

/** A named, reusable selection of reads: a permanent literal name `N`, parameters `P` (a named tuple of valued tag
  * types) and reads `R` (a named tuple of [[Read]]s over the parameters). A command reads exactly one of these, bound
  * to its input.
  */
final class DecisionModel[N <: String, P <: AnyNamedTuple, R <: AnyNamedTuple, M] @publicInBinary private[grimm] (
    val name: N,
    val parameters: List[(String, TagType[?, ?])],
    val reads: List[(String, Read[DecisionModel.Arguments[P], ?, M])]
):
  /** Declares what the model reads, each read keyed by a path into the parameters:
    * `.reads(p => (seats = Seats.of(p.session), agenda = Agenda.of(p.user)))`.
    */
  inline def reads[Ns <: Tuple, Vs <: Tuple](
      declare: Path[DecisionModel.Arguments[P], DecisionModel.Arguments[P]] => NamedTuple.NamedTuple[Ns, Vs]
  )(using
      read: Tuple.Union[Vs] <:< Read[DecisionModel.Arguments[P], ?, M]
  ): DecisionModel[N, P, NamedTuple.NamedTuple[Ns, Vs], M] =
    val names = constValueTuple[Ns].toList.map(_.toString)
    val values = Several.elements(declare(Path.root).toTuple).map(read)
    DecisionModel(name, parameters, names.zip(values))

  /** Binds every parameter to a path into the reader's input `I`, with exactly the parameter's shape:
    * `Registration(i => (session = i.session, user = i.user))`.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def apply[I](
      bindings: Path[I, I] => NamedTuple.Map[DecisionModel.Values[P], [x] =>> Path[I, x]]
  ): DecisionModel.Bound[I, P, DecisionModel.State[R], M] =
    // Read through the named tuple's run-time `Product`: inlining `toTuple` over the abstract `Values[P]` crashes the
    // compiler. Every element is a `Path[I, ?]`, which the parameter type above already checked.
    val paths = bindings(Path.root).asInstanceOf[Product].productIterator.toList.map(_.asInstanceOf[Path[I, ?]])
    DecisionModel.Bound(this, parameters.map(_._1).zip(paths))

object DecisionModel:
  /** The value type of a tag type. */
  type Value[X] = X match
    case TagType[?, v] => v

  /** What the parameters are bound to: their tag values, under their names. */
  type Values[P <: AnyNamedTuple] = NamedTuple.Map[P, Value]

  /** The parameters as the model's reads see them: each value with its tag type, under its name. */
  type Arguments[P <: AnyNamedTuple] = NamedTuple.Map[P, Parameter.Of]

  /** The state a model with reads `R` gives `decide`: every read's state under its name. */
  type State[R <: AnyNamedTuple] = NamedTuple.Map[R, Read.State]

  /** A model with its parameters bound to paths into a reader's input `I`, giving the state `S`. */
  final class Bound[I, P <: AnyNamedTuple, S, M] private[grimm] (
      val model: DecisionModel[?, P, ?, M],
      val bindings: List[(String, Path[I, ?])]
  ):
    /** The query of this model for `input`: the OR of every query item it reads, if it reads anything. */
    def query(input: I): Option[Query] = NonEmptyList.fromList(start(input).items.distinct).map(Query(_))

    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    private[grimm] def start(input: I): Fold[M, S] =
      // Paths into the parameters only ever select a field by name, which `Parameters` answers like a named tuple
      val parameters = Parameters(bindings.map((name, path) => name -> Parameter(path.read(input))))
        .asInstanceOf[Arguments[P]]
      val reads = model.reads.map((_, read) => read.start(parameters))
      // Named tuples are tuples at run time, so the reads' states in declaration order are the model's state
      Fold.Many(reads, states => Tuple.fromArray(states.toArray[Any]).asInstanceOf[S])

  /** The parameters' values at run time, a product whose element names are the parameters' names, so the paths that
    * reads declared into them resolve the same way paths into a case class do.
    */
  final private class Parameters(values: List[(String, Any)]) extends Product:
    override def productArity: Int = values.length

    override def productElement(n: Int): Any = values(n)._2

    override def productElementName(n: Int): String = values(n)._1

    override def canEqual(that: Any): Boolean = false

/** A parameter's value `V`, labelled with the name `K` of its tag type, so a projection can only be read for a
  * parameter of the tag type it is kept by, and never for another tag type that happens to share the value type.
  */
final case class Parameter[K <: String, V] private[grimm] (value: V)

object Parameter:
  type Of[X] = X match
    case TagType[k, v] => Parameter[k, v]
