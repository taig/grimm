package io.taig.grimm

import cats.data.NonEmptyList

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary

/** A named, reusable selection of reads: a permanent literal name `N`, parameters `P` (a named tuple of valued tag
  * types, each taking one value, an optional one or a set of them) and reads `R` (a named tuple of [[Read]]s over the
  * parameters: projections and other decision models). A command reads exactly one of these, bound to its input, or
  * declares one inline that is named after it.
  */
final class DecisionModel[N <: String, P <: AnyNamedTuple, R <: AnyNamedTuple, M] @publicInBinary private[grimm] (
    val name: N,
    val parameters: List[(String, Parameter.Declaration)],
    val reads: List[(String, Read[DecisionModel.Arguments[P], ?, M])]
):
  /** Declares what the model reads, each read keyed by a path into the parameters:
    * `.reads(parameters => (seats = Seats.of(parameters.session), agenda = Agenda.of(parameters.user)))`.
    */
  inline def reads[Ns <: Tuple, Vs <: Tuple](
      declare: Path[DecisionModel.Arguments[P], DecisionModel.Arguments[P]] => NamedTuple.NamedTuple[Ns, Vs]
  )(using
      read: Tuple.Union[Vs] <:< Read[DecisionModel.Arguments[P], ?, M]
  ): DecisionModel[N, P, NamedTuple.NamedTuple[Ns, Vs], M] =
    DecisionModel(name, parameters, Several.named(declare(Path.root)))

  /** This model nested in another one, whose state it joins under the entry it is read as. Every parameter is bound to
    * a parameter of the other model with the same tag type and cardinality: `.reads(parameters => (planning =
    * SessionPlanning(conference = parameters.conference, session = parameters.session)))`. Scala tuples two or more
    * named arguments into one named tuple, but not a single one, which needs the tuple's own parentheses:
    * `Organizing((conference = parameters.conference))`.
    */
  def apply[X <: AnyNamedTuple](bindings: X)(using
      DecisionModel.Binds[X, P]
  ): Read.OfModel[DecisionModel.Root[X], DecisionModel.State[R], M] =
    Read.OfModel(bound(bindings))

  /** Binds every parameter to a path into the reader's input `I`, with exactly the parameter's shape. */
  private[grimm] def bind[I](
      bindings: Path[I, I] => NamedTuple.Map[DecisionModel.Values[P], [x] =>> Path[I, x]]
  ): DecisionModel.Bound[I, P, DecisionModel.State[R], M] = bound(bindings(Path.root))

  /** Every projection this model reads, through every model it nests, in declaration order. */
  private[grimm] def projections: List[Projection[?, ?, ?, M]] = reads.flatMap(_._2.projections)

  /** Every constraint whose holders this model reads, through every model it nests, in declaration order. */
  private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = reads.flatMap(_._2.constraints)

  /** Every decision model this one reaches, itself first, then each it nests, depth first in declaration order. */
  private[grimm] def reached: List[DecisionModel[?, ?, ?, M]] = this :: reads.flatMap(_._2.models)

  /** This model with its parameters bound to `paths`, a named tuple of a `Path[I, ?]` for each parameter in order. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def bound[I, S](paths: Any): DecisionModel.Bound[I, P, S, M] =
    // Read through the named tuple's run-time `Product`: inlining `toTuple` over the abstract `Values[P]` crashes the
    // compiler. Every element is a `Path[I, ?]`, which the callers' parameter types already checked.
    val bindings = paths.asInstanceOf[Product].productIterator.toList.map(_.asInstanceOf[Path[I, ?]])
    DecisionModel.Bound(this, parameters.map(_._1).zip(bindings))

object DecisionModel:
  /** What the parameters are bound to: their tag values, under their names. */
  type Values[P <: AnyNamedTuple] = NamedTuple.Map[P, Parameter.Value]

  /** The parameters as the model's reads see them: each value with its tag type, under its name. */
  type Arguments[P <: AnyNamedTuple] = NamedTuple.Map[P, Parameter.Of]

  /** The state a model with reads `R` gives `decide`: every read's state under its name. */
  type State[R <: AnyNamedTuple] = NamedTuple.Map[R, Read.State]

  /** What the paths of the bindings `X` start from: the parameters of the model that nests another one. Bindings
    * without paths start from anything.
    */
  type Root[X <: AnyNamedTuple] = NamedTuple.DropNames[X] match
    case Path[r, ?] *: ? => r
    case EmptyTuple      => Any

  /** Proof that the bindings `X` bind every parameter of `P`, in order, to a path from one root to a parameter of the
    * same tag type and cardinality.
    */
  @implicitNotFound(
    "The bindings ${X} must bind every parameter of the nested model to a parameter of the same tag type and cardinality, in the order ${P} declares them"
  )
  sealed trait Binds[X <: AnyNamedTuple, P <: AnyNamedTuple]

  object Binds:
    given [X <: AnyNamedTuple, P <: AnyNamedTuple]
      => (X <:< NamedTuple.Map[Arguments[P], [x] =>> Path[Root[X], x]])
      => Binds[X, P] = new Binds[X, P] {}

  /** The model a command declares inline, `.reads(input => (seats = Seats.of(input.session)))`, named `name` after it:
    * one parameter per keyed read, under the read's name, of the tag type its read is keyed by and with its
    * cardinality, bound to the read's path into the input. A global projection is read as it is, with no parameter.
    */
  private[grimm] def inline[I, S, M](
      name: String,
      reads: List[(String, Read.OfKey[I, ?, M] | GlobalProjection[?, ?, ?, M])]
  ): Bound[I, AnyNamedTuple, S, M] =
    val desugared = reads.map:
      case (entry, read: Read.OfKey[I, ?, M] @unchecked) =>
        val parameter = Path.root[Arguments[AnyNamedTuple]].selectDynamic(entry)
        (
          Some(entry -> Parameter.Declaration(read.keyed.by, read.cardinality)),
          entry -> Read.OfKey(read.keyed, parameter.names, read.cardinality, parameter.read),
          Some(entry -> Path(read.path, read.key))
        )
      case (entry, global: GlobalProjection[?, ?, ?, M] @unchecked) => (None, entry -> global, None)
    // `new`, because `Bound` alone also names the top-level bound of a range
    new Bound(
      DecisionModel(name, desugared.flatMap(_._1), desugared.map(_._2)),
      desugared.flatMap(_._3)
    )

  /** A model with its parameters bound to paths into a reader's input `I`, giving the state `S`. */
  final class Bound[I, P <: AnyNamedTuple, S, M] private[grimm] (
      val model: DecisionModel[?, P, ?, M],
      val bindings: List[(String, Path[I, ?])]
  ):
    /** The query of this model for `input`: the OR of every query item it reads, if it reads anything. */
    def query(input: I): Option[Query] = NonEmptyList.fromList(start(input).items.distinct).map(Query.Items(_))

    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    private[grimm] def start(input: I): Fold[M, S] =
      // Paths into the parameters only ever select a field by name, which `Parameters` answers like a named tuple
      // A parameter is its value at run time
      val parameters = Parameters(bindings.map((name, path) => name -> path.read(input)))
        .asInstanceOf[Arguments[P]]
      val reads = model.reads.map((_, read) => read.start(parameters))
      // Named tuples are tuples at run time, so the reads' states in declaration order are the model's state
      Fold.Many(reads, states => Tuple.fromArray(states.toArray[Any]).asInstanceOf[S])

  /** The parameters' values at run time, a product whose element names are the parameters' names, so the paths that
    * reads declared into them resolve the same way paths into a case class do.
    */
  final private class Parameters(values: List[(String, Any)]) extends Product:
    override def productArity: Int = values.length

    override def productElement(index: Int): Any = values(index)._2

    override def productElementName(index: Int): String = values(index)._1

    override def canEqual(that: Any): Boolean = false
