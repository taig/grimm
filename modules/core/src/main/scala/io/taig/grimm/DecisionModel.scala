package io.taig.grimm

import cats.data.NonEmptyList

import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary

/** A named, reusable selection of reads: a permanent literal name `N`, parameters `P` (a named tuple of valued tag
  * types, each taking one value, an optional one or a set of them) and reads `R` (a named tuple of [[Read]]s:
  * projections, the holders of constraints' values and other decision models). It reads in one or more steps: the first
  * is keyed by the parameters, and each further one by what the steps before it found. A command or an automation reads
  * exactly one of these, bound to its input or to the data of the event that triggers it, or declares one inline that
  * is named after it.
  */
final class DecisionModel[N <: String, P <: AnyNamedTuple, R <: AnyNamedTuple, M] @publicInBinary private[grimm] (
    val name: N,
    val parameters: List[(String, Parameter.Declaration)],
    val reads: List[(String, Read[DecisionModel.Arguments[P], ?, M])],
    val steps: List[DecisionModel.Step[M]]
):
  /** Declares what the model reads next, each read keyed by a path into the state of the steps before it:
    * `.thenReads(state => (organizing = Organizing((conference = state.seats.conference))))`. What it reads joins that
    * state, which a further step starts from.
    *
    * Every step reads up to the same head, and a command's append condition holds what each of them read, so an event
    * that changes a key that was found conflicts as much as one that changes what was read by it. An automation reads
    * them all unguarded.
    */
  inline def thenReads[Ns <: Tuple, Vs <: Tuple](
      declare: Path[DecisionModel.State[R], DecisionModel.State[R]] => NamedTuple.NamedTuple[Ns, Vs]
  )(using
      read: Tuple.Union[Vs] <:< Read[DecisionModel.State[R], ?, M]
  ): DecisionModel[N, P, NamedTuple.Concat[R, NamedTuple.NamedTuple[Ns, Vs]], M] =
    distinct["reads", Tuple.Concat[NamedTuple.Names[R], Ns]]
    following(Several.named(declare(Path.root)))

  /** This model with one more step, which reads `step`. */
  @publicInBinary private[grimm] def following[T <: AnyNamedTuple](
      step: DecisionModel.Step[M]
  ): DecisionModel[N, P, T, M] = DecisionModel(name, parameters, reads, steps :+ step)

  /** This model nested in another one, whose state it joins under the entry it is read as. Every parameter is bound to
    * a path that leads to values of its tag type: in the first step, to a parameter of the other model, `.reads(
    * parameters => (redeeming = Redeeming(conference = parameters.conference, code = parameters.code)))`, and in a
    * further one, to what the steps before it found.
    *
    * A parameter takes what has its own cardinality. One that takes a single value can be bound to an optional one or
    * to several as well, and the model's state then has that shape, as the state of any read does: it is optional, or a
    * `Map` from each of the values, which only one of the parameters can be bound to.
    *
    * Scala tuples two or more named arguments into one named tuple, but not a single one, which needs the tuple's own
    * parentheses: `Organizing((conference = parameters.conference))`.
    */
  def apply[X <: AnyNamedTuple, C](bindings: X)(using
      binds: DecisionModel.Binds[X, P, C]
  ): Read.OfModel[DecisionModel.Root[X], Shape.State[C, DecisionModel.State[R]], M] =
    Read.OfModel(this, parameters.map(_._1).zip(binds.bindings(bindings)))

  /** Binds every parameter to a path into the reader's input `I`, with exactly the parameter's shape. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[grimm] def bind[I](
      bindings: Path[I, I] => NamedTuple.Map[DecisionModel.Values[P], [x] =>> Path[I, x]]
  ): DecisionModel.Bound[I, P, DecisionModel.State[R], M] =
    // Read through the named tuple's run-time `Product`: inlining `toTuple` over the abstract `Values[P]` crashes the
    // compiler. Every element is a `Path[I, ?]`, which the parameter's type already checked.
    val paths = bindings(Path.root).asInstanceOf[Product].productIterator.toList.map(_.asInstanceOf[Path[I, ?]])
    DecisionModel.Bound(this, parameters.map(_._1).zip(paths))

  /** Every read of every step, in declaration order. */
  private def all: List[Read[Nothing, ?, M]] = reads.map(_._2) ++ steps.flatMap(_.map(_._2))

  /** Every projection this model reads, in any step and through every model it nests, in declaration order. */
  private[grimm] def projections: List[Projection[?, ?, ?, M]] = all.flatMap(_.projections)

  /** Every constraint whose holders this model reads, in any step and through every model it nests, in declaration
    * order.
    */
  private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = all.flatMap(_.constraints)

  /** Every decision model this one reaches, itself first, then each it nests, depth first in declaration order. */
  private[grimm] def reached: List[DecisionModel[?, ?, ?, M]] = this :: all.flatMap(_.models)

  /** The reads of every step, started from the values of the `parameters`, giving their states in declaration order. */
  private[grimm] def start(parameters: Tuple): Fold[M, Tuple] =
    steps.foldLeft(DecisionModel.start(reads, parameters)): (before, step) =>
      Fold.Following(before, DecisionModel.start(step, _))

object DecisionModel:
  /** The reads of one step by their names, each keyed by a path into the state of the steps before it. */
  type Step[M] = List[(String, Read[Nothing, ?, M])]

  /** What the parameters are bound to: their tag values, under their names. */
  type Values[P <: AnyNamedTuple] = NamedTuple.Map[P, Parameter.Value]

  /** The parameters as the model's reads see them: each value with its tag type, under its name. */
  type Arguments[P <: AnyNamedTuple] = NamedTuple.Map[P, Parameter.Of]

  /** The state a model with reads `R` gives `decide`: every read's state under its name. */
  type State[R <: AnyNamedTuple] = NamedTuple.Map[R, Read.State]

  /** What the paths of the bindings `X` start from: the parameters of the model that nests another one, or the state of
    * the steps before. Bindings without paths start from anything.
    */
  type Root[X <: AnyNamedTuple] = NamedTuple.DropNames[X] match
    case Path.To[r, ?] *: ? => r
    case EmptyTuple         => Any

  /** A decision model being declared, before it has its reads. */
  final class Builder[N <: String, P <: AnyNamedTuple, M] @publicInBinary private[grimm] (
      name: N,
      parameters: List[(String, Parameter.Declaration)]
  ):
    /** Declares what the model reads first, each read keyed by a path into the parameters:
      * `.reads(parameters => (seats = Seats.of(parameters.session), agenda = Agenda.of(parameters.user)))`.
      */
    inline def reads[Ns <: Tuple, Vs <: Tuple](
        declare: Path[Arguments[P], Arguments[P]] => NamedTuple.NamedTuple[Ns, Vs]
    )(using
        read: Tuple.Union[Vs] <:< Read[Arguments[P], ?, M]
    ): DecisionModel[N, P, NamedTuple.NamedTuple[Ns, Vs], M] =
      DecisionModel(name, parameters, Several.named(declare(Path.root)), steps = Nil)

  /** What a parameter of a nested model is bound to: the names of the path, and the `values` it leads to, each of which
    * the model is read for, as many as `cardinality` says.
    */
  final class Binding[R] private[grimm] (
      val path: List[String],
      val cardinality: Parameter.Cardinality,
      private[grimm] val values: R => Option[Set[Any]]
  )

  /** Proof that the bindings `X` bind every parameter of `P`, in order and by its name, to a path from one root that
    * leads to values of its tag type, and that they give the model's state the shape `C`.
    */
  @implicitNotFound(
    "The bindings ${X} must bind every parameter of the nested model, in the order ${P} declares them, to values of the same tag type: one, an optional one or a set of them, as the parameter takes, or, for one of the parameters that take a single value, several"
  )
  sealed trait Binds[X <: AnyNamedTuple, P <: AnyNamedTuple, C]:
    private[grimm] def bindings(paths: X): List[Binding[Root[X]]]

  object Binds:
    given [Ns <: Tuple, Xs <: Tuple, Ps <: Tuple, C]
      => (
          every: Every[Root[NamedTuple.NamedTuple[Ns, Xs]], Xs, Ps, C]
    ) => Binds[NamedTuple.NamedTuple[Ns, Xs], NamedTuple.NamedTuple[Ns, Ps], C]:
      override private[grimm] def bindings(
          paths: NamedTuple.NamedTuple[Ns, Xs]
      ): List[Binding[Root[NamedTuple.NamedTuple[Ns, Xs]]]] = every.bindings(paths.toTuple)

  /** Proof that the paths `Xs` from an `R` lead to values for the parameters declared as `Ps`, one after the other. */
  sealed trait Every[R, Xs <: Tuple, Ps <: Tuple, C]:
    private[grimm] def bindings(paths: Xs): List[Binding[R]]

  object Every:
    given none: [R] => Every[R, EmptyTuple, EmptyTuple, Shape.One]:
      override private[grimm] def bindings(paths: EmptyTuple): List[Binding[R]] = Nil

    given next: [R, T, X, D, Xs <: Tuple, Ps <: Tuple, C, Rest, B]
      => (path: T <:< Path.To[R, X])
      => (takes: Takes[X, Parameter.Of[D], C])
      => (rest: Every[R, Xs, Ps, Rest])
      => Shape.Both[C, Rest, B] => Every[R, T *: Xs, D *: Ps, B]:
      override private[grimm] def bindings(paths: T *: Xs): List[Binding[R]] =
        val to = path(paths.head)
        Binding(to.names, takes.cardinality, root => takes.values(to.read(root))) :: rest.bindings(paths.tail)

  /** Proof that the parameter `Q` takes an `X`, what a path leads to, for which its model's state has the shape `C`. */
  sealed trait Takes[X, Q, C]:
    private[grimm] def cardinality: Parameter.Cardinality

    /** The values the parameter takes for `value`, one after the other, or `None` if they are absent. */
    private[grimm] def values(value: X): Option[Set[Any]]

  object Takes:
    /** A parameter that takes one value takes each of the keys, however many. */
    given one: [X, K <: String, V, C] => (keys: Keys[X, K, V, C]) => Takes[X, Parameter[K, V], C]:
      override private[grimm] def cardinality: Parameter.Cardinality = keys.cardinality
      override private[grimm] def values(value: X): Option[Set[Any]] = keys.in(value).map(_.toSet)

    // The shape is found first and compared then: a `Keys` that is asked for one can't work out which it came from
    given optional: [X, K <: String, V, C]
      => (keys: Keys[X, K, V, C])
      => (C =:= Shape.Optional) => Takes[X, Parameter.Optional[K, V], Shape.One]:
      override private[grimm] def cardinality: Parameter.Cardinality = Parameter.Cardinality.One
      override private[grimm] def values(value: X): Option[Set[Any]] = Some(Set(keys.in(value).flatMap(_.headOption)))

    given each: [X, K <: String, V, C]
      => (keys: Keys[X, K, V, C])
      => (C =:= Shape.Each[V]) => Takes[X, Parameter.Each[K, V], Shape.One]:
      override private[grimm] def cardinality: Parameter.Cardinality = Parameter.Cardinality.One
      override private[grimm] def values(value: X): Option[Set[Any]] = Some(Set(keys.in(value).getOrElse(Set.empty)))

  /** The model a command or an automation declares inline, `.reads(input => (seats = Seats.of(input.session)))`, named
    * `name` after it: one parameter per keyed read, under the read's name, of the tag type its read is keyed by and
    * with its cardinality, bound to the read's path into the input. A global projection is read as it is, with no
    * parameter.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[grimm] def inline[I, S, M](name: String, reads: List[(String, Read.Inline[I, M])]): Bound[I, ?, S, M] =
    val keyed = reads.collect { case (entry, read: Read.OfKey[I, ?, M] @unchecked) => entry -> read }
    val desugared: List[(String, Read[Arguments[AnyNamedTuple], ?, M])] = reads.map:
      case (entry, read: Read.OfKey[I, ?, M] @unchecked) =>
        val index = keyed.indexWhere((name, _) => name == entry)
        // The parameter is bound to the keys that the read finds in the input, and nothing else reads it
        val keys = (parameters: Arguments[AnyNamedTuple]) =>
          parameters.asInstanceOf[Product].productElement(index).asInstanceOf[Option[Set[Any]]]
        entry -> Read.OfKey(read.keyed, List(entry), read.cardinality, keys)
      case (entry, global: GlobalProjection[?, ?, ?, M] @unchecked) => entry -> global
    // `new`, because `Bound` alone also names the top-level bound of a range
    new Bound(
      DecisionModel(
        name,
        keyed.map((entry, read) => entry -> Parameter.Declaration(read.keyed.by, read.cardinality)),
        desugared,
        steps = Nil
      ),
      keyed.map((entry, read) => entry -> Path(read.path, read.keys))
    )

  /** A model with its parameters bound to paths into a reader's input `I`, giving the state `S`. */
  final class Bound[I, P <: AnyNamedTuple, S, M] private[grimm] (
      val model: DecisionModel[?, P, ?, M],
      val bindings: List[(String, Path[I, ?])]
  ):
    /** The query this model starts reading with for `input`: the OR of every query item its first step reads, if it
      * reads anything. A further step selects more once it has something to read by.
      */
    def query(input: I): Option[Query] = NonEmptyList.fromList(start(input).unread(read = Nil)).map(Query.Items(_))

    /** This model, declared inline by its reader, with one more step, which reads `step` and makes its state a `T`. */
    private[grimm] def following[T](step: Step[M]): Bound[I, P, T, M] = new Bound(model.following(step), bindings)

    // Named tuples are tuples at run time, so the reads' states in declaration order are the model's state
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    private[grimm] def start(input: I): Fold[M, S] =
      model.start(Tuple.fromArray(bindings.map((_, path) => path.read(input)).toArray[Any])).asInstanceOf[Fold[M, S]]

  /** The reads of one `step` side by side, each started from `root`, the parameters or the state of the steps before,
    * which their paths were declared from.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def start[M](step: Step[M], root: Tuple): Fold[M, Tuple] =
    val folds = step.map((_, read) => read.asInstanceOf[Read[Any, Any, M]].start(root))
    Fold.Many(folds, states => Tuple.fromArray(states.toArray[Any]))
