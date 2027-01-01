package io.taig.grimm

import java.time.Instant
import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary
import scala.annotation.unused

/** Declared work on the rows of an inline read model that are due, the most urgent first: a permanent literal name `N`,
  * the lookup it takes its rows through, each with a key `K` and a state `S`, the decision model it reads, the port it
  * calls, if any, as the tuple `P` of at most one port, and two commands. The first, which every attempt issues, emits
  * the event types named `E` and is supplied the values `Sup`. The last, which it issues once all of its `attempts` at
  * a row failed, emits `L` and is supplied `LS`.
  *
  * For each row it takes it does what an [[Automation]] does for an event (ADR 0068). It reads its model at one head
  * and unguarded, calls its port, and issues its command, whose events move the row on or take it off what the lookup
  * finds. The row itself isn't watched meanwhile: the command reads what it decides on, and guards it. It reads every
  * event with the metadata `metadata`.
  *
  * It is at least once: a port may be called again for a row, and the `fresh` values of a command are derived from the
  * job, the row's key and the position of the last event in the row, so an attempt made again issues the command with
  * the same ids.
  */
final class Job[
    N <: String,
    K,
    S,
    P <: Tuple,
    E <: String,
    Sup <: AnyNamedTuple,
    L <: String,
    LS <: AnyNamedTuple,
    M
] private[grimm] (
    val name: N,
    val metadata: Metadata[M],
    declaredTaking: => Job.Taking[?, K, S, ?],
    private[grimm] val work: Job.Work[Lookup.Row[K, S], ?, ?, E, Sup, ?, L, LS, M],
    val attempts: Int
):
  /** What this job takes its rows through. Read when it is first asked for, not while the job is declared, as the read
    * model's object may need the one that holds the job (ADR 0064).
    */
  private[grimm] lazy val taking: Job.Taking[?, K, S, ?] = declaredTaking

  /** The lookup this job takes its rows through. */
  def lookup: Lookup.Due[?, K, S, ?, ?] = taking.lookup

  /** The port this job calls, if it calls one. */
  val port: Option[Port[?, ?, ?]] = work.call.map(_.port)

  /** The command that each attempt at a row issues. */
  val command: Command[?, ?, ?, ?, E, ?, Sup, M] = work.issue.command

  /** The command this job gives a row up with, once its last attempt failed. */
  val lastCommand: Command[?, ?, ?, ?, L, ?, LS, M] = work.lastIssue.command

  /** The rejections that this job drops, whichever of its two commands ends in them. */
  val drops: List[Rejection[?]] = work.issue.drops

  /** The names of the rejections this job drops. */
  val dropped: List[String] = drops.map(_.name)

object Job:
  /** The name of a job. */
  type Name[X] <: String = X match
    case Job[n, ?, ?, ?, ?, ?, ?, ?, ?] => n

  /** The ports a job calls, as a tuple of at most one. */
  type Ports[X] <: Tuple = X match
    case Job[?, ?, ?, p, ?, ?, ?, ?, ?] => p

  /** What a job takes its rows through: the `lookup`, and the arguments its filters but the time are fixed to,
    * `others`.
    */
  final private[grimm] class Taking[N <: String, K, S, A](
      val lookup: Lookup.Due[N, K, S, A, ?],
      others: Lookup.Untimed[A]
  ):
    /** What the lookup is asked with at the time `at`, as JSON: one value per filter, the time among them. */
    def arguments(at: Instant): List[io.circe.Json] = Comparison.arguments(lookup, lookup.timed(others, at))

    /** Whether the lookup finds a row whose state is `state` at the time `at`, as every store decides it, or why none
      * can tell.
      */
    def finds(state: S, at: Instant): Either[String, Boolean] =
      Comparison.finds(lookup)(lookup.timed(others, at), state)

    /** What keeps any two stores from comparing one of the fixed arguments alike, if anything does. */
    def incomparable: Option[String] = Comparison.comparable(lookup)(arguments(at = Instant.EPOCH)).left.toOption

  /** A `row` that a job took, with the `position` of the last event in it. */
  final private[grimm] case class Taken[K, S](row: Lookup.Row[K, S], position: Position)

  /** What a job does with a row `X`: it reads its `model`, giving the state `S`, makes its `call`, if it has one, and
    * issues its command, or its last one without a call.
    */
  final private[grimm] class Work[X, S, I, E <: String, Sup <: AnyNamedTuple, J, L <: String, LS <: AnyNamedTuple, M](
      val model: Option[DecisionModel.Bound[X, ?, S, M]],
      val call: Option[Reaction.Call[X, S]],
      val issue: Reaction.Issue[X, S, I, E, Sup, M],
      val lastIssue: Reaction.Issue[X, S, J, L, LS, M]
  )

  /** Proof that a read model of the delivery `D` is up to date with every command that returned. */
  @implicitNotFound(
    "A job takes its rows from an inline read model only: one that is ${D} could still show a row that the job is done with"
  )
  sealed trait Current[D]

  object Current:
    given Current[Delivery.Inline.type] = new Current[Delivery.Inline.type] {}

  /** Proof that the number of attempts `V` is a positive literal. */
  @implicitNotFound("A job's number of attempts is a positive literal, but ${V} isn't")
  sealed trait Attempts[V <: Int]

  object Attempts:
    given [V <: Int] => (@unused positive: scala.compiletime.ops.int.>[V, 0] =:= true) => Attempts[V] =
      new Attempts[V] {}

  /** A job being declared, before it knows what it takes its rows through. */
  final class Named[N <: String, M] private[grimm] (name: N, schema: Metadata[M]):
    /** Takes the rows that `lookup` finds, whose only filter is the time at which the job looks:
      * `.takes(Reminders.next)`.
      */
    def takes[R <: String, K, S, D <: Delivery](lookup: => Lookup.Due[R, K, S, Instant, D])(using
        @unused current: Current[D]
    ): Taker[N, K, S, M] = Taker(name, schema, Taking[R, K, S, Instant](lookup, ()))

    /** Takes the rows that `lookup` finds with `arguments`, those of its filters but the time, at which the job looks:
      * `.takes(OpenTranslations.byUrgency)(true)`. They are the same for every row, and part of the declaration. Most
      * often one of them keeps a row that is done with off the list, as a read model never lets go of a row.
      */
    def takes[R <: String, K, S, A, D <: Delivery](lookup: => Lookup.Due[R, K, S, A, D])(
        arguments: Lookup.Untimed[A]
    )(using @unused current: Current[D]): Taker[N, K, S, M] =
      Taker(name, schema, Taking[R, K, S, A](lookup, arguments))

  /** What a job takes, and the decision model giving the state `Q` it reads for a row, if any. */
  sealed class Builder[N <: String, K, S, Q, M] @publicInBinary private[grimm] (
      name: N,
      schema: Metadata[M],
      taking: => Taking[?, K, S, ?],
      model: Option[DecisionModel.Bound[Lookup.Row[K, S], ?, Q, M]]
  ):
    /** Calls `port` with the request `request` builds from the row and the state, or skips the row with `None` before
      * the call: `.calls(Translator)((row, state) => Option.when(…)(…))`. A job that calls a port goes on to issue a
      * command, as nothing else would take the row off the list.
      */
    def calls[PN <: String, A, R](port: Port[PN, A, R])(
        request: (Lookup.Row[K, S], Q) => Option[A]
    ): Calling[N, K, S, Q, PN, A, R, M] = Calling(name, schema, taking, model, port, request)

    /** Issues `command` with the input `input` builds from the row, the state and `()`, which stands for the response
      * of the port it doesn't call, or skips the row with `None`.
      */
    def issues[I, E <: String, Sup <: AnyNamedTuple](command: Command[?, I, ?, ?, E, ?, Sup, M])(
        input: (Lookup.Row[K, S], Q, Unit) => Option[I]
    ): Issuing[N, K, S, Q, EmptyTuple, I, E, Sup, M] =
      val answered = (row: Lookup.Row[K, S], state: Q, _: Any) => input(row, state, ())
      Issuing(name, schema, taking, model, call = None)(command, answered, drops = Nil)

  /** A job being declared that knows what it takes, before it reads anything, which it may do once, with either form of
    * `reads`.
    */
  final class Taker[N <: String, K, S, M] @publicInBinary private[grimm] (
      name: N,
      schema: Metadata[M],
      taking: => Taking[?, K, S, ?]
  ) extends Builder[N, K, S, NamedTuple.Empty, M](name, schema, taking, model = None):
    /** The one decision model this job reads, at the head and unguarded, with every parameter bound to a path into the
      * row, its `key` or its `state`: `.reads(Registration)(row => (session = row.key, user = row.state.user))`. A
      * named model has its own read steps, and the job that reads it can't add one.
      */
    def reads[P <: AnyNamedTuple, R <: AnyNamedTuple](model: DecisionModel[?, P, R, M])(
        bindings: Path[Lookup.Row[K, S], Lookup.Row[K, S]] => NamedTuple.Map[DecisionModel.Values[P], [x] =>> Path[
          Lookup.Row[K, S],
          x
        ]]
    ): Builder[N, K, S, DecisionModel.State[R], M] = Builder(name, schema, taking, Some(model.bind(bindings)))

    /** The one decision model this job reads, declared inline and named after the job, each read keyed by a path into
      * the row, its `key` or its `state`: `.reads(row => (abstract = AbstractStatus.of(row.key)))`.
      */
    inline def reads[Ns <: Tuple, Vs <: Tuple](
        declare: Path[Lookup.Row[K, S], Lookup.Row[K, S]] => NamedTuple.NamedTuple[Ns, Vs]
    )(using
        read: Tuple.Union[Vs] <:< Read.Inline[Lookup.Row[K, S], M]
    ): Reading[N, K, S, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]], M] =
      reading(Several.named(declare(Path.root)))

    @publicInBinary private[grimm] def reading[Q <: AnyNamedTuple](
        reads: List[(String, Read.Inline[Lookup.Row[K, S], M])]
    ): Reading[N, K, S, Q, M] = Reading(name, schema, taking, DecisionModel.inline(name, reads))

  /** A job being declared that reads a model it declares inline, in the read steps so far, giving the state `Q`. */
  final class Reading[N <: String, K, S, Q <: AnyNamedTuple, M] @publicInBinary private[grimm] (
      name: N,
      schema: Metadata[M],
      taking: => Taking[?, K, S, ?],
      model: DecisionModel.Bound[Lookup.Row[K, S], ?, Q, M]
  ) extends Builder[N, K, S, Q, M](name, schema, taking, Some(model)):
    /** What this job reads next, each read keyed by a path into the state of the read steps before it, or a global
      * projection read as it is, as an automation's [[Automation.Reading.thenReads]].
      */
    inline def thenReads[Ns <: Tuple, Vs <: Tuple](declare: Path[Q, Q] => NamedTuple.NamedTuple[Ns, Vs])(using
        read: Tuple.Union[Vs] <:< Read.Inline[Q, M]
    ): Reading[N, K, S, NamedTuple.Concat[Q, DecisionModel.State[NamedTuple.NamedTuple[Ns, Vs]]], M] =
      distinct["reads", Tuple.Concat[NamedTuple.Names[Q], Ns]]
      following(Several.named(declare(Path.root)))

    @publicInBinary private[grimm] def following[R <: AnyNamedTuple](
        step: DecisionModel.ReadStep[M]
    ): Reading[N, K, S, R, M] = Reading(name, schema, taking, model.following(step))

  /** A job being declared that calls `port`, before it knows the command it issues with the response. */
  final class Calling[N <: String, K, S, Q, PN <: String, A, R, M] private[grimm] (
      name: N,
      schema: Metadata[M],
      taking: => Taking[?, K, S, ?],
      model: Option[DecisionModel.Bound[Lookup.Row[K, S], ?, Q, M]],
      port: Port[PN, A, R],
      request: (Lookup.Row[K, S], Q) => Option[A]
  ):
    /** Issues `command` after calling the port, with the input `input` builds from the row, the state and the port's
      * response `R`, or skips the row with `None`.
      */
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def issues[I, E <: String, Sup <: AnyNamedTuple](command: Command[?, I, ?, ?, E, ?, Sup, M])(
        input: (Lookup.Row[K, S], Q, R) => Option[I]
    ): Issuing[N, K, S, Q, Port[PN, A, R] *: EmptyTuple, I, E, Sup, M] =
      // The response is the one the port's handler answered the request this job built with
      val answered =
        (row: Lookup.Row[K, S], state: Q, response: Any) => input(row, state, response.asInstanceOf[R])
      Issuing(name, schema, taking, model, Some(Reaction.Call(port, request)))(command, answered, drops = Nil)

  /** A job that issues a command, before it knows when it gives a row up, and with what. */
  final class Issuing[
      N <: String,
      K,
      S,
      Q,
      P <: Tuple,
      I,
      E <: String,
      Sup <: AnyNamedTuple,
      M
  ] private[grimm] (
      name: N,
      schema: Metadata[M],
      taking: => Taking[?, K, S, ?],
      model: Option[DecisionModel.Bound[Lookup.Row[K, S], ?, Q, M]],
      call: Option[Reaction.Call[Lookup.Row[K, S], Q]]
  )(
      command: Command[?, I, ?, ?, E, ?, Sup, M],
      input: (Lookup.Row[K, S], Q, Any) => Option[I],
      drops: List[Rejection[?]]
  ):
    /** The rejections that this job drops, a single one or a tuple of them: `.drops(AbstractChanged)`. They say that
      * the row was overtaken, so neither command has anything left to do, and ending in one isn't an error. Any other
      * is.
      */
    def drops[X](rejections: X)(using several: Several[X, Rejection[?]]): Issuing[N, K, S, Q, P, I, E, Sup, M] =
      Issuing(name, schema, taking, model, call)(command, input, several.toList(rejections))

    /** Gives a row up once `attempts` of them failed, and issues `command` instead, without calling the port again,
      * with the input `input` builds from the row and the state:
      * `.givesUp(attempts = 3)(recordFailure)((row, state) => …)`. An attempt also failed if the row is as it was after
      * it, such as one that skipped the row. This command can't skip it, since it has to move the row on or take it off
      * the list, as any other. Nothing comes after it, so it is tried again until it does. An event in the row gives it
      * all of its attempts again (ADR 0072).
      */
    def givesUp[V <: Int & Singleton, J, L <: String, LS <: AnyNamedTuple](attempts: V)(
        command: Command[?, J, ?, ?, L, ?, LS, M]
    )(
        input: (Lookup.Row[K, S], Q) => J
    )(using @unused positive: Attempts[V]): GivingUp[N, K, S, Q, P, I, E, Sup, J, L, LS, M] =
      GivingUp(name, schema, taking, model, call)(this.command, this.input, drops)(attempts, command, input)

  /** A job that knows when it gives a row up, before it knows the metadata its commands are issued with. */
  final class GivingUp[
      N <: String,
      K,
      S,
      Q,
      P <: Tuple,
      I,
      E <: String,
      Sup <: AnyNamedTuple,
      J,
      L <: String,
      LS <: AnyNamedTuple,
      M
  ] private[grimm] (
      name: N,
      schema: Metadata[M],
      taking: => Taking[?, K, S, ?],
      model: Option[DecisionModel.Bound[Lookup.Row[K, S], ?, Q, M]],
      call: Option[Reaction.Call[Lookup.Row[K, S], Q]]
  )(
      command: Command[?, I, ?, ?, E, ?, Sup, M],
      input: (Lookup.Row[K, S], Q, Any) => Option[I],
      drops: List[Rejection[?]]
  )(
      attempts: Int,
      lastCommand: Command[?, J, ?, ?, L, ?, LS, M],
      lastInput: (Lookup.Row[K, S], Q) => J
  ):
    /** The metadata that both commands are issued with, from the row: `.metadata(_ => Author(user = None))`. */
    def metadata(metadata: Lookup.Row[K, S] => M): Job[N, K, S, P, E, Sup, L, LS, M] =
      val issue = Reaction.Issue(command, input, drops, metadata)
      val lastIssue = Reaction.Issue(
        lastCommand,
        (row: Lookup.Row[K, S], state: Q, _: Any) => Some(lastInput(row, state)),
        drops,
        metadata
      )
      Job(name, schema, taking, Work(model, call, issue, lastIssue), attempts)
