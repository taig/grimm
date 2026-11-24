package io.taig.grimm

/** The pure interpreter: from a command's input, supplied values, metadata and a plain list of events, it binds the
  * decision model, routes each event only to the reads whose own query item it matches, folds and decides.
  *
  * The store's runtime calls the same code after its read, so tests and production share one path.
  */
object Interpreter:
  def decide[I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: NamedTuple.AnyNamedTuple, M](
      command: Command[?, I, Rep, S, E, Rej, Sup, M]
  )(input: I, supplied: Sup, metadata: M, events: Iterable[Event[Any, M]]): Either[Rej, Accept[E, Rep]] =
    command.decide(input, state(command)(input, events), supplied, metadata)

  /** The state of the command's decision model after `events`, in their order. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def state[I, S, M](command: Command[?, I, ?, S, ?, ?, ?, M])(input: I, events: Iterable[Event[Any, M]]): S =
    command.model match
      case Some(model) => events.foldLeft(model.start(input))(_.step(_)).state
      // A command that reads no model is decided against the empty named tuple
      case None => EmptyTuple.asInstanceOf[S]

  /** The query of the command's decision model for `input`, which is also its append condition. */
  def query[I](command: Command[?, I, ?, ?, ?, ?, ?, ?])(input: I): Option[Query] =
    command.model.flatMap(_.query(input))
