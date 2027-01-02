package io.taig.grimm

import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary
import scala.compiletime.summonAll
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/** The complete declaration of one bounded context, with a permanent literal name `N`: its event set `T`, its
  * constraints `K`, its commands `C`, its read models `R`, its automations `A` and its jobs `J`, with the metadata `M`.
  * Decision models and projections are reached through the commands, read models, automations and jobs that read them.
  *
  * Every store and runner interprets this one value. It can be walked without its types: what a rule needs that the
  * types don't carry, [[validate]] checks.
  *
  * It reads its read models when they are first asked for, not while it is declared: a read model's object needs its
  * projection and schema, so where one object holds these, the read model and the event model, each of the two objects
  * would otherwise need the other one to be initialized (ADR 0064).
  */
final class EventModel[
    N <: String,
    T <: Tuple,
    K <: Tuple,
    C <: Tuple,
    R <: Tuple,
    A <: Tuple,
    J <: Tuple,
    M
] @publicInBinary private[grimm] (
    val name: N,
    val events: Events[T, M],
    val constraints: List[Constraint[?, ?, ?, ?, ?, ?]],
    val commands: List[Command[?, ?, ?, ?, ?, ?, ?, M]],
    declaredReadModels: => List[ReadModel[?, ?, ?, ?, M]],
    val automations: List[Automation[?, ?, ?, ?, ?, ?, ?, ?, M]],
    val jobs: List[Job[?, ?, ?, ?, ?, ?, ?, ?, M]]
):
  /** The read models, in the order they are declared. Whatever reads them is lazy or a method as well. */
  lazy val readModels: List[ReadModel[?, ?, ?, ?, M]] = declaredReadModels

  /** The command named `name`, if the model has one. */
  def command(name: String): Option[Command[?, ?, ?, ?, ?, ?, ?, M]] = commands.find(_.name == name)

  /** The read model named `name`, if the model has one. */
  def readModel(name: String): Option[ReadModel[?, ?, ?, ?, M]] = readModels.find(_.name == name)

  /** The automation named `name`, if the model has one. */
  def automation(name: String): Option[Automation[?, ?, ?, ?, ?, ?, ?, ?, M]] = automations.find(_.name == name)

  /** The job named `name`, if the model has one. */
  def job(name: String): Option[Job[?, ?, ?, ?, ?, ?, ?, ?, M]] = jobs.find(_.name == name)

  /** The decision models the commands, then the automations and then the jobs read, as they bind them. */
  private val bound: List[DecisionModel.Bound[?, ?, ?, M]] =
    commands.flatMap(_.model.toList) ++ automations.flatMap(_.model.toList) ++ jobs.flatMap(_.work.model.toList)

  /** Every port an automation or a job calls, once: the automations' in the order they are declared, then the jobs'. */
  val ports: List[Port[?, ?, ?]] = once(automations.flatMap(_.port) ++ jobs.flatMap(_.port))

  /** Every decision model a command, an automation or a job reads, and every model those nest, once: the commands' in
    * the order they are declared, then the automations' and the jobs', each model before the ones it nests.
    */
  val decisionModels: List[DecisionModel[?, ?, ?, M]] = once(bound.flatMap(_.model.reached))

  /** Every projection a decision model or a read model reads, once: the decision models' in the order they are reached,
    * then the read models'.
    */
  lazy val projections: List[Projection[?, ?, ?, ?, M]] = once(
    bound.flatMap(_.model.projections) ++ readModels.map(_.projection)
  )

  /** The subjects each erasure event type of the event set erases, by the event type's name: the tag types whose tags
    * among an erasure event's tags name the data subjects it erases.
    */
  val erasing: Map[String, Set[String]] =
    events.types.filter(_.erasing.nonEmpty).map(eventType => (eventType.name: String) -> eventType.erasing.toSet).toMap

  /** The constraints that guard `command`: those it can take out of their bound, with a claim of an at-most-one value
    * or a release of an at-least-one value on an event type it emits.
    */
  def guarding(command: Command[?, ?, ?, ?, ?, ?, ?, ?]): List[Constraint[?, ?, ?, ?, ?, ?]] =
    constraints.filter(_.breaking.exists(edge => command.emits.exists(_.name == edge.eventType.name)))

  /** Every rejection `command` can return: the ones it lists, then those of the constraints that guard it. */
  def rejections(command: Command[?, ?, ?, ?, ?, ?, ?, ?]): List[Rejection[?]] =
    command.rejects ++ guarding(command).map(_.rejection)

  /** Every rule of the model that the types can't check and that doesn't hold, in no particular order of importance.
    * Empty when the model is valid.
    */
  def validate: List[EventModel.Violation] =
    val names = duplicates(decisionModels.map(_.name), "decisionModel") ++
      duplicates(projections.map(_.name), "projection") ++
      duplicates(once(readModels).map(_.name), "readModel") ++
      duplicates(once(automations).map(_.name), "automation") ++
      duplicates(once(jobs).map(_.name), "job") ++
      sharedNames ++
      duplicates(ports.map(_.name), "port")
    // Scala keeps the `val`s of a read model's object apart, but one of them may hold several lookups, named alike
    val lookups = readModels.flatMap: readModel =>
      duplicates(readModel.lookups.map(_.name), s"readModel:${readModel.name}/lookup")
    // What a command emits is checked at compile time, through its type
    val consumed = projections.flatMap(projection => unknown(s"projection:${projection.name}", projection.handles))
    // The metadata an upcaster reads is typed by whichever `Metadata` was given where it was declared
    val foreign = events.types
      .filter(_.upcasts.exists(_.metadata.exists(_ ne events.metadata)))
      .map(eventType => EventModel.Violation.ForeignMetadata(s"eventType:${eventType.name}"))
    names ++ lookups ++ clashingTagTypes ++ clashingEventTypes ++ consumed ++ foreign ++ events.types.flatMap(
      personal
    ) ++
      metadata ++ readModels.flatMap(revealing) ++ constraints.flatMap(claiming) ++ unregistered ++
      commands.flatMap(ambiguous) ++ automations.flatMap(reacting) ++ automations.flatMap(negativeTime) ++
      jobs.flatMap(working)

  /** The jobs that have the name of an automation, under which both would run. */
  private def sharedNames: List[EventModel.Violation] =
    jobs
      .map(_.name: String)
      .filter(automation(_).isDefined)
      .distinct
      .map(name => EventModel.Violation.DuplicateName(s"job:$name"))

  /** The names that different tag types share. A tag is stored under its tag type's name alone, so what one of them
    * wrote is read by the other.
    */
  private def clashingTagTypes: List[EventModel.Violation] =
    clashing(tagTypeReferences)(_.name).map(EventModel.Violation.DuplicateTagType(_, _))

  /** Every constraint the model registers, and then every one a decision model reads the holders of, once. */
  private val reachedConstraints: List[Constraint[?, ?, ?, ?, ?, ?]] =
    once(constraints ++ decisionModels.flatMap(_.constraints))

  /** Every element that refers to event types, by its id, with the ones it refers to: the event set, as `events`, by
    * those it holds, a command by those it emits, a constraint by those that claim and release its values, a projection
    * by those it handles, and an automation by those that trigger it.
    */
  private lazy val eventTypeReferences: List[(String, List[EventType[?, ?, ?]])] =
    val emitting = commands.map(command => s"command:${command.name}" -> command.emits)
    val constrained = reachedConstraints
      .map(constraint => s"constraint:${constraint.name}" -> constraint.edges.map(_.eventType))
    val projected = projections.map(projection => s"projection:${projection.name}" -> projection.eventTypes)
    val triggered = automations.map(automation => s"automation:${automation.name}" -> automation.triggers)
    ("events" -> events.types) :: emitting ++ constrained ++ projected ++ triggered

  /** The names that different event types share. An event is stored and found under its event type's name alone, so
    * what one of them wrote is read as the other, which may have other data or other tags.
    *
    * Unlike a tag type, an event type is only the same as itself: its upcasters, and what converts a record to its
    * data, are functions, so nothing else could tell that two of them agree (ADR 0042).
    */
  private lazy val clashingEventTypes: List[EventModel.Violation] =
    clashing(eventTypeReferences)(_.name).map(EventModel.Violation.DuplicateEventType(_, _))

  /** The names that several different ones of the things `references` holds share, each with the elements that refer to
    * each of those. `references` holds elements, by their ids, with what each refers to, and `name` names that.
    */
  private def clashing[A](references: List[(String, List[A])])(name: A => String): List[(String, List[List[String]])] =
    val referred = references.flatMap((element, things) => things.map(thing => (thing, element)))
    referred
      .map((thing, _) => name(thing))
      .distinct
      .map: shared =>
        val named = referred.filter((thing, _) => name(thing) == shared)
        shared -> named
          .map((thing, _) => thing)
          .distinct
          .map(different => named.collect { case (thing, element) if thing == different => element }.distinct)
      .filter((_, elements) => elements.sizeIs > 1)

  /** Every element that refers to tag types, by its id, with the ones it refers to: an event type by its tags, the
    * subjects it erases and those of its personal values, and a read model by those of its rows. What a command takes
    * and answers isn't kept, so a personal value in it is left out.
    */
  private def tagTypeReferences: List[(String, List[TagType.Reference])] =
    val tagged = events.types.map: eventType =>
      val subjects = eventType.erased ++ survey(eventType).subjects
      s"eventType:${eventType.name}" -> (eventType.selectors.map(_.reference) ++ subjects.map(_.reference))
    val constrained = reachedConstraints.map(constraint => s"constraint:${constraint.name}" -> constraint.tagTypes)
    val deciding = decisionModels.map: decisionModel =>
      s"decisionModel:${decisionModel.name}" -> decisionModel.parameters.map((_, taken) => taken.tagType.reference)
    val projected =
      projections.map(projection => s"projection:${projection.name}" -> projection.keptBy.map(_.reference))
    val kept = readModels.map: readModel =>
      s"readModel:${readModel.name}" -> Personal.Survey(readModel.schema).subjects.map(_.reference)
    val triggered =
      automations.map(automation => s"automation:${automation.name}" -> automation.narrowedBy.map(_.reference))
    tagged ++ constrained ++ deciding ++ projected ++ kept ++ triggered

  /** What the schemas of every version of `eventType` say about personal values. */
  private def survey(eventType: EventType[?, ?, ?]): Personal.Survey =
    eventType.upcasts
      .map(upcast => Personal.Survey(upcast.reader))
      .foldLeft(Personal.Survey(eventType.schema))(_ ++ _)

  /** What breaks the rules of personal values in `eventType`'s data, in any of its versions: one whose subject it
    * doesn't carry as a tag, one inside another, or a field named [[Personal.Field]]. It erases only subjects it
    * carries as a tag, too.
    */
  private def personal(eventType: EventType[?, ?, ?]): List[EventModel.Violation] =
    val element = s"eventType:${eventType.name}"
    val survey = this.survey(eventType)
    val carried = eventType.selectors.map(_.tagType: String).toSet
    named(survey.subjects).filterNot(carried.contains).map(EventModel.Violation.UncarriedSubject(element, _)) ++
      named(survey.nested).map(EventModel.Violation.NestedPersonal(element, _)) ++
      Option.when(survey.reserved)(EventModel.Violation.ReservedField(element)) ++
      eventType.erasing.filterNot(carried.contains).map(EventModel.Violation.UncarriedErasure(element, _))

  /** The names of `subjects`, each once and in order. */
  private def named(subjects: List[Subject[?, ?]]): List[String] = subjects.map(_.name: String).distinct.sorted

  /** What `readModel`'s lookups read a personal value by as it is written, rather than through [[Path.revealed]], so a
    * shredded one would still be compared, ordered and counted as something.
    */
  private def revealing(readModel: ReadModel[?, ?, ?, ?, ?]): List[EventModel.Violation] =
    readModel.lookups.flatMap: lookup =>
      lookup.derived
        .filter(derived => Personal.Survey(derived.column.schema).subjects.nonEmpty)
        .map(derived =>
          EventModel.Violation.PersonalLookup(s"readModel:${readModel.name}/lookup:${lookup.name}", derived.path)
        )

  /** What breaks the rules of personal values in the metadata: it holds none, nor a field named [[Personal.Field]]. */
  private def metadata: List[EventModel.Violation] =
    val survey = Personal.Survey(events.metadata.schema)
    Option.when(survey.subjects.nonEmpty)(EventModel.Violation.PersonalMetadata("metadata")).toList ++
      Option.when(survey.reserved)(EventModel.Violation.ReservedField("metadata"))

  /** What breaks the rules of an automation that issues a command: a command the event model doesn't declare, or a
    * rejection it drops that its command can't return. What triggers it, and that it calls a port or issues a command,
    * is checked at compile time, through its type.
    */
  private def reacting(automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, M]): List[EventModel.Violation] =
    issuing(s"automation:${automation.name}", automation.command.toList, automation.drops)

  /** What breaks the rules of a job: a read model or a command, the last one included, that the event model doesn't
    * declare, an argument of its lookup that no two stores compare alike, or a rejection it drops that neither of its
    * commands can return. That it takes the rows of an inline read model that are due, and that it has both commands,
    * is checked at compile time.
    */
  private def working(job: Job[?, ?, ?, ?, ?, ?, ?, ?, M]): List[EventModel.Violation] =
    val element = s"job:${job.name}"
    val readModel = job.lookup.readModel
    val undeclared = Option.unless(readModels.exists(_ eq readModel)):
      EventModel.Violation.UndeclaredReadModel(element, readModel.name)
    val incomparable =
      job.taking.incomparable.map(EventModel.Violation.IncomparableArguments(element, job.lookup.name, _))
    undeclared.toList ++ incomparable ++ issuing(element, once(List(job.command, job.lastCommand)), job.drops)

  /** What breaks the rules of `element`, which issues `issued`, if it issues any command, and drops the rejections
    * `drops`.
    */
  private def issuing(
      element: String,
      issued: List[Command[?, ?, ?, ?, ?, ?, ?, M]],
      drops: List[Rejection[?]]
  ): List[EventModel.Violation] =
    val undeclared = issued
      .filterNot(command => commands.exists(_ eq command))
      .map(command => EventModel.Violation.UndeclaredCommand(element, command.name))
    val returned = issued.flatMap(rejections).map(_.name)
    val impossible = drops
      .map(_.name)
      .filterNot(returned.contains)
      .map(EventModel.Violation.UnreturnedRejection(element, issued.map(_.name), _))
    undeclared ++ impossible

  /** What breaks the rule that the time for which an automation tries an event isn't negative. */
  private def negativeTime(automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, M]): Option[EventModel.Violation] =
    automation.givesUpAfter
      .filter(_ < Duration.Zero)
      .map(EventModel.Violation.NegativeTime(s"automation:${automation.name}", _))

  /** What breaks the rules of a constraint's claims and releases: an event type outside the event set, a path that
    * isn't a tag selector its event type declares for that tag type, or a bare tag type it doesn't declare at all.
    */
  private def claiming(constraint: Constraint[?, ?, ?, ?, ?, ?]): List[EventModel.Violation] =
    val element = s"constraint:${constraint.name}"
    val outside = unknown(element, constraint.edges.map(_.eventType.name).distinct)
    val undeclared = constraint.edges.flatMap: edge =>
      edge.selected
        .filterNot: (tagType, path) =>
          edge.eventType.selectors.exists(selector => selector.tagType == tagType && path.forall(_ == selector.path))
        .map: (tagType, path) =>
          EventModel.Violation.UndeclaredTag(element, edge.eventType.name, tagType, path.getOrElse(Nil))
    outside ++ undeclared.distinct

  /** A constraint whose holders a decision model reads, but which the model doesn't register, so nothing guards it. */
  private val unregistered: List[EventModel.Violation] =
    once(decisionModels.flatMap(_.constraints))
      .filterNot(constraint => constraints.exists(_ eq constraint))
      .map(constraint => EventModel.Violation.UnregisteredConstraint(s"constraint:${constraint.name}"))

  /** Two different rejections of the same name that `command` can return, which a scenario can't tell apart. */
  private def ambiguous(command: Command[?, ?, ?, ?, ?, ?, ?, ?]): List[EventModel.Violation] =
    val names = once(rejections(command)).map(_.name)
    names
      .diff(names.distinct)
      .distinct
      .map(name => EventModel.Violation.DuplicateName(s"command:${command.name}/rejection:$name"))

  private def duplicates(names: List[String], kind: String): List[EventModel.Violation] =
    names.diff(names.distinct).distinct.map(name => EventModel.Violation.DuplicateName(s"$kind:$name"))

  private def unknown(element: String, eventTypes: Iterable[String]): List[EventModel.Violation] =
    eventTypes.toList.filter(events.find(_).isEmpty).map(EventModel.Violation.UnknownEventType(element, _))

  /** `elements` without repeated references to the same declaration, so two declarations that merely share a name are
    * both kept.
    */
  private def once[A <: AnyRef](elements: List[A]): List[A] =
    elements.foldLeft(List.empty[A])((kept, element) => if kept.exists(_ eq element) then kept else kept :+ element)

object EventModel:
  /** The commands of an event model, as a tuple of their types. */
  type Commands[X] <: Tuple = X match
    case EventModel[?, ?, ?, c, ?, ?, ?, ?] => c

  /** The constraints of an event model, as a tuple of their types. */
  type Constraints[X] <: Tuple = X match
    case EventModel[?, ?, k, ?, ?, ?, ?, ?] => k

  /** The read models of an event model, as a tuple of their types. */
  type ReadModels[X] <: Tuple = X match
    case EventModel[?, ?, ?, ?, r, ?, ?, ?] => r

  /** The automations of an event model, as a tuple of their types. */
  type Automations[X] <: Tuple = X match
    case EventModel[?, ?, ?, ?, ?, a, ?, ?] => a

  /** The jobs of an event model, as a tuple of their types. */
  type Jobs[X] <: Tuple = X match
    case EventModel[?, ?, ?, ?, ?, ?, j, ?] => j

  /** The ports the automations and the jobs of an event model call, as a tuple of their types, one per automation or
    * job that calls one. A port that several of them call is in it as often.
    */
  type Ports[X] = Tuple.Concat[Tuple.FlatMap[Automations[X], Automation.Ports], Tuple.FlatMap[Jobs[X], Job.Ports]]

  /** The names of the event types of an event model's event set, as a union. */
  type EventTypeNames[X] = X match
    case EventModel[?, t, ?, ?, ?, ?, ?, ?] => Tuple.Union[Tuple.Map[t, EventType.Name]]

  /** The metadata of an event model. */
  type Meta[X] = X match
    case EventModel[?, ?, ?, ?, ?, ?, ?, m] => m

  /** The rejections of the constraints of the event model `X` that guard a command emitting the event types named `E`,
    * which join the command's own.
    */
  type Refusals[X, E] = Constraint.Refusals[Constraints[X], E]

  /** Starts the declaration of the event model named `name`:
    * `EventModel("Conference")(events, constraints = (…), commands = (…))`.
    */
  def apply[N <: String & Singleton](name: N): Builder[N] = Builder(name)

  /** An event model being declared, before it has its elements. */
  final class Builder[N <: String] private[EventModel] (name: N):
    /** The event model of `events` and `commands`, a single command or a tuple of them, without constraints. */
    inline def apply[T <: Tuple, M, X](events: Events[T, M], commands: X)(using
        several: Several[X, Command[?, ?, ?, ?, ?, ?, ?, M]]
    ): EventModel[N, T, EmptyTuple, Several.Tupled[X], EmptyTuple, EmptyTuple, EmptyTuple, M] =
      distinct["commands", Tuple.Map[Several.Tupled[X], Command.Name]]
      emitsOnly[Several.Tupled[X], Tuple.Union[Tuple.Map[T, EventType.Name]]]
      new EventModel(
        name,
        events,
        constraints = Nil,
        several.toList(commands),
        declaredReadModels = Nil,
        automations = Nil,
        jobs = Nil
      )

    /** The event model of `events`, `constraints` and `commands`, each a single declaration or a tuple of them. No two
      * of its constraints or of its commands share a name, and its commands only emit event types of `events`, which is
      * checked at compile time.
      */
    inline def apply[T <: Tuple, M, Y, X](events: Events[T, M], constraints: Y, commands: X)(using
        constrained: Several[Y, Constraint[?, ?, ?, ?, ?, ?]],
        several: Several[X, Command[?, ?, ?, ?, ?, ?, ?, M]]
    ): EventModel[N, T, Several.Tupled[Y], Several.Tupled[X], EmptyTuple, EmptyTuple, EmptyTuple, M] =
      distinct["constraints", Tuple.Map[Several.Tupled[Y], Constraint.Name]]
      distinct["commands", Tuple.Map[Several.Tupled[X], Command.Name]]
      emitsOnly[Several.Tupled[X], Tuple.Union[Tuple.Map[T, EventType.Name]]]
      new EventModel(
        name,
        events,
        constrained.toList(constraints),
        several.toList(commands),
        declaredReadModels = Nil,
        automations = Nil,
        jobs = Nil
      )

    /** The event model of `events`, `constraints`, `commands` and `readModels`, each a single declaration or a tuple of
      * them. No two of its read models share a name, which is checked at compile time like its other names. The read
      * models are written out here, as a `val` that holds a tuple of them needs their objects before they are asked
      * for.
      */
    inline def apply[T <: Tuple, M, Y, X, Z](events: Events[T, M], constraints: Y, commands: X, readModels: => Z)(using
        constrained: Several[Y, Constraint[?, ?, ?, ?, ?, ?]],
        several: Several[X, Command[?, ?, ?, ?, ?, ?, ?, M]],
        read: Several[Z, ReadModel[?, ?, ?, ?, M]]
    ): EventModel[N, T, Several.Tupled[Y], Several.Tupled[X], Several.Tupled[Z], EmptyTuple, EmptyTuple, M] =
      distinct["constraints", Tuple.Map[Several.Tupled[Y], Constraint.Name]]
      distinct["commands", Tuple.Map[Several.Tupled[X], Command.Name]]
      distinct["read models", Tuple.Map[Several.Tupled[Z], ReadModel.Name]]
      emitsOnly[Several.Tupled[X], Tuple.Union[Tuple.Map[T, EventType.Name]]]
      new EventModel(
        name,
        events,
        constrained.toList(constraints),
        several.toList(commands),
        read.toList(readModels),
        automations = Nil,
        jobs = Nil
      )

    /** The event model of `events`, `constraints`, `commands`, `readModels` and `automations`, each a single
      * declaration or a tuple of them. No two of its automations share a name, which is checked at compile time like
      * its other names.
      */
    inline def apply[T <: Tuple, M, Y, X, Z, W](
        events: Events[T, M],
        constraints: Y,
        commands: X,
        readModels: => Z,
        automations: W
    )(using
        constrained: Several[Y, Constraint[?, ?, ?, ?, ?, ?]],
        several: Several[X, Command[?, ?, ?, ?, ?, ?, ?, M]],
        read: Several[Z, ReadModel[?, ?, ?, ?, M]],
        reacting: Several[W, Automation[?, ?, ?, ?, ?, ?, ?, ?, M]]
    ): EventModel[N, T, Several.Tupled[Y], Several.Tupled[X], Several.Tupled[Z], Several.Tupled[W], EmptyTuple, M] =
      distinct["constraints", Tuple.Map[Several.Tupled[Y], Constraint.Name]]
      distinct["commands", Tuple.Map[Several.Tupled[X], Command.Name]]
      distinct["read models", Tuple.Map[Several.Tupled[Z], ReadModel.Name]]
      distinct["automations", Tuple.Map[Several.Tupled[W], Automation.Name]]
      emitsOnly[Several.Tupled[X], Tuple.Union[Tuple.Map[T, EventType.Name]]]
      triggeredOnly[Several.Tupled[W], Tuple.Union[Tuple.Map[T, EventType.Name]]]
      new EventModel(
        name,
        events,
        constrained.toList(constraints),
        several.toList(commands),
        read.toList(readModels),
        reacting.toList(automations),
        jobs = Nil
      )

    /** The event model of `events`, `constraints`, `commands`, `readModels`, `automations` and `jobs`, each a single
      * declaration or a tuple of them. No two of its jobs share a name, nor do a job and an automation, as each runs
      * under its name. That is checked at compile time like its other names.
      */
    inline def apply[T <: Tuple, M, Y, X, Z, W, V](
        events: Events[T, M],
        constraints: Y,
        commands: X,
        readModels: => Z,
        automations: W,
        jobs: V
    )(using
        constrained: Several[Y, Constraint[?, ?, ?, ?, ?, ?]],
        several: Several[X, Command[?, ?, ?, ?, ?, ?, ?, M]],
        read: Several[Z, ReadModel[?, ?, ?, ?, M]],
        reacting: Several[W, Automation[?, ?, ?, ?, ?, ?, ?, ?, M]],
        working: Several[V, Job[?, ?, ?, ?, ?, ?, ?, ?, M]]
    ): EventModel[
      N,
      T,
      Several.Tupled[Y],
      Several.Tupled[X],
      Several.Tupled[Z],
      Several.Tupled[W],
      Several.Tupled[V],
      M
    ] =
      distinct["constraints", Tuple.Map[Several.Tupled[Y], Constraint.Name]]
      distinct["commands", Tuple.Map[Several.Tupled[X], Command.Name]]
      distinct["read models", Tuple.Map[Several.Tupled[Z], ReadModel.Name]]
      distinct["automations", Tuple.Map[Several.Tupled[W], Automation.Name]]
      distinct["jobs", Tuple.Map[Several.Tupled[V], Job.Name]]
      distinct["of the automations and jobs", Tuple.Concat[
        Tuple.Map[Several.Tupled[W], Automation.Name],
        Tuple.Map[Several.Tupled[V], Job.Name]
      ]]
      emitsOnly[Several.Tupled[X], Tuple.Union[Tuple.Map[T, EventType.Name]]]
      triggeredOnly[Several.Tupled[W], Tuple.Union[Tuple.Map[T, EventType.Name]]]
      new EventModel(
        name,
        events,
        constrained.toList(constraints),
        several.toList(commands),
        read.toList(readModels),
        reacting.toList(automations),
        working.toList(jobs)
      )

  /** A rule of the event model that doesn't hold. Elements are named by their ids, such as `command:Borrow`. */
  enum Violation:
    /** Two different declarations of one kind share the id `element`. */
    case DuplicateName(element: String)

    /** Different tag types share the name `tagType`: `elements` holds, for each of them, the elements that refer to it.
      * What one of them writes, another may refuse or never match.
      */
    case DuplicateTagType(tagType: String, elements: List[List[String]])

    /** Different event types share the name `eventType`: `elements` holds, for each of them, the elements that refer to
      * it, where `events` is the event set. An event is stored and found by that name alone, so what one of them writes
      * is read as another.
      */
    case DuplicateEventType(eventType: String, elements: List[List[String]])

    /** `element` consumes `eventType`, which the event set doesn't contain. */
    case UnknownEventType(element: String, eventType: String)

    /** An upcaster of `element` reads the envelope with metadata other than the event set's. */
    case ForeignMetadata(element: String)

    /** The constraint `element` selects a value of `tagType` in events of `eventType` through `path`, which isn't a tag
      * selector that `eventType` declares for `tagType`.
      */
    case UndeclaredTag(element: String, eventType: String, tagType: String, path: List[String])

    /** A decision model reads the holders of the constraint `element`, which the event model doesn't register. */
    case UnregisteredConstraint(element: String)

    /** The event type `element` holds a personal value of `subject`, which it doesn't carry as a tag, so erasing one of
      * its values wouldn't find the event.
      */
    case UncarriedSubject(element: String, subject: String)

    /** `element` holds a personal value of `subject` inside another personal value, which would stay readable inside it
      * while only the outer one's subject is erased.
      */
    case NestedPersonal(element: String, subject: String)

    /** The metadata holds a personal value, which no erasure reaches: only an event's data is encrypted. */
    case PersonalMetadata(element: String)

    /** The event type `element` erases `subject`, which it doesn't carry as a tag, so its events name no one to erase.
      */
    case UncarriedErasure(element: String, subject: String)

    /** The lookup `element` reads a personal value at `path` as it is written, so a shredded one would still match,
      * sort or count as something. It reads it through `revealed`, which is absent once the value is shredded.
      */
    case PersonalLookup(element: String, path: List[String])

    /** `element` has a field named `$personal`, which only a personal value is written under. */
    case ReservedField(element: String)

    /** The automation or job `element` issues the command named `command`, which the event model doesn't declare. */
    case UndeclaredCommand(element: String, command: String)

    /** The job `element` takes rows of the read model named `readModel`, which the event model doesn't declare. */
    case UndeclaredReadModel(element: String, readModel: String)

    /** The job `element` takes its rows through the lookup named `lookup` with an argument that no two stores compare
      * alike, as `reason` says.
      */
    case IncomparableArguments(element: String, lookup: String, reason: String)

    /** The automation or job `element` drops the rejection named `rejection`, which none of the commands it issues can
      * return, those named `commands`.
      */
    case UnreturnedRejection(element: String, commands: List[String], rejection: String)

    /** The automation `element` gives an event up once `after` has passed since its first attempt, which is negative.
      */
    case NegativeTime(element: String, after: FiniteDuration)

    /** The violation as a reader would want it explained. */
    def message: String = this match
      case DuplicateName(element)              => s"Two different declarations are named $element"
      case DuplicateTagType(tagType, elements) =>
        s"Different tag types are named $tagType, ${uses(elements)}: declare it once, with one schema, and refer to " +
          "that one"
      case DuplicateEventType(eventType, elements) =>
        s"Different event types are named $eventType, ${uses(elements)}: declare it once and refer to that one"
      case UnknownEventType(element, eventType) => s"$element consumes $eventType, which isn't in the event set"
      case ForeignMetadata(element)             =>
        s"An upcaster of $element reads metadata other than the event set's, declared under another given Metadata"
      case UndeclaredTag(element, eventType, tagType, path) =>
        s"$element selects $tagType at ${path.mkString(".")} of $eventType, which $eventType doesn't declare as a tag"
      case UnregisteredConstraint(element) =>
        s"A decision model reads the holders of $element, which the event model doesn't register, so nothing guards it"
      case UncarriedSubject(element, subject) =>
        s"$element holds a personal value of $subject, which it doesn't carry as a tag"
      case NestedPersonal(element, subject) =>
        s"$element holds a personal value of $subject inside another personal value"
      case PersonalMetadata(element) => s"The $element holds a personal value, which only an event's data may hold"
      case UncarriedErasure(element, subject) => s"$element erases $subject, which it doesn't carry as a tag"
      case PersonalLookup(element, path)      =>
        s"$element reads the personal value at ${path.mkString(".")} as it is written: read it through revealed"
      case ReservedField(element) =>
        s"$element has a field named ${Personal.Field}, which only a personal value is written under"

      case UndeclaredCommand(element, command) =>
        s"$element issues the command $command, which the event model doesn't declare"
      case UndeclaredReadModel(element, readModel) =>
        s"$element takes rows of the read model $readModel, which the event model doesn't declare"
      case IncomparableArguments(element, lookup, reason) =>
        s"$element takes rows through the lookup $lookup, which can't compare the argument it is given: $reason"
      case UnreturnedRejection(element, commands, rejection) =>
        val unable = commands match
          case List(command) => s"its command $command can't return"
          case _             => s"neither ${commands.mkString(" nor ")} can return"
        s"$element drops the rejection $rejection, which $unable"
      case NegativeTime(element, after) => s"$element gives an event up after a negative time, $after"

    /** Where each of several things of one name is referred to, `elements` holding the elements that refer to it. */
    private def uses(elements: List[List[String]]): String =
      elements.map(_.mkString("in ", ", ", "")).mkString("one ", ", another ", "")

  /** Fails to compile unless every command of `Cs` only emits event types named in `Names`. Checked one command at a
    * time: a union over all of them doesn't reduce once a command that emits nothing contributes `Nothing`.
    *
    * The proofs are summoned at once, because this is expanded where the event model is declared: an inline method that
    * calls itself once per command would run into the compiler's limit of 32 successive inlines there.
    */
  private inline def emitsOnly[Cs <: Tuple, Names]: Unit =
    // Only their existence is the proof
    val _ = summonAll[Tuple.Map[Cs, [C] =>> Emits[Command.Name[C], Command.Emits[C], Names]]]

  /** Fails to compile unless every automation of `As` is only triggered by event types named in `Names`, one automation
    * at a time, as [[emitsOnly]] checks commands.
    */
  private inline def triggeredOnly[As <: Tuple, Names]: Unit =
    // Only their existence is the proof
    val _ = summonAll[Tuple.Map[As, [A] =>> Triggers[Automation.Name[A], Automation.Triggers[A], Names]]]

  /** Proof that the automation `A` is only triggered by event types whose names `E` are among the names `T`. */
  @implicitNotFound(
    "The automation ${A} is triggered by an event type the event set doesn't contain: ${E} isn't among ${T}"
  )
  sealed trait Triggers[A, E, T]

  object Triggers:
    given [A, E, T] => (E <:< T) => Triggers[A, E, T] = new Triggers[A, E, T] {}

  /** Proof that the command `C` only emits event types whose names `E` are among the names `T`. */
  @implicitNotFound("The command ${C} emits an event type the event set doesn't contain: ${E} isn't among ${T}")
  sealed trait Emits[C, E, T]

  object Emits:
    given [C, E, T] => (E <:< T) => Emits[C, E, T] = new Emits[C, E, T] {}
