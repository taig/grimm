package io.taig.grimm

/** The constraint guard that runs after `decide`: for every value the emitted events can take out of a constraint's
  * bound, the holders it reads at the head, then the emitted events applied to them in order and the bound checked once
  * on the final holders.
  *
  * An at-most-one value is checked where an event claims it. An at-least-one value is checked where an event releases
  * it: by naming it, or by naming only a holder, whose values are first found through its claims.
  */
private[grimm] object Guard:
  /** A value of `constraint` the guard checks, as its tags and as the typed value its rejection carries. */
  final case class Checked(constraint: Constraint[?, ?, ?, ?, ?, ?], value: List[Tag], typed: Any)

  /** What the guard reads for an append. */
  enum Target:
    /** The holders of one value. */
    case Of(checked: Checked)

    /** Every value `holder` holds under `constraint`, each with its holders. */
    case HeldBy(constraint: Constraint[?, ?, ?, ?, ?, ?], holder: Tag)

  /** What `emitted` makes the guard read under one of `constraints`, each once, in the order the events name them. A
    * constraint is a plain class, so two are the same only if they are one declaration.
    */
  def targets(constraints: List[Constraint[?, ?, ?, ?, ?, ?]], emitted: List[Emitted[String]]): List[Target] =
    val all = constraints.flatMap: constraint =>
      constraint.bound match
        case Constraint.Bound.AtMostOne =>
          emitted.flatMap(event => constraint.claimed(event.eventType.name, event.data).map(_._1)).map(of(constraint))
        case Constraint.Bound.AtLeastOne =>
          val holders = emitted.flatMap(event => constraint.releasedByHolder(event.eventType.name, event.data))
          // A holder the append releases may also claim a value in it, which no claim at the head names
          val claimed = emitted
            .flatMap(event => constraint.claimed(event.eventType.name, event.data))
            .collect { case (selection, holder) if holders.contains(holder) => selection }
          val released = emitted.flatMap(event => constraint.released(event.eventType.name, event.data))
          (released ++ claimed).map(of(constraint)) ++ holders.map(Target.HeldBy(constraint, _))
    all.distinctBy:
      case Target.Of(checked)                => (checked.constraint, checked.value)
      case Target.HeldBy(constraint, holder) => (constraint, holder)

  /** The holders at the head of every value `targets` name, each value once. */
  def holders[M](targets: List[Target]): Fold[M, List[(Checked, Vector[Constraint.Holding])]] =
    // Each fold gives a list of values with their holders: one for a value, any number for a holder's values
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def assemble(states: List[Any]): List[(Checked, Vector[Constraint.Holding])] =
      states
        .flatMap(_.asInstanceOf[List[(Checked, Vector[Constraint.Holding])]])
        .distinctBy((checked, _) => (checked.constraint, checked.value))
    val folds: List[Fold[M, Any]] = targets.map:
      case Target.Of(checked) =>
        Fold.Many(List(Fold.OfHolders[M](checked.constraint, checked.value)), states => states.map(checked -> _))
      case Target.HeldBy(constraint, holder) => Fold.ValuesOf[M](constraint, holder)
    Fold.Many(folds, assemble)

  /** The first value `emitted` would take out of its constraint's bound, starting from the holders `held` at the head,
    * as that constraint's rejection: with the holder already holding an at-most-one value, or the last holder released
    * from an at-least-one value, the first to claim it of those one event released together.
    */
  def check(
      held: List[(Checked, Vector[Constraint.Holding])],
      emitted: List[Emitted[String]]
  ): Either[Rejected[String], Unit] =
    held
      .collectFirst(Function.unlift: (checked, holders) =>
        val steps = emitted.scanLeft(holders): (holders, event) =>
          checked.constraint.applying(checked.value, holders, event.eventType.name, event.data)
        val last = steps.last
        val holder = checked.constraint.bound match
          case Constraint.Bound.AtMostOne  => Option.when(last.size > 1)(last.head)
          case Constraint.Bound.AtLeastOne =>
            // Only a release takes a holder away, so a value that had one and has none was emptied by one
            if last.isEmpty then steps.findLast(_.nonEmpty).map(_.head) else None
        holder.map(holding => checked.constraint.rejected(checked.typed, holding.holder)))
      .toLeft(())

  private def of(constraint: Constraint[?, ?, ?, ?, ?, ?])(selection: Constraint.Selection): Target =
    Target.Of(Checked(constraint, selection.tags, selection.typed))
