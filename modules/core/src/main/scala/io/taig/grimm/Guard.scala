package io.taig.grimm

/** The constraint guard that runs after `decide`: for every value the emitted events claim, the holders it reads at the
  * head, then the emitted events applied to them in order and the bound checked once on the final holders.
  */
private[grimm] object Guard:
  /** A value that an append claims under `constraint`, as its tags and as the typed value its rejection carries. */
  final case class Claim(constraint: Constraint[?, ?, ?, ?, ?, ?], value: List[Tag], typed: Any)

  /** Every value `emitted` claims under one of `constraints`, each once, in the order the events claim them. */
  def claims(constraints: List[Constraint[?, ?, ?, ?, ?, ?]], emitted: List[Emitted[String]]): List[Claim] =
    val all = for
      event <- emitted
      constraint <- constraints
      (value, typed) <- constraint.claimed(event.eventType.name, event.data)
    yield Claim(constraint, value, typed)
    all.foldLeft(List.empty[Claim]): (kept, claim) =>
      if kept.exists(other => (other.constraint eq claim.constraint) && other.value == claim.value) then kept
      else kept :+ claim

  /** The holders of every claimed value, read up to the head. */
  def holders[M](claims: List[Claim]): Fold[M, List[Vector[Constraint.Holding]]] =
    // Each fold of holders gives its value's holders, in the order of `claims`
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def assemble(states: List[Any]): List[Vector[Constraint.Holding]] =
      states.map(_.asInstanceOf[Vector[Constraint.Holding]])
    Fold.Many(claims.map(claim => Fold.OfHolders[M](claim.constraint, claim.value)), assemble)

  /** The first claim whose value `emitted` would leave with more than one holder, starting from the holders `held` at
    * the head, as that constraint's rejection.
    */
  def check(
      claims: List[Claim],
      held: List[Vector[Constraint.Holding]],
      emitted: List[Emitted[String]]
  ): Either[Rejected[String], Unit] =
    claims
      .zip(held)
      .collectFirst(Function.unlift: (claim, held) =>
        val holders = emitted.foldLeft(held): (holders, event) =>
          claim.constraint.applying(claim.value, holders, event.eventType.name, event.data)
        Option.when(holders.size > 1)(claim.constraint.rejected(claim.typed, holders.head.holder)))
      .toLeft(())
