package io.taig.grimm.store

import cats.syntax.all.*
import io.taig.grimm.Position

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** What a store's runners are doing, as every node sees it: the store's `head`, the node that holds the `runnerLock`,
  * if one holds it, and each runner. It carries identifiers and the classes of errors only, never event data, state,
  * input or the message of an error. The key of a row is an identifier, and may be personal (ADR 0074).
  */
final case class Status(head: Position, runnerLock: Option[UUID], runners: List[Status.Runner])

object Status:
  /** One of a store's runners, and what there is to say of its kind. */
  enum Runner:
    def runner: RunnerId

    def state: State

    /** The runner of an async read model version, which catches it up. */
    case ReadModel(runner: RunnerId.ReadModel, progress: Progress, state: State.Following)

    /** The erasure runner. */
    case Erasure(runner: RunnerId.Erasure, progress: Progress, state: State.Following)

    /** The runner of an automation, and the events before its checkpoint that it isn't done with. */
    case Automation(
        runner: RunnerId.Automation,
        progress: Progress,
        state: State.Attempting,
        attempts: Attempts[Position]
    )

    /** The runner of a job, which has no checkpoint, and the rows that its lookup finds.
      *
      * @param backlog
      *   the rows that the job would take by now if it had room for all of them, and those that are due later. What it
      *   works on isn't among them, and neither is a row that waits for its next attempt, or for its last command. Once
      *   that is due, the row is in the backlog again, and still among those that failed as well
      * @param attempts
      *   the rows that it began with and has attempts left for, as long as they are as it took them. A row that an
      *   event changed since is another piece of work (ADR 0071), and so is only in the `backlog`, if it is still on
      *   the list
      * @param givingUp
      *   the rows that used up their attempts, so that the job issues its last command for them and doesn't call its
      *   port anymore (ADR 0072). Most often that is done in a moment. What is set aside here for longer needs
      *   somebody, as that command fails: the job can neither do its work for the row nor give it up
      */
    case Job(
        runner: RunnerId.Job,
        backlog: Backlog,
        state: State.Attempting,
        attempts: Attempts[Row],
        givingUp: Attempts[Row]
    )

  /** How far a runner came that goes through the events.
    *
    * @param checkpoint
    *   the position up to which it took every event
    * @param oldestPending
    *   how long the oldest event has waited that it hasn't tried to handle, none if there is no such event. That is the
    *   first one after its checkpoint, or one that an automation took, and then was refused by its port or cut off in
    *   good order
    */
  final case class Progress(checkpoint: Position, oldestPending: Option[FiniteDuration])

  /** What a runner is doing. */
  sealed trait State

  object State:
    /** What a runner can do that takes the events in their order, and never skips one that it fails at. */
    sealed trait Following extends State

    /** What a runner can do that attempts one thing after the other, and sets aside what fails. */
    sealed trait Attempting extends State

    /** The runner works, or would if a node held the runner lock. */
    case object Running extends Following, Attempting

    /** The runner failed at `position`, the event it failed at or its checkpoint if no event is to blame, with an
      * exception of the class `exception`, and waits for its backoff before it tries again. It never skips the event.
      *
      * @param since
      *   when it failed first, if it hasn't got anything done in between
      */
    final case class BackingOffAt(since: Instant, position: Position, exception: String) extends Following

    /** The store failed the runner with an exception of the class `exception`, and it waits for its backoff before it
      * goes on.
      *
      * @param since
      *   when the store failed it first, if it wasn't done with any event or row in between. That it took one doesn't
      *   count, and neither does one that failed by itself, or that its port refused
      */
    final case class BackingOff(since: Instant, exception: String) extends Attempting

    /** The runner's port asked to be left alone, so it starts nothing and calls the port for nothing `until` a time, by
      * the clock of the node that runs the runners (ADR 0069).
      *
      * @param since
      *   when the first of these pauses began, if the port asked for one after the other and never answered in between.
      *   If it only answered a call from before the last one, when it did
      */
    final case class Paused(since: Instant, until: Instant) extends Attempting

    /** The settings of the node asked switch off the automation or the job, so no node with those settings runs it (ADR
      * 0029). It keeps what it knows, and goes on from there once it is switched on again.
      */
    case object Disabled extends Attempting

    /** The state of a runner that never skips an event, as its `registration` says. */
    private[store] def following(registration: Backend.Registration): Following =
      registration.failure.fold(Running)(failure => BackingOffAt(failure.since, failure.position, failure.exception))

    /** The state `at` a time of the runner of an automation or a job, as its `registration` says and the settings,
      * which have it `enabled` or not. One that backs off while it pauses is shown to back off, as that says that
      * something is wrong.
      */
    private[store] def attempting(registration: Backend.Registration, enabled: Boolean, at: Instant): Attempting =
      if !enabled then Disabled
      else
        registration.failure
          .filterNot(_.resumed)
          .map(failure => BackingOff(failure.since, failure.exception))
          .orElse(registration.pause.filter(_.lasts(at)).map(pause => Paused(pause.since, pause.until)))
          .getOrElse(Running)

  /** The row at `key`, one printed value per tag type that its read model is kept by, as the event at `position` left
    * it, the last one folded into it.
    */
  final case class Row(key: List[String], position: Position)

  /** What an automation or a job began with and isn't done with, each event or row `A` once.
    *
    * @param running
    *   what it is attempting, which is no more than its concurrency window holds
    * @param crashed
    *   what it was attempting on a node that doesn't run the runners. Nobody counted that as a failure yet, which
    *   happens once the runner comes across it (ADR 0070). So it stays here for as long as no node runs the runners, or
    *   the runner pauses or is switched off
    * @param setAside
    *   what failed and waits for its next attempt
    */
  final case class Attempts[+A](running: List[Running[A]], crashed: List[Crashed[A]], setAside: SetAside[A])

  object Attempts:
    val none: Attempts[Nothing] = Attempts(running = Nil, crashed = Nil, SetAside.nothing)

    /** What `attempts` says while the node `holder` has the runner lock, if one does, with what was taken shown as what
      * `attempted` makes of it, which is defined for whatever the runner takes. What changed longest ago comes first,
      * as far as the positions tell.
      */
    private[store] def of[A](attempts: Backend.Attempts, holder: Option[UUID])(
        attempted: PartialFunction[Backend.Entry.Taken, A]
    ): Attempts[A] =
      val entries = attempts.entries
        .sortBy(entry => (entry.taken.position, entry.key))
        .mapFilter(entry => attempted.lift(entry.taken).tupleLeft(entry))
      def failure(entry: Backend.Entry) =
        entry.failure.map(failure => Failure(failure.since.at, failure.times, failure.exception))
      val (running, crashed) = entries
        .mapFilter((entry, attempted) => entry.start.map(start => (entry, attempted, start.node)))
        .partition((_, _, node) => holder.contains(node))
      val failed = entries
        .filter((entry, _) => entry.waits)
        .sortBy((entry, _) => entry)(using Backend.Attempts.mostFailed)
        .mapFilter((entry, attempted) => failure(entry).map(Failed(attempted, _, entry.due)))
      Attempts(
        running.map((entry, attempted, _) => Running(attempted, failure(entry))),
        crashed.map((entry, attempted, node) => Crashed(attempted, failure(entry), node)),
        SetAside(failed, attempts.others)
      )

  /** What is `attempted` just now, on the node that holds the runner lock, and how it failed before, if it did. */
  final case class Running[+A](attempted: A, failure: Option[Failure])

  /** What was `attempted` on the node `node` as that crashed, and how it failed before, if it did. */
  final case class Crashed[+A](attempted: A, failure: Option[Failure], node: UUID)

  /** What was set aside. There may be thousands, so this names only those that failed `most` and says how many `others`
    * there are.
    *
    * @param most
    *   at most [[SetAside.listed]] of them, those that failed most often first, and of those that failed as often,
    *   those due first
    */
  final case class SetAside[+A](most: List[Failed[A]], others: Long):
    /** How many were set aside in all. */
    val count: Long = most.size + others

  object SetAside:
    /** How many a [[SetAside]] names at most. */
    val listed: Int = 20

    val nothing: SetAside[Nothing] = SetAside(most = Nil, others = 0)

  /** What was `attempted` and failed, and is tried again at `due` at the earliest, by the clock of the node that runs
    * the runners.
    */
  final case class Failed[+A](attempted: A, failure: Failure, due: Instant)

  /** That something failed `times` times, once at least, and last with an exception of the class `exception`.
    *
    * @param since
    *   when the first attempt that failed began, by the clock of the node that made it. What the runner paused or was
    *   switched off for since then is part of the time that passed
    */
  final case class Failure(since: Instant, times: Int, exception: String)
