package io.taig.grimm.store

import cats.Applicative
import io.taig.grimm.Position
import io.taig.grimm.ReadModel

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** A typed report of something that happened while the store started, served or ran, handed to the `Signal => F[Unit]`
  * the application supplies (ADR 0009). It carries identifiers only, never event data, state, input or tag values.
  */
sealed trait Signal

object Signal:
  /** The handler that does nothing with a signal: the default wherever an application can supply one. */
  def ignore[F[_]](using F: Applicative[F]): Signal => F[Unit] = _ => F.unit

  /** What executing a command reports. */
  enum Command extends Signal:
    /** The attempt numbered `attempt` at the command named `command` conflicted, because something it read changed
      * before it appended, so the command reads and decides again. The last attempt never conflicts, as it holds the
      * store-wide lock (ADR 0049), so this counts how often attempts without the lock were in vain.
      */
    case Retried(command: String, attempt: Int)

  /** What the runners report, on the node that runs them. */
  enum Runner extends Signal:
    /** The runner `runner` failed with an exception of the class `exception`, and tries again in `retryIn`. It failed
      * at `position`: the event it failed at, or its checkpoint if no event is to blame, unless it couldn't even read
      * that, as while the store can't be reached.
      */
    case BackingOff(runner: RunnerId, position: Option[Position], exception: String, retryIn: FiniteDuration)

    /** The runner `runner`, which failed before, took a step again, and its failure is cleared. */
    case Resumed(runner: RunnerId)

    /** The port of the runner `runner` asked to be left alone, so the runner pauses `until` a time, by the clock of
      * this node, and starts nothing before it. Reported again if the port asks for it once more after that, which
      * makes the pause longer, and if another call that ran at once was told a later time (ADR 0069).
      */
    case Paused(runner: RunnerId, until: Instant)

    /** The port of the runner `runner` answered again, for the first time since the runner paused, so that is over. */
    case Unpaused(runner: RunnerId)

    /** `node` took the runner lock, and runs the runners until it loses it. */
    case LockTaken(node: UUID)

    /** `node` lost the runner lock along with its connection to the store, and stopped the runners until it takes the
      * lock again.
      */
    case LockLost(node: UUID)

  /** What a store reports about the tenure it was opened in. */
  enum Tenure extends Signal:
    /** Another application version took the store over in the tenure numbered `by`, which ended the one numbered
      * `tenure` that this store was opened in. It can't write anymore, and its runners stop for good (ADR 0056).
      * Reported once, when the store is first refused a write: take the process out of service, and don't start it
      * again, as it would take the store back. The refused write waits for the handler, so the handler only tells
      * whatever does that.
      */
    case Replaced(tenure: TenureNumber, by: TenureNumber)

  /** What a step of an automation reports, on the node that takes it, beside issuing its command. */
  enum Automation extends Signal:
    /** The automation named `automation` issued its command for the event at `position`, which ended in the rejection
      * named `rejection`, which the automation drops, so it moved on past the event.
      */
    case Dropped(automation: String, position: Position, rejection: String)

    /** The automation named `automation` built no input from the event at `position` and its state, so it issued
      * nothing for it.
      */
    case Skipped(automation: String, position: Position)

    /** The node `node` began to handle the event at `position` for the automation named `automation` and crashed: it is
      * gone, or doesn't run the runners anymore, and never said how that ended. This node found that out and counts it
      * as a failure of the event, so a [[SetAside]] or a [[GivenUp]] with a [[io.taig.grimm.store.Crashed]] follows at
      * once. If the same event crashes again and again, it may be what brings the process down (ADR 0070).
      */
    case Crashed(automation: String, position: Position, node: UUID)

    /** The automation named `automation` failed at the event at `position` for the `failures`th time, with an exception
      * of the class `exception`: its port didn't answer, its command ended in a rejection that it doesn't drop, or
      * something it declares threw. It set the event aside, tries it again in `retryIn` at the earliest, and goes on
      * with the next one meanwhile (ADR 0065).
      */
    case SetAside(automation: String, position: Position, failures: Int, exception: String, retryIn: FiniteDuration)

    /** The automation named `automation` failed at the event at `position` for the `failures`th time, with an exception
      * of the class `exception`, for any reason that a [[SetAside]] gives, and gave the event up, as the time is over
      * for which it declares that it tries one. It doesn't try the event again, and nothing else tells of it (ADR
      * 0065).
      */
    case GivenUp(automation: String, position: Position, failures: Int, exception: String)

    /** The automation named `automation` handled the event at `position`, which had failed `failures` times before, so
      * it isn't set aside anymore. If it had nothing left to do for it, a [[Skipped]] or [[Dropped]] came before this.
      */
    case Recovered(automation: String, position: Position, failures: Int)

  /** What preparing and opening a store reports, if this node takes it over from another application version, or is the
    * first to open it.
    */
  enum Startup extends Signal:
    /** A node of yet another application version has the right to build, so this one waits until that node took the
      * store over, was released or is gone, and builds nothing before. If that node is stuck, stop it.
      */
    case Blocked

    /** Grimm's own tables in the store are those of an older release, which the application version that holds it may
      * still use, so preparing the store built nothing. Opening it migrates them once that version let go, and builds
      * everything only then, while nobody serves (ADR 0059).
      */
    case Postponed

    /** This node migrated Grimm's own tables, which ended the tenure of the version before, and began the one numbered
      * `tenure`, in which its application version builds. Nobody serves until that takes the store over, and no older
      * release of Grimm can open the store anymore. The version before had `vacated` it, as [[TakenOver]] says.
      */
    case Migrated(tenure: TenureNumber, vacated: Boolean)

    /** The application version that holds the store in the tenure numbered `tenure` still has a store open, on this
      * node or another one. This one waits for the last of them to close, for `limit` at most, and then takes the store
      * over. It has built every read model by now, unless that was [[Postponed]]: then it first migrates Grimm's own
      * tables and builds.
      */
    case Waiting(tenure: TenureNumber, limit: FiniteDuration)

    /** This node took the store over for its application version, which holds it from now on in the tenure numbered
      * `tenure`. The version before had `vacated` it: every store of it was closed, or there was none. Otherwise some
      * node of it may still serve requests, and is refused every write. After a [[Migrated]], which says that of the
      * version before, nobody was left to do so.
      */
    case TakenOver(tenure: TenureNumber, vacated: Boolean)

    /** A batch of building the version `readModel`, which isn't current yet, moved its checkpoint to `reached`, on its
      * way to `head`, the head when it was begun. What is appended meanwhile is folded without a report.
      */
    case BuildProgress(readModel: ReadModel.Id, reached: Position, head: Position)

    /** The version `readModel` wasn't current, and is now built from the event store and current. Reported once the
      * store is taken over.
      */
    case Built(readModel: ReadModel.Id)

    /** The version `readModel` is stored, but the event model declares no read model of its name. It is kept as it is:
      * Grimm never drops what it can't tell was given up for good.
      */
    case Undeclared(readModel: ReadModel.Id)
