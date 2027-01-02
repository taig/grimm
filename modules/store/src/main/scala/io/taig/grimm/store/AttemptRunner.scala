package io.taig.grimm.store

import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.DateTime
import io.taig.grimm.Position
import io.taig.grimm.Reaction
import io.taig.grimm.Unreactable

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The runner of an automation or of a job, whatever both do alike (ADR 0071): it handles one thing after the other, as
  * its `source` finds them, and up to `concurrency` of them at once.
  *
  * What it tries has an entry from the moment the attempt begins. Once it is handled, its entry goes. So the entries
  * say what of it is still open: what runs, what was cut off or crashed, and what failed. Something that failed waits
  * for a pause, which its entry says, and the runner goes on with the rest (ADR 0065).
  *
  * What its node crashed with failed as well, which the next node to run this finds out. What is cut off as this stops
  * did not, so its entry is made what it was before (ADR 0070). If the store failed, nothing is known of what was
  * tried, so its entry stays as it is, and whoever runs the runner hears of it.
  *
  * If the port asks to be left alone, the attempt didn't fail either. The runner pauses, and starts nothing before that
  * is over. Then what was tried is due again (ADR 0069).
  *
  * If the store fails the runner, its registration says so until the runner is done with something, or nothing is left
  * that it isn't done with (ADR 0075). It looks at the registration before it looks for anything, and clears the
  * failure then.
  */
final private[store] class AttemptRunner[F[_], R](
    backend: Backend[F],
    node: UUID,
    concurrency: Int,
    source: AttemptRunner.Source[F, R],
    now: F[Instant],
    signal: Signal => F[Unit]
)(using F: Async[F]):
  import AttemptRunner.*

  val id: RunnerId.Attempting = source.id

  /** The runner's registration, which acquiring the store made. */
  private val registration: F[Backend.Registration] = Registry.registration(backend, id)

  /** The runner's checkpoint. */
  val checkpoint: F[Position] = registration.map(_.checkpoint)

  /** What decides over the runner's pauses, for as long as it runs. */
  private val pausing: F[Pausing[F]] = Pausing(backend, id, now, signal)

  /** What the runner tries on this node, for as long as it runs. */
  private val starts: Resource[F, Starts[F]] = Starts(backend, id, node)

  /** What the runner handles at once, which is canceled before [[starts]] takes back what was cut off. */
  private val working: Resource[F, (Starts[F], Window[F, Backend.Entry.Key])] =
    (starts, Window[F, Backend.Entry.Key](concurrency)).tupled

  /** What looks for the next thing to try, what decides over the runner's pauses, and whether the runner was done with
    * anything since the store last failed it, for as long as it runs.
    */
  private val looking: Resource[F, (Looking[F, R], Pausing[F], Ref[F, Boolean])] =
    Resource.eval((source.looking, pausing, F.ref(false)).tupled)

  /** The steps of the runner, each of which starts to handle one thing, up to its concurrency at once. If there is
    * nothing to start, a step says what to rest until: that the next thing is due that the source knows of, or the
    * runner's pause over, or that one ended that is handled. Given that the runner is failing, a step waits for what it
    * starts. Once the resource is released, whatever is still handled was canceled.
    */
  val steps: Resource[F, Runners.Step[F]] =
    (looking, working).mapN:
      case ((looking, pausing, done), (starts, window)) =>
        window.step(_): running =>
          next(done, running)(looking.next(starts, _, running, tried = Set.empty)).map:
            case Paused(until)      => Window.Next.Nothing(Some(until))
            case Idle(due)          => Window.Next.Nothing(due)
            case found: Found[F, R] => Window.Next.Work(found.key, work(starts, pausing, done, found).void)

  /** Handles everything that is there to try, and answers how far that came, going on from what `before` says. It tries
    * nothing twice that is as it was, however short its pause is, and starts nothing once it met a pause of the runner,
    * so it ends. What ended may leave something else to try, such as a row that is to be given up, so it ends only once
    * it finds nothing although nothing runs anymore.
    */
  def settle(before: Settling): F[Settling] =
    if before.paused.isDefined then F.pure(before)
    else
      (looking, working).tupled.use:
        case ((looking, pausing, done), (starts, window)) =>
          Ref
            .of[F, Settling](before)
            .flatMap: settling =>
              // A failure ends this, so it never goes on after one
              val step = window.step(failing = false): running =>
                settling.get.flatMap: sofar =>
                  if sofar.paused.isDefined then F.pure(Window.Next.Nothing(due = None))
                  else
                    next(done, running)(looking.next(starts, _, running, sofar.tried)).flatMap:
                      case Paused(until) =>
                        settling.update(_.and(Settled.Paused(id, until))).as(Window.Next.Nothing(Some(until)))
                      case Idle(due)          => F.pure(Window.Next.Nothing(due))
                      case found: Found[F, R] =>
                        val work = this.work(starts, pausing, done, found)
                        settling
                          .update(_.trying(found.work.tried))
                          .as(
                            Window.Next.Work(
                              found.key,
                              work.flatMap(_.traverse_(left => settling.update(_.and(left))))
                            )
                          )
              def settled: F[Settling] = step.flatMap:
                case Some(Rest(_, None))          => settling.get
                case Some(Rest(_, Some(stirred))) => stirred *> settled
                case None                         => settled
              settled

  /** Handles one thing, the first that the source finds. None if there is nothing to try, or if the runner pauses. It
    * counts every crash that it finds before that.
    */
  val step: F[Option[Attempted[R]]] =
    (looking, starts).tupled.use:
      case ((looking, pausing, done), starts) =>
        def step: F[Option[Attempted[R]]] =
          next(done, running = Set.empty)(looking.next(starts, _, running = Set.empty, tried = Set.empty)).flatMap:
            case crashed: Crash[F, R] => crash(starts, crashed) *> step
            case begun: Begun[F, R]   =>
              // Nothing looks at the registration after this
              attempt(starts, pausing, begun)
                .flatTap(attempted => Runners.recover(backend, id).whenA(attempted.left.isEmpty))
                .map(Some(_))
            case Idle(_) | Paused(_) => F.pure(None)
        step

  /** What `look` finds, given the runner's registration. If the runner pauses, this says so, and doesn't look. It looks
    * again for as long as something changed under it.
    *
    * If the registration says that the store failed the runner, this clears that, provided that the runner was `done`
    * with something since, or that nothing is left to try while nothing is `running`.
    */
  private def next(done: Ref[F, Boolean], running: Set[Backend.Entry.Key])(
      look: Backend.Registration => F[Looked[F, R]]
  ): F[Next[F, R]] =
    def from(registration: Backend.Registration): F[Next[F, R]] =
      now.flatMap: at =>
        registration.pause.filter(_.lasts(at)) match
          case Some(pause) => F.pure(Paused(pause.until))
          case None        =>
            look(registration).flatMap:
              case found: Found[F, R] => F.pure(found)
              case idle: Idle[F, R]   =>
                backend
                  .entries(id, limit = Some(1))
                  .flatMap(open => Runners.recover(backend, id).whenA(open.isEmpty))
                  .whenA(registration.failure.isDefined && running.isEmpty)
                  .as(idle)
              case Changed() => looked
    def looked: F[Next[F, R]] =
      (registration, done.get).flatMapN: (registration, done) =>
        if done && registration.failure.isDefined then Runners.recover(backend, id) *> looked else from(registration)
    looked.onError(_ => done.set(false))

  /** Handles what was `found`, or counts that its last attempt crashed. Answers why it is left undone, if it is, and
    * notes whether the runner is `done` with it or the store failed it.
    */
  private def work(
      starts: Starts[F],
      pausing: Pausing[F],
      done: Ref[F, Boolean],
      found: Found[F, R]
  ): F[Option[Settled.Failed | Settled.Paused]] =
    val left: F[Option[Settled.Failed | Settled.Paused]] = found match
      case begun: Begun[F, R] =>
        attempt(starts, pausing, begun).map(_.left).flatTap(left => done.set(true).whenA(left.isEmpty))
      case crashed: Crash[F, R] => crash(starts, crashed).widen
    left.onError(_ => done.set(false))

  /** Handles what was `begun`, and then deletes its entry, or has it [[fail]]. If its port asked to be left alone, the
    * runner pauses, and the entry is what it was before, so what was tried is due once the pause is over. Raises what
    * failed neither the attempt nor its reaction.
    */
  private def attempt(starts: Starts[F], pausing: Pausing[F], begun: Begun[F, R]): F[Attempted[R]] =
    val started = begun.started
    pausing
      .attempt(begun.pauseBefore)(begun.work.handle)
      .attempt
      .flatMap: outcome =>
        val refused = outcome match
          case Right(Reaction.Unanswered(_, cause)) => pausing.refused(begun.pauseBefore, cause)
          case _                                    => F.pure(None)
        refused.flatMap:
          case Some(until) => starts.takeBack(started).as(Attempted(outcome, Some(Settled.Paused(id, until))))
          case None        =>
            failure(begun.work, outcome).flatMap:
              case Some(cause) =>
                fail(starts, begun, cause, ended = identity)(before = F.unit)
                  .as(Attempted(outcome, Some(failed(begun, cause))))
              case None =>
                outcome.liftTo[F].flatMap(done(starts, begun, _)).as(Attempted(outcome, left = None))

  /** Counts that an attempt `crashed`. None if another node got to it first. */
  private def crash(starts: Starts[F], crashed: Crash[F, R]): F[Option[Settled.Failed]] =
    val start = crashed.started.start
    val cause = Crashed(id, start.node)
    // Nobody knows when it ended, and it may have been long ago that it did
    fail(starts, crashed, cause, ended = _ => start.at)(before = crashed.work.report(Ended.Crashed(start.node)))
      .map(Option.when(_)(failed(crashed, cause)))

  /** What failed the attempt at `work` that led to `outcome`, if anything did. */
  private def failure(work: Work[F, R], outcome: Either[Throwable, Reaction[Any, R]]): F[Option[Throwable]] =
    outcome match
      case Left(error)                          => F.pure(Some(error).filter(blamesAttempt))
      case Right(Reaction.Unanswered(_, cause)) =>
        F.pure(Some(source.port.fold(cause)(port => Unanswered(work.tried, port)(cause))))
      case Right(Reaction.Undropped(_, rejected)) =>
        F.pure(Some(Defect.Undropped(work.tried, rejected.rejection.name)))
      case Right(reaction) => work.unmoved(reaction)

  /** What settling answers if `cause` failed what was `found`. */
  private def failed(found: Found[F, R], cause: Throwable): Settled.Failed =
    Settled.Failed(found.work.tried, found.started.failures)(cause)

  /** Counts that `cause` failed the attempt that was `found`. Its entry then says so, and when it is due again, or goes
    * if nothing is left to do about it. Either is reported, after what is to be reported `before`, unless another node
    * changed the entry meanwhile: then this is false, and counts nothing.
    *
    * @param ended
    *   when the attempt ended, given which moment it is now
    */
  private def fail(
      starts: Starts[F],
      found: Found[F, R],
      cause: Throwable,
      ended: Backend.Moment => Backend.Moment
  )(before: F[Unit]): F[Boolean] =
    val started = found.started
    val failures = started.failures
    val exception = Runners.exceptionOf(cause)
    (registration, now).flatMapN: (registration, at) =>
      val moment = registration.moment(at)
      val failure = Backend.Entry.Failure(started.since, failures, exception)

      def waiting(pause: FiniteDuration): Backend.Entry =
        started.entry.copy(due = DateTime.truncated(at.plusNanos(pause.toNanos)), failure = Some(failure))
      val (next, report) = found.work.retryIn(started, ended(moment), moment) match
        case Some(retryIn) => (Some(waiting(retryIn)), Ended.Failed(failures, exception, retryIn))
        case None          =>
          (Option.when(found.work.followedUp)(waiting(Duration.Zero)), Ended.LastFailed(failures, exception))
      // Once it is written, nothing keeps the runner from saying so
      F.uncancelable: poll =>
        poll(starts.fail(started, next)).flatTap((before *> found.work.report(report)).whenA(_))

  /** Deletes the entry of what was `begun`, and then reports that it succeeded with `reaction` if it had failed before.
    */
  private def done(starts: Starts[F], begun: Begun[F, R], reaction: Reaction[Any, R]): F[Unit] =
    F.uncancelable: poll =>
      poll(starts.done(begun.started)) *>
        begun.started.entry.failure.traverse_(failure => begun.work.report(Ended.Succeeded(failure, reaction)))

private[store] object AttemptRunner:
  /** Where an [[AttemptRunner]] finds what it tries. Handling that leads to a reaction with the result `R`. */
  trait Source[F[_], R]:
    /** The runner that this is the source of. */
    def id: RunnerId.Attempting

    /** The name of the port that handling calls, if it calls any. */
    def port: Option[String]

    /** What looks for the next thing to try, for as long as the runner runs, so it may remember what it found. */
    def looking: F[Looking[F, R]]

  /** One thing that a runner tries: an event or a row. */
  trait Work[F[_], R]:
    /** What it is, as whoever settles or reads an error is told of it. */
    def tried: Tried

    /** Handles it, by what is so by then. It is given what each call of the port has to go through, as
      * [[Pausing.attempt]] says.
      */
    def handle(calling: F[Any] => F[Any]): F[Reaction[Any, R]]

    /** Why handling it, which led to `reaction`, left it to be done all the same, if it did. That is for what the
      * runner would find again otherwise, as it was before.
      */
    def unmoved(reaction: Reaction[Any, R]): F[Option[Throwable]]

    /** How long it waits until it is tried again, from `now` on, now that the attempt that was `started` failed, which
      * `ended` at a moment. None if that was its last one.
      */
    def retryIn(started: Starts.Started, ended: Backend.Moment, now: Backend.Moment): Option[FiniteDuration]

    /** Whether something is to be done about it once its last attempt failed, which is due at once. If not, its entry
      * goes.
      */
    def followedUp: Boolean

    /** Reports how an attempt at it `ended`. */
    def report(ended: Ended): F[Unit]

  /** What looks for the next thing to try. */
  trait Looking[F[_], R]:
    /** Looks for the next thing to try, and begins the attempt with `starts`. Given is the runner's `registration`,
      * which isn't paused.
      *
      * @param running
      *   what this node is trying, which is left alone
      * @param tried
      *   what was tried since the runner began to settle, which isn't tried again. Empty unless it settles
      */
    def next(
        starts: Starts[F],
        registration: Backend.Registration,
        running: Set[Backend.Entry.Key],
        tried: Set[Tried]
    ): F[Looked[F, R]]

  /** What there is for a runner to do next. */
  sealed trait Next[F[_], R]

  /** Nothing before the time `until`, as the runner pauses. */
  final case class Paused[F[_], R](until: Instant) extends Next[F, R]

  /** What looking for something to try led to. */
  sealed trait Looked[F[_], R]

  /** There is nothing to try before it is `due`, if anything is to be tried at some time that is known. */
  final case class Idle[F[_], R](due: Option[Instant]) extends Looked[F, R], Next[F, R]

  /** Something changed what was looked at meanwhile, such as another node, so this is to look again. */
  final case class Changed[F[_], R]() extends Looked[F, R]

  /** Some `work` that an attempt was `started` at. */
  sealed trait Found[F[_], R] extends Looked[F, R], Next[F, R]:
    def started: Starts.Started

    def work: Work[F, R]

    final def key: Backend.Entry.Key = started.entry.key

  /** The attempt has just begun, so the runner is to handle it. `pauseBefore` is the runner's last pause, which was
    * over as the attempt began, if the port hasn't answered since.
    */
  final case class Begun[F[_], R](started: Starts.Started, work: Work[F, R], pauseBefore: Option[Backend.Pause])
      extends Found[F, R]

  /** The attempt crashed, which the runner is to count. */
  final case class Crash[F[_], R](started: Starts.Started, work: Work[F, R]) extends Found[F, R]

  /** What became of an attempt, as far as it is reported. */
  enum Ended:
    /** The node `node` died with it. */
    case Crashed(node: UUID)

    /** It was the `failures`th one that failed, with the class `exception`, and there is another one in `retryIn`. */
    case Failed(failures: Int, exception: String, retryIn: FiniteDuration)

    /** It was the `failures`th one that failed, with the class `exception`, and the last one. */
    case LastFailed(failures: Int, exception: String)

    /** It succeeded with `reaction`, after others that failed as `before` says. */
    case Succeeded(before: Backend.Entry.Failure, reaction: Reaction[Any, Any])

  /** What handling something once led to: its reaction, or what was thrown, and why it is `left` undone, if it is:
    * because it failed, or because the runner pauses.
    */
  final case class Attempted[R](
      outcome: Either[Throwable, Reaction[Any, R]],
      left: Option[Settled.Failed | Settled.Paused]
  )

  /** How far settling a runner came: everything that was `tried`, as it was then, what of it `failed`, in the order it
    * did, and that the runner `paused`, if it did, which ends it.
    */
  final case class Settling(
      tried: Set[Tried],
      failed: List[Settled.Failed],
      paused: Option[Settled.Paused]
  ):
    /** This, now that `what` is tried. */
    def trying(what: Tried): Settling = copy(tried = tried + what)

    /** This and what else was `left` undone. Of several calls that are refused at once, the latest time holds. */
    def and(left: Settled.Failed | Settled.Paused): Settling = left match
      case failure: Settled.Failed => copy(failed = failed :+ failure)
      case pause: Settled.Paused   => copy(paused = (paused.toList :+ pause).maxByOption(_.until))

  object Settling:
    val nothing: Settling = Settling(tried = Set.empty, failed = Nil, paused = None)

  /** Whether `error`, which handling something raised, is that one's failure: something that the automation, the job or
    * its command declares threw, or Grimm refused what was read or written for it, which it will again as long as
    * nothing changes. Anything else is the store's: a lock that isn't free, a connection that is lost, or another
    * application version that took the store over.
    */
  private def blamesAttempt(error: Throwable): Boolean = error match
    case _: (Defect.Replaced | Defect.LockTimeout) => false
    case _: (Defect | Unreactable)                 => true
    case _                                         => false
