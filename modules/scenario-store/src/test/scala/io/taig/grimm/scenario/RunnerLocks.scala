package io.taig.grimm.scenario

import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.duration.*

/** The part of the conformance suite about the runner lock: one node at a time holds the one of a tenure, for no longer
  * than it is there, and its runners run for as long (ADR 0066). What a node does that lost its connection is up to
  * each backend, as only it knows how to cut one.
  */
object RunnerLocks:
  import Handovers.eventually
  import Handovers.meanwhile
  import Handovers.opened
  import Takeovers.*

  /** Asks for the lock often, so that a node that stands by soon takes it. */
  val settings: Store.Settings =
    Store.Settings(poll = 10.milliseconds, standby = 50.milliseconds, handover = Duration.Zero)

  extension (backend: Backend[Task])
    /** The node `name`, whose id depends on its name alone. */
    def named(name: String): Resource[Task, Backend.Node[Task]] =
      backend.node(UUID.nameUUIDFromBytes(name.getBytes(UTF_8)), Fingerprint.stored("library"))

  /** Whether `node` is given the runner lock of the tenure numbered `tenure`, which it then gives up. */
  def free(node: Backend.Node[Task], tenure: TenureNumber): Task[Boolean] =
    node.runnerLock(tenure).use(lock => ZIO.succeed(lock.isDefined))

  /** The nodes that took the runner lock, as `signals` say, in order. */
  def taken(signals: List[Signal]): List[UUID] = signals.collect { case Signal.Runner.LockTaken(node) => node }

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    val (first, second) = (TenureNumber(1), TenureNumber(2))

    /** What releases `resource`, which is in use until then. */
    def leaving(resource: Resource[Task, Any]): Resource[Task, Task[Unit]] =
      Resource.make(opened(resource))(_.close).map(_.close)

    /** Two stores of one version run their runners. The one that gets the lock is the `holder`, which leaves as it
      * says. The other one takes the lock then, and handles what is appended from there on.
      */
    def goesOver(name: String)(holder: Resource[Task, Store[Task, model.type]] => Resource[Task, Task[Unit]]) =
      on(s"another node runs the runners once their holder $name"): factory =>
        for
          (record, recorded) <- Conformance.recording
          store = Store[Task](model, factory, settings, record)
          (stoodBy, caughtUp, held) <- holder(store).use: leave =>
            eventually(recorded.map(taken(_).nonEmpty)) *> store.use: standby =>
              standby.runners.surround:
                for
                  _ <- meanwhile
                  stoodBy <- recorded.map(taken)
                  _ <- leave
                  _ <- eventually(recorded.map(taken(_).sizeIs == 2))
                  accepted <- standby.execute(lend)(loan, "ada").accepted
                  caughtUp <- standby.await(Guestbook, accepted.position)
                  status <- standby.status
                yield (stoodBy, caughtUp, status.runnerLock)
          nodes <- recorded.map(taken)
        yield assertTrue(
          stoodBy.size == 1,
          caughtUp == Right(()),
          nodes.distinct.size == 2,
          held == nodes.lastOption
        )

    suite("Runner locks")(
      on("one node at a time holds the runner lock, which it is given once, and another one is once it gave it up"):
        factory =>
          (factory.backend.flatMap(_.named("ada")), factory.backend.flatMap(_.named("bob"))).tupled.use: (ada, bob) =>
            for
              held <- opened(ada.runnerLock(first))
              refused <- free(bob, first)
              again <- free(ada, first)
              _ <- held.close
              released <- bob
                .runnerLock(first)
                .use(lock => free(ada, first).map(ada => (lock.isDefined, ada)))
              back <- free(ada, first)
            yield assertTrue(held.store.isDefined, !refused, !again, released == (true, false), back)
      ,
      on("a node that is gone has lost the runner lock, and another one is given it"): factory =>
        factory.backend
          .flatMap(_.named("bob"))
          .use: bob =>
            for
              ada <- opened(factory.backend.flatMap(_.named("ada")))
              held <- opened(ada.store.runnerLock(first))
              losing <- ZIO.foreach(held.store)(_.lost).fork
              holding <- Handovers.pending(losing)
              refused <- free(bob, first)
              _ <- ada.close
              lost <- losing.join
              (taken, kept) <- bob
                .runnerLock(first)
                .use: lock =>
                  // Only now does the node that is gone give up what it had, which is another one's by then
                  held.close *> free(bob, first).map(again => (lock.isDefined, !again))
            yield assertTrue(holding, !refused, lost.isDefined, taken, kept),
      on("the runner lock of one tenure is another one than that of the next, and only the latter's holder is shown"):
        factory =>
          (factory.backend, factory.backend).tupled.use: (backend, other) =>
            val begin = backend.takingOver(_.begin(Fingerprint.stored("library")))
            (backend.named("ada"), backend.named("bob")).tupled.use: (ada, bob) =>
              for
                unheld <- other.runnerLockHolder
                _ <- begin
                nobody <- other.runnerLockHolder
                held <- opened(ada.runnerLock(first))
                holder <- other.runnerLockHolder
                _ <- begin
                overtaken <- other.runnerLockHolder
                (beside, next) <- bob
                  .runnerLock(second)
                  .use(lock => other.runnerLockHolder.map(next => (lock.isDefined, next)))
                released <- other.runnerLockHolder
                _ <- held.close
              yield assertTrue(
                unheld.isEmpty,
                nobody.isEmpty,
                held.store.isDefined,
                holder.contains(ada.id),
                overtaken.isEmpty,
                beside,
                next.contains(bob.id),
                released.isEmpty
              )
      ,
      on("the status of every node names the one that runs the runners, and none once its store is closed"): factory =>
        for
          (record, recorded) <- Conformance.recording
          (before, during, after) <- Store[Task](model, factory, settings).use: serving =>
            for
              before <- serving.status
              running <- opened(Store[Task](model, factory, settings, record).flatTap(_.runners))
              _ <- eventually(recorded.map(taken(_).nonEmpty))
              during <- List(serving, running.store).traverse(_.status)
              _ <- running.close
              after <- serving.status
            yield (before.runnerLock, during.map(_.runnerLock), after.runnerLock)
          nodes <- recorded.map(taken)
        yield assertTrue(before.isEmpty, nodes.size == 1, during.forall(_ == nodes.headOption), after.isEmpty),
      goesOver("stops them")(_.flatMap(store => leaving(store.runners))),
      goesOver("closes its store")(store => leaving(store.flatTap(_.runners))),
      on("two calls of one store to run the runners take turns as two nodes do"): factory =>
        for
          (record, recorded) <- Conformance.recording
          (stoodBy, after) <- Store[Task](model, factory, settings, record).use: store =>
            for
              first <- opened(store.runners)
              _ <- eventually(recorded.map(taken(_).nonEmpty))
              (stoodBy, after) <- store.runners.surround:
                for
                  stoodBy <- meanwhile *> recorded.map(taken(_).size)
                  _ <- first.close
                  _ <- eventually(recorded.map(taken(_).sizeIs == 2))
                  status <- store.status
                yield (stoodBy, status.runnerLock)
            yield (stoodBy, after)
          nodes <- recorded.map(taken)
        yield assertTrue(stoodBy == 1, nodes.distinct.size == 1, after == nodes.headOption),
      on("the runners of the next version run although a node of the one before never gives up its runner lock"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            _ <- Store[Task](model, factory, settings).use_
            (holder, caughtUp, status, kept) <- factory.backend
              .flatMap(_.named("frozen"))
              .use: frozen =>
                frozen
                  .runnerLock(first)
                  .surround:
                    Store[Task](Deploys.Next.model, factory, settings, record).use: next =>
                      next.runners.surround:
                        for
                          accepted <- next.execute(lend)(loan, "ada").accepted
                          caughtUp <- next.await(Deploys.Next.Guestbook, accepted.position)
                          status <- next.status
                          holder <- recorded.map(taken)
                          kept <- free(frozen, first)
                        yield (holder, caughtUp, status.runnerLock, !kept)
          yield assertTrue(holder.size == 1, caughtUp == Right(()), status == holder.headOption, kept)
      ,
      on("a takeover that fails leaves the runner lock to the node that holds it"): factory =>
        for
          (record, recorded) <- Conformance.recording
          (before, failed, after) <- Store[Task](model, factory, settings, record).use: store =>
            store.runners.surround:
              for
                _ <- eventually(recorded.map(taken(_).nonEmpty))
                before <- store.status
                failed <- Store[Task](Deploys.Next.model, Deploys.dying(factory), settings).use_.exit
                after <- meanwhile *> store.status
              yield (before.runnerLock, failed, after.runnerLock)
          signals <- recorded
        yield assertTrue(
          failed.isFailure,
          before.isDefined,
          after == before,
          !signals.exists { case Signal.Runner.LockLost(_) => true; case _ => false }
        )
    ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(Handovers.limit)
