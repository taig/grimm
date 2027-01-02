package io.taig.grimm.store.postgres

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Tag
import io.taig.grimm.scenario.Conformance.event
import io.taig.grimm.scenario.Corrections
import io.taig.grimm.scenario.Members
import io.taig.grimm.scenario.RunnerLocks.named
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Key
import io.taig.grimm.store.KeyStore
import io.taig.grimm.store.Runners
import io.taig.grimm.store.Store
import io.taig.grimm.store.StoredEvent
import skunk.codec.all.int8
import skunk.codec.all.text
import skunk.codec.all.timestamptz
import skunk.implicits.*
import zio.*
import zio.interop.catz.*
import zio.test.*

import java.time.OffsetDateTime
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.duration.MILLISECONDS

/** The store-wide lock under load: appends at once from many fibers, an append held open in the middle of its
  * transaction, and a store pool that the appends, or the commands that read under the lock, exhaust.
  */
object PostgresLoadTest extends ZIOSpecDefault:
  import Members.*

  /** How often a test looks whether something happened. */
  val poll: FiniteDuration = FiniteDuration(10, MILLISECONDS)

  /** Each event of `config`'s schema, in position order, with the instant its transaction committed. */
  def committed(config: PostgresConfig): Task[List[(Long, OffsetDateTime)]] =
    PostgresBackend
      .pool[Task](config, 1)
      .use(
        _.use(
          _.execute(
            sql"""SELECT position, pg_xact_commit_timestamp(xmin)
                  FROM #${PostgresBackend.quote(config.schema)}.event ORDER BY position"""
              .query(int8 *: timestamptz)
          )
        )
      )

  /** How many transactions wait for the store-wide lock of `config`'s schema. */
  def waiting(config: PostgresConfig): Task[Long] =
    PostgresBackend
      .pool[Task](config, 1)
      .use(
        _.use(
          _.unique(
            sql"""SELECT count(*) FROM pg_locks
                  WHERE locktype = 'advisory' AND NOT granted
                  AND classid::bigint = $int8 AND objid::bigint = (hashtext($text)::bigint & 4294967295)"""
              .query(int8)
          )((PostgresBackend.Lock.Append.toLong, config.schema))
        )
      )

  /** `keys`, except that the first `get` once `armed` completes `entered` and waits for `release`. */
  def holding(
      keys: KeyStore[Task],
      armed: Ref[Boolean],
      entered: Promise[Nothing, Unit],
      release: Promise[Nothing, Unit]
  ): KeyStore[Task] = new KeyStore[Task]:
    override def createOrGet(subjects: Set[Tag]): Task[Map[Tag, Key]] = keys.createOrGet(subjects)
    override def get(subjects: Set[Tag]): Task[Map[Tag, KeyStore.Entry]] =
      armed.getAndSet(false).flatMap(ZIO.when(_)(entered.succeed(()) *> release.await)) *> keys.get(subjects)
    override def destroy(subject: Tag): Task[Unit] = keys.destroy(subject)

  /** The member each of `events` introduces, in their order. */
  def introducing(events: List[StoredEvent]): List[String] = events.flatMap(_.tags.flatMap(_.value))

  override val spec: Spec[TestEnvironment, Any] = suite("PostgresLoadTest")(
    test(
      "appends from many fibers at once lose nothing, each gets consecutive positions, and positions commit in order"
    ):
      val fibers = 16
      val appends = 25
      for
        config <- TestPostgres.fresh.map(_.copy(poolSize = 8))
        // Each append of 1 to 3 events, numbered apart across every fiber
        batches = List.tabulate(fibers, appends): (fiber, append) =>
          val first = (fiber * appends + append) * 3L
          NonEmptyList.fromListUnsafe(List.tabulate((fiber + append) % 3 + 1)(offset => event(first + offset, "A")))
        total = batches.flatten.map(_.size).sum
        (returned, followed, stored) <- PostgresBackend
          .factory[Task](config)
          .backend
          .mproduct(_.named("ada"))
          .use: (backend, node) =>
            for
              following <- Runners.follow(backend, node, Query.All, Position.start).take(total).compile.toList.fork
              returned <- ZIO.foreachPar(batches): batches =>
                ZIO.foreach(batches): batch =>
                  backend
                    .appending(_.insert(batch, condition = None))
                    .flatMap(appended => ZIO.fromEither(appended).orElseFail(new IllegalStateException("A conflict")))
                    .map(appended => batch.toList.zip(appended.toList.map(_.position)))
              followed <- following.join.timeoutFail(new IllegalStateException("The follower stalled"))(30.seconds)
              stored <- backend.head.flatMap(backend.read(Query.All, Position.start, _).compile.toList)
            yield (returned.flatten, followed, stored)
        commits <- committed(config)
      yield
        val positions = returned.map(_.map(_._2.value))
        assertTrue(
          positions.forall(append => append == List.range(append.head, append.head + append.size)),
          positions.flatten.sorted == List.range(1L, total + 1L),
          stored.map(event => event.id -> event.position) ==
            returned.flatten.map((event, position) => event.id -> position).sortBy(_._2.value),
          followed == stored,
          commits.map(_._1) == List.range(1L, total + 1L),
          commits.map(_._2).sliding(2).forall { case List(before, after) => !after.isBefore(before); case _ => true }
        )
    ,
    test("an append held open in its transaction never lets a follower skip it, nor the append queued behind it"):
      for
        config <- TestPostgres.fresh
        armed <- Ref.make(false)
        entered <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        factory = Backend.Factory[Task](
          PostgresKeyStore[Task](config).map(holding(_, armed, entered, release)),
          PostgresBackend[Task](config, _)
        )
        (queuedOnLock, whileHeld, followed) <- Store[Task](model, factory).use: store =>
          PostgresBackend
            .factory[Task](config)
            .backend
            .mproduct(_.named("ada"))
            .use: (follower, node) =>
              for
                seen <- Ref.make(List.empty[StoredEvent])
                following <- Runners
                  .follow(follower, node, Query.All, Position.start)
                  .evalTap(event => seen.update(_ :+ event))
                  .compile
                  .drain
                  .fork
                _ <- store.seed(author)(introduce(ada, "Ada"))
                _ <- armed.set(true)
                // Holds the store-wide lock and its event's position while it reveals the keys of its inline fold
                held <- store.seed(author)(introduce(grace, "Grace")).fork
                _ <- entered.await
                  .timeoutFail(new IllegalStateException("The append never fetched its keys"))(10.seconds)
                queued <- store.seed(author)(introduce(linus, "Linus")).fork
                // Bounded, so a store whose appends don't queue on the lock fails the assertions rather than hangs
                queuedOnLock <- (ZIO.sleep(Duration.fromScala(poll)) *> waiting(config))
                  .repeatUntil(_ > 0)
                  .timeout(5.seconds)
                // It has the time to read what it is told of while both are open
                _ <- (ZIO.sleep(Duration.fromScala(poll)) *> seen.get).repeatUntil(_.nonEmpty).timeout(5.seconds)
                _ <- ZIO.sleep(Duration.fromScala(poll) * 20)
                whileHeld <- seen.get
                _ <- release.succeed(())
                _ <- held.join *> queued.join
                _ <- (ZIO.sleep(Duration.fromScala(poll)) *> seen.get).repeatUntil(_.size >= 3).timeout(5.seconds)
                // A while longer, to see anything it would read twice
                _ <- ZIO.sleep(Duration.fromScala(poll) * 20)
                _ <- following.interrupt
                followed <- seen.get
              yield (queuedOnLock, whileHeld, followed)
      yield assertTrue(
        queuedOnLock.isDefined,
        introducing(whileHeld) == List("ada"),
        introducing(followed) == List("ada", "grace", "linus"),
        followed.map(_.position.value) == List(1L, 2L, 3L)
      )
    ,
    test("appends that exhaust the store's pool, one holding the lock, still fetch their keys through the key store's"):
      val members = List.tabulate(8)(index => MemberId(s"member$index"))
      for
        config <- TestPostgres.fresh.map(_.copy(poolSize = 2, keyPoolSize = 1))
        names <- Store
          .postgres[Task](model, config)
          .use: store =>
            ZIO.foreachPar(members)(member => store.seed(author)(introduce(member, member.value))) *>
              ZIO.foreach(members)(store.get(Names, _))
          .timeout(30.seconds)
      yield assertTrue(names == Some(members.map(member => Some(Revealed(member, member.value)))))
    ,
    test("commands that hold the lock while they read need no other connection of the pool"):
      for
        config <- TestPostgres.fresh.map(_.copy(poolSize = 1, keyPoolSize = 1))
        // Each reads the name revealed, and corrects it if nobody did before
        results <- Store
          .postgres[Task](Corrections.model, config, Store.Settings(retries = 0))
          .use: store =>
            store.seed(author)(introduce(ada, "Ada")) *>
              ZIO.foreachPar(List.range(0, 8)): number =>
                store.execute(Corrections.correct)(Corrections.of(ada, "Ada", s"Ada $number"), author)
          .timeout(30.seconds)
      yield assertTrue(
        results.map(_.count(_.isRight)) == Some(1),
        results.map(_.flatMap(_.left.toOption)) == Some(List.fill(7)(Corrections.Outdated))
      )
  ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
