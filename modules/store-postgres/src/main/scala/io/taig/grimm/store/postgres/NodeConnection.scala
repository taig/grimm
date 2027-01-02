package io.taig.grimm.store.postgres

import cats.effect.Async
import cats.effect.Deferred
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Mutex
import cats.effect.std.NonEmptyHotswap
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import fs2.io.net.SocketOption
import jdk.net.ExtendedSocketOptions
import skunk.*
import skunk.codec.all.*
import skunk.data.Identifier
import skunk.implicits.*

import java.nio.channels.SocketChannel
import java.util.UUID
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** The one connection that a node holds outside of its pools for as long as it lasts (ADR 0058). What its session locks
  * is what the node holds for the others to see, so Postgres frees all of it once the connection is gone, however that
  * came about, and nothing has to be done to keep it. On it, the node is also told of every append (ADR 0067).
  *
  * A connection that is lost says so at once, as [[NodeConnection.Link.lost]], and the node connects anew as soon as it
  * asks for anything. Each connection is a [[NodeConnection.Link]] of its own, so nothing that was held by the one
  * before is ever taken to be held by the next.
  */
final private[postgres] class NodeConnection[F[_]] private (
    links: NonEmptyHotswap[F, NodeConnection.Link[F]],
    connect: Resource[F, NodeConnection.Link[F]],
    connecting: Mutex[F]
)(using F: Async[F]):
  import NodeConnection.*

  /** Connects anew if the connection is lost. */
  val connected: F[Unit] = connecting.lock.surround(use(_.alive).ifM(F.unit, links.swap(connect)))

  /** Runs `asking` over the connection as it is, which fails if it is lost, and isn't closed meanwhile. */
  def use[A](asking: Link[F] => F[A]): F[A] = links.get.use(asking)

  /** Runs `asking` over the connection, or over a new one if it is lost. If it is lost meanwhile, it runs again over
    * the next one, as whatever it was given is gone with the one before.
    */
  def ask[A](asking: Link[F] => F[A]): F[A] =
    val answer: F[Option[A]] = use: link =>
      asking(link).map(_.some).handleErrorWith(error => link.alive.ifM(F.raiseError(error), F.pure(none)))
    connected *> answer.flatMap(_.fold(ask(asking))(F.pure))

private[postgres] object NodeConnection:
  /** What names an advisory lock: one of [[PostgresBackend.Lock]], and a text that is hashed. */
  type Named = (Int, String)

  /** One connection of a node, from when it is made until it is gone.
    *
    * @param appends
    *   how often it was told of an append
    * @param held
    *   the locks that its session was given by [[take]]
    * @param taking
    *   held while it takes or gives up a lock
    * @param ended
    *   completed once it is gone
    */
  final class Link[F[_]] private[NodeConnection] (
      val session: Session[F],
      appends: SignallingRef[F, Long],
      held: Ref[F, Set[Named]],
      taking: Mutex[F],
      ended: Deferred[F, Unit]
  )(using F: Async[F]):
    /** Ends once the connection is gone, and every lock of its session with it. */
    val lost: F[Unit] = ended.get

    /** Says that something may have been appended: at once, for what came before the connection, and then each time it
      * is told of an append. Ends once the connection is gone.
      */
    val appended: Stream[F, Unit] = appends.discrete.void.interruptWhen(lost.attempt)

    /** Whether the session still has its connection. */
    val alive: F[Boolean] = session.unique(answering).attempt.map(_.isRight)

    /** Whether the session was given the lock `named`, and still has it. */
    def holds(named: Named): F[Boolean] = held.get.map(_.contains(named))

    /** Takes the lock `named` until [[release]] gives it up or the connection is gone, and says whether it did. It
      * doesn't if the session has it already, as Postgres would give it to that one again.
      */
    def take(named: Named): F[Boolean] = alone:
      holds(named).ifM(F.pure(false), session.unique(tryLock)(named).flatTap(held.update(_ + named).whenA(_)))

    /** Gives up the lock `named`, if the session has it. */
    def release(named: Named): F[Unit] = alone:
      (holds(named), ended.tryGet).flatMapN: (holds, ended) =>
        (held.update(_ - named) *> session.unique(unlock)(named)).void.whenA(holds && ended.isEmpty)

    private def alone[A](changing: F[A]): F[A] = taking.lock.surround(F.uncancelable(_ => changing))

  /** The connection of the node `id` to the database of `config`. Whenever it connects, the first time and anew, it
    * does what `resuming` says before the node asks for anything.
    */
  def apply[F[_]](config: PostgresConfig, id: UUID)(resuming: Link[F] => F[Unit])(using
      F: Async[F]
  ): Resource[F, NodeConnection[F]] =
    val connect = link(config, id).evalTap(resuming)
    (NonEmptyHotswap(connect), Resource.eval(Mutex[F])).mapN(new NodeConnection(_, connect, _))

  /** Connects, and listens to the store's [[channel]], before anybody is given the connection, so they miss nothing
    * that is appended from there on. By listening, it also hears of it when the connection is lost: skunk reads what
    * Postgres sends as it comes in, and tells whoever listens that it can't anymore.
    *
    * It listens until after the session is closed, as skunk reads nothing else while a notification waits for whoever
    * listens. Nor does it ever ask Postgres to stop: that fails once the connection is lost, and not every effect
    * recovers from a finalizer that fails.
    *
    * Closing it fails nothing: if it is lost already, there is nothing left to close.
    */
  private def link[F[_]](config: PostgresConfig, id: UUID)(using F: Async[F]): Resource[F, Link[F]] =
    val linked =
      for
        outlasting <- Supervisor[F]
        options <- Resource.eval(probing[F])
        session <- PostgresBackend.pool(config, size = 1, Session.DefaultSocketOptions ++ options).flatten
        _ <- Resource.eval(session.unique(enduring)(name(id)))
        channel <- Resource.eval(
          Identifier.fromValue(channel(config.schema)).leftMap(IllegalArgumentException(_)).liftTo[F]
        )
        (notifications, _) <- Resource.eval(session.channel(channel).listenR(maxQueued = 1).allocated)
        appends <- Resource.eval(SignallingRef.of[F, Long](0))
        ended <- Resource.eval(Deferred[F, Unit])
        listening = notifications.evalMap(_ => appends.update(_ + 1)).compile.drain.voidError
        _ <- Resource.eval(outlasting.supervise(F.guarantee(listening, ended.complete(()).void)))
        held <- Resource.eval(Ref.of[F, Set[Named]](Set.empty))
        taking <- Resource.eval(Mutex[F])
      yield Link(session, appends, held, taking, ended)
    Resource
      .makeFull[F, (Link[F], F[Unit])](poll => poll(linked.allocated))((_, close) => close.voidError)
      .map((link, _) => link)

  /** Has the node notice within half a minute that it was cut off, as [[enduring]] has Postgres do, where its system
    * can: without it, a node that runs the runners and only listens here may never find out.
    */
  private def probing[F[_]](using F: Async[F]): F[List[SocketOption]] =
    F.blocking(Using.resource(SocketChannel.open())(_.supportedOptions.asScala.toSet))
      .map: supported =>
        val timings = List(
          ExtendedSocketOptions.TCP_KEEPIDLE -> Probes.idle,
          ExtendedSocketOptions.TCP_KEEPINTERVAL -> Probes.interval,
          ExtendedSocketOptions.TCP_KEEPCOUNT -> Probes.count
        )
        SocketOption.keepAlive(true) :: timings.collect:
          case (option, value) if supported.contains(option) => SocketOption.integer(option, value)

  /** After how many seconds without a word either side asks the other whether it is still there, how many seconds later
    * it asks again, and how often it does before it takes the connection for lost.
    *
    * A system asks nothing while the other side hasn't acknowledged yet what it was sent, such as that something was
    * appended. So Postgres also takes the connection for lost once that takes `limit` seconds, which is as long as all
    * of its asking does. Java has nothing like that for a node.
    */
  private object Probes:
    val idle: Int = 15
    val interval: Int = 5
    val count: Int = 3
    val limit: Int = idle + interval * count

  private val prefix: String = "grimm "

  /** The channel on which every append to the store in `schema` is told. It is that schema's name: that isn't longer
    * than a channel's may be, and no other store in the database has it, so none wakes the runners of another one. No
    * later release may change it, as for every [[PostgresBackend.Lock]].
    */
  def channel(schema: String): String = schema

  /** What Postgres shows the connection of the node `id` as, which tells the other nodes whose it is. No later release
    * may change it, as for every [[PostgresBackend.Lock]].
    */
  private def name(id: UUID): String = s"$prefix$id"

  /** The id of the node whose connection Postgres shows as `name`, or none if it isn't the connection of a node. */
  def identified(name: String): Option[UUID] =
    Option
      .when(name.startsWith(prefix))(name.drop(prefix.length))
      .flatMap(id => Either.catchNonFatal(UUID.fromString(id)).toOption)

  /** Keeps a session that does nothing for long, has Postgres notice within half a minute that its node is gone, and
    * gives it the name that it is shown as. Where the system of Postgres knows none of these timings, Postgres only
    * logs that.
    */
  private val enduring: Query[String, String] =
    sql"""SELECT concat(
            set_config('idle_session_timeout', '0', false),
            set_config('tcp_keepalives_idle', '#${Probes.idle.toString}', false),
            set_config('tcp_keepalives_interval', '#${Probes.interval.toString}', false),
            set_config('tcp_keepalives_count', '#${Probes.count.toString}', false),
            set_config('tcp_user_timeout', '#${(Probes.limit * 1000).toString}', false),
            set_config('application_name', $text, false)
          )""".query(text)

  /** Succeeds while the session has its connection. */
  private val answering: Query[Void, Boolean] = sql"SELECT true".query(bool)

  /** Takes the session's lock if it is free, and says whether it did. */
  private val tryLock: Query[Named, Boolean] = sql"SELECT pg_try_advisory_lock($int4, hashtext($text))".query(bool)

  /** Gives the session's lock up, and says whether it held it. */
  val unlock: Query[Named, Boolean] = sql"SELECT pg_advisory_unlock($int4, hashtext($text))".query(bool)
