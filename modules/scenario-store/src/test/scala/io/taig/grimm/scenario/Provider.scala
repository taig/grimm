package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Port
import io.taig.grimm.scenario.SettingAside.advance
import zio.Promise
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*

import java.time.Instant
import scala.concurrent.duration.*

/** Stands in for whoever is behind a port that is asked about books: it answers by then as `answers` says, which is
  * with `response` unless it was told otherwise, and records in `asked` what it was asked for. What it fails with is
  * `broken`.
  */
final class Provider[R] private (
    response: R,
    broken: Throwable,
    asked: Ref[List[BookId]],
    answers: Ref[BookId => Task[R]]
):
  /** The handler of the port. */
  val answer: BookId => Task[R] = book => asked.update(_ :+ book) *> answers.get.flatMap(_(book))

  /** Answers each request as `answer` does from now on. */
  def answering(answer: BookId => Task[R]): Task[Unit] = answers.set(answer)

  /** Answers from now on for every book but those among `books`. */
  def failing(books: BookId*): Task[Unit] =
    answering(book => if books.contains(book) then ZIO.fail(broken) else ZIO.succeed(response))

  /** Answers every request from now on. */
  val open: Task[Unit] = failing()

  /** Asks to be left alone at each request from now on, `until` a time, if one is given. */
  def refusing(until: Option[Instant] = None): Task[Unit] = answering(_ => ZIO.fail(Port.NotNow(until)))

  /** The books it was asked for since this was asked last. */
  val lately: Task[List[BookId]] = asked.getAndSet(Nil)

  /** At which of the `seconds`, each a second after the one before, it was asked for a book, as `settle` ran at it. */
  def askedAt(seconds: Range)(settle: Task[Any]): Task[List[Int]] =
    lately *> Provider.each(seconds)(settle *> lately).map(_.flatMap((second, books) => books.as(second)))

object Provider:
  /** One that answers with `response` for every book but those among `books`, for which it raises `broken`. */
  def apply[R](response: R, broken: Throwable)(books: BookId*): Task[Provider[R]] =
    (Ref.make(List.empty[BookId]), Ref.make[BookId => Task[R]](_ => ZIO.succeed(response)))
      .mapN(new Provider(response, broken, _, _))
      .tap(_.failing(books*))

  /** What `task` ends with at each of the `seconds`, each a second after the one before. */
  def each[A](seconds: Range)(task: Task[A]): Task[List[(Int, A)]] =
    seconds.toList.traverse(second => advance(1.second) *> task.map(second -> _))

  /** What `body` finds while `settle` handles something and never comes back from the port, unless it is asked for what
    * `answers` is defined for. That is all another node sees of a process that died: nothing it holds is given back.
    */
  def dying[R, A](
      settle: (BookId => Task[R]) => Task[Any],
      answers: PartialFunction[BookId, Task[R]] = PartialFunction.empty
  )(body: Task[A]): Task[A] =
    for
      reached <- Promise.make[Nothing, Unit]
      handling <- settle(answers.applyOrElse(_, _ => reached.succeed(()) *> ZIO.never)).fork
      _ <- reached.await
      result <- body
      _ <- handling.interrupt
    yield result
