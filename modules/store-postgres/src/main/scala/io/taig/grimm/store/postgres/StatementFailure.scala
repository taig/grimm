package io.taig.grimm.store.postgres

import cats.ApplicativeThrow
import cats.syntax.all.*
import cats.~>
import skunk.SqlState
import skunk.exception.EofException
import skunk.exception.PostgresErrorException
import skunk.exception.ProtocolError
import skunk.exception.SkunkException

/** A statement of a Postgres store failed: Postgres refused it, or the driver couldn't run it or read its answer. It
  * stands in for the driver's exception, which would show the statement's arguments, the row the driver read or
  * Postgres refused, and whatever Postgres quotes of them: events, rows, personal values and the keys they are
  * encrypted with (ADR 0036). It holds only names and the statement, and has no cause.
  *
  * @param problem
  *   what went wrong: the name of Postgres's error code with what it names of the schema and where in its source it was
  *   raised, or the driver's own description. Postgres's message isn't in it, as that may quote a value. Postgres logs
  *   it
  * @param code
  *   the SQLSTATE Postgres failed the statement with, unless the driver did
  * @param constraint
  *   the name of the constraint or the unique index the statement broke, if it broke one
  * @param statement
  *   the SQL, with `$1` and so on in place of its arguments, unless the driver didn't say which statement failed
  */
final case class StatementFailure(
    problem: String,
    code: Option[String],
    constraint: Option[String],
    statement: Option[String]
) extends RuntimeException(s"$problem.${statement.foldMap(sql => s" The statement: $sql")}")

object StatementFailure:
  /** Raises a [[StatementFailure]] wherever `F` raises an exception of the driver that may hold a value. Every
    * connection a store opens is wrapped in it once, where its pool is built, so no statement needs to redact anything.
    */
  private[postgres] def concealing[F[_]](using F: ApplicativeThrow[F]): F ~> F = new (F ~> F):
    override def apply[A](statement: F[A]): F[A] = F.adaptError(statement)(conceal)

  /** `throwable` without the values it may hold: everything the driver raises, except for a lost connection, which
    * holds only how many bytes were read.
    */
  private val conceal: PartialFunction[Throwable, Throwable] =
    case lost: EofException            => lost
    case error: PostgresErrorException =>
      StatementFailure(refused(error), Some(error.code), error.constraintName, error.sql)
    // What every exception of the driver describes itself as is a text of its own, unlike its details
    case error: SkunkException =>
      StatementFailure(s"The driver failed: ${error.message.stripSuffix(".")}", None, None, error.sql)
    case error: ProtocolError =>
      StatementFailure(s"The driver didn't expect a ${error.message.getClass.getSimpleName}", None, None, None)

  /** What `error` says went wrong, by names alone. */
  private def refused(error: PostgresErrorException): String =
    val state = SqlState.values.find(_.code == error.code).fold(error.code)(state => s"$state (${error.code})")
    val names = List(
      error.constraintName.map(name => s"the constraint $name"),
      error.columnName.map(name => s"the column $name"),
      error.tableName.map(name => s"the table $name")
    ).flatten
    val raised = (error.routine, error.fileName, error.line).mapN((routine, file, line) => s"$routine ($file:$line)")
    s"Postgres failed a statement with $state" + names.mkString(" of ").some.filter(_.nonEmpty).foldMap(" on " + _) +
      error.position.foldMap(position => s", at character $position") +
      raised.foldMap(raised => s", raised in $raised")
