package io.taig.grimm

import zio.Chunk

/** A worked example, deliberately small but containing the three shapes of business rule that keep recurring:
  *
  *   - a lifecycle guard: you cannot deposit into an account that was never opened
  *   - a guard over accumulated state: you cannot withdraw more than the balance
  *   - a guard that blocks a transition: you cannot close an account that still holds money
  *
  * This lives in `test` rather than `main`: it exists to exercise the core, not to ship.
  */
object BankAccount:
  enum Command:
    case Open
    case Deposit(amount: Long)
    case Withdraw(amount: Long)
    case Close

  enum Event:
    case Opened
    case Deposited(amount: Long)
    case Withdrawn(amount: Long)
    case Closed

  enum State:
    case NotOpened
    case Active(balance: Long)
    case Closed

  enum Rejection:
    case AlreadyOpen
    case NotOpen
    case AlreadyClosed
    case InsufficientFunds(balance: Long, requested: Long)
    case BalanceNotZero(balance: Long)
    case NonPositiveAmount(amount: Long)

  val decider: Decider[Command, State, Event, Rejection] = Decider(
    initial = State.NotOpened,
    decide =
      case (State.NotOpened, Command.Open)                            => Right(Chunk(Event.Opened))
      case (State.Active(_), Command.Open)                            => Left(Rejection.AlreadyOpen)
      case (State.Closed, Command.Open)                               => Left(Rejection.AlreadyClosed)
      case (State.Active(_), Command.Deposit(amount)) if amount <= 0  => Left(Rejection.NonPositiveAmount(amount))
      case (State.Active(_), Command.Deposit(amount))                 => Right(Chunk(Event.Deposited(amount)))
      case (State.Active(_), Command.Withdraw(amount)) if amount <= 0 => Left(Rejection.NonPositiveAmount(amount))
      case (State.Active(balance), Command.Withdraw(amount)) if amount > balance =>
        Left(Rejection.InsufficientFunds(balance, amount))
      case (State.Active(_), Command.Withdraw(amount)) => Right(Chunk(Event.Withdrawn(amount)))
      case (State.Active(0), Command.Close)            => Right(Chunk(Event.Closed))
      case (State.Active(balance), Command.Close)      => Left(Rejection.BalanceNotZero(balance))
      case (State.NotOpened, _)                        => Left(Rejection.NotOpen)
      case (State.Closed, _)                           => Left(Rejection.AlreadyClosed)
    ,
    evolve =
      case (State.NotOpened, Event.Opened)                  => State.Active(balance = 0)
      case (State.Active(balance), Event.Deposited(amount)) => State.Active(balance + amount)
      case (State.Active(balance), Event.Withdrawn(amount)) => State.Active(balance - amount)
      case (State.Active(_), Event.Closed)                  => State.Closed
      case (state, _)                                       => state
  )

  /** A read model the write side cannot produce: every account's balance in one value.
    *
    * `Entity.state` can only answer for one account at a time, because a stream is the consistency boundary. Questions
    * that range over accounts -- who is overdrawn, what is the total on deposit -- need the log folded a second way.
    */
  val balances: Projection[Event, Map[StreamId, Long]] = Projection(
    initial = Map.empty,
    evolve = (balances, committed) =>
      committed.event match
        case Event.Opened            => balances.updated(committed.stream, 0L)
        case Event.Deposited(amount) => balances.updatedWith(committed.stream)(_.map(_ + amount))
        case Event.Withdrawn(amount) => balances.updatedWith(committed.stream)(_.map(_ - amount))
        case Event.Closed            => balances.removed(committed.stream)
  )
