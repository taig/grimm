package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.sample.json.*
import io.taig.otter.Json

// Users: a user is created the first time an identity signs in, and found every time after.

/** The identity provider's subject that signs a user in. */
val Identity = tagType("Identity", IdentityId.schema)

/** A user signs up with the name and email address the identity provider knows them by, both personal: erasing the user
  * shreds them, while the identity stays a tag in clear.
  */
final case class UserSignedUp(
    user: UserId,
    identity: IdentityId,
    name: Personal[UserId, String],
    email: Personal[UserId, String]
)

val userSignedUp = event("UserSignedUp")(
  (field("user", UserId.schema) :*
    field("identity", IdentityId.schema) :*
    field("name", personal(User, string)) :*
    field("email", personal(User, string))).to[UserSignedUp]
).tags(event => (User.of(event.user), Identity.of(event.identity)))

/** One user per identity, which is what lets signing in find the user an identity created. */
val UserIdentity = unique("UserIdentity", value = Identity, holder = User)
  .claimedBy(userSignedUp)(value = _.identity, holder = _.user)
  .rejects("IdentityTaken")

/** Signing in with an identity, and the name and email address its provider knows. */
final case class SignIn(identity: IdentityId, name: String, email: String)

/** Create-or-find: replies with the user that holds the identity, appending nothing, or signs a new user up. Two first
  * sign-ins of one identity both claim it, so one of them conflicts, is decided again and finds the other's user.
  */
val signIn = command[SignIn]("SignIn")
  .reads(input => (existing = UserIdentity.holder.of(input.identity)))
  .emits(userSignedUp)
  .supplies((user = fresh(UserId.schema)))
  .decide: (input, state, supplied, _) =>
    state.existing match
      case Some(user) => Right(Accept(Nil, user))
      case None       =>
        val user = supplied.user
        val signedUp = UserSignedUp(user, input.identity, Revealed(user, input.name), Revealed(user, input.email))
        Right(Accept(List(userSignedUp(signedUp)), user))
  .schemas(
    input = (field("identity", IdentityId.schema) :* field("name", string) :* field("email", string)).to[SignIn],
    reply = UserId.schema
  )

// Administrators: there is always at least one, so nobody can revoke or erase the last.

/** Carried by the events that concern an administrator, so the administrators are one global group. */
val Administrator = tagType("Administrator")

final case class AdministratorGranted(user: UserId)

final case class AdministratorRevoked(user: UserId)

final case class UserErased(user: UserId)

val administering: Json.Record[UserId] = field("user", UserId.schema).toRecord

val administratorGranted = event("AdministratorGranted")(administering.to[AdministratorGranted])
  .tags(event => (User.of(event.user), Administrator.always))

val administratorRevoked = event("AdministratorRevoked")(administering.to[AdministratorRevoked])
  .tags(event => (User.of(event.user), Administrator.always))

/** Names only the user, so it releases whatever the user holds through release by holder. It erases the user: their
  * name and email address read shredded from then on, everywhere, read models included.
  */
val userErased = event("UserErased")(administering.to[UserErased]).tags(event => User.of(event.user)).erases(User)

/** The last administrator can't be revoked or erased. `Administrator` is bare, so this is one global group, and an
  * erasure releases it by holder: erasing a user who isn't an administrator releases nothing.
  */
val LastAdministrator = atLeastOne("LastAdministrator", value = Administrator, holder = User)
  .claimedBy(administratorGranted)(holder = _.user)
  .releasedBy(administratorRevoked)(holder = _.user)
  .releasedBy(userErased)(holder = _.user)
  .rejects("LastAdministrator")

/** Makes the user an administrator. Granting it twice changes nothing. */
val grantAdministrator = command[AdministratorGranted]("GrantAdministrator")
  .emits(administratorGranted)
  .decide((input, _, _, _) => Right(Accept(List(administratorGranted(input)), ())))
  .schemas(input = administering.to[AdministratorGranted])

/** Takes administration away from the user, unless they are the last administrator. */
val revokeAdministrator = command[AdministratorRevoked]("RevokeAdministrator")
  .emits(administratorRevoked)
  .decide((input, _, _, _) => Right(Accept(List(administratorRevoked(input)), ())))
  .schemas(input = administering.to[AdministratorRevoked])

/** Erases the user, unless they are the last administrator. It reads nothing: only the constraint guards it. */
val eraseUser = command[UserErased]("EraseUser")
  .emits(userErased)
  .decide((input, _, _, _) => Right(Accept(List(userErased(input)), ())))
  .schemas(input = administering.to[UserErased])
