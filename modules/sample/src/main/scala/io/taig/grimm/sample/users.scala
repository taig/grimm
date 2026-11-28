package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.grimm.sample.json.*

// Users: a user is created the first time an identity signs in, and found every time after.

/** The identity provider's subject that signs a user in. */
val Identity = tagType("Identity", IdentityId.schema)

final case class UserSignedUp(user: UserId, identity: IdentityId)

val userSignedUp = event("UserSignedUp")(
  (field("user", UserId.schema) :* field("identity", IdentityId.schema)).to[UserSignedUp]
).tags(e => (User.of(e.user), Identity.of(e.identity)))

/** One user per identity, which is what lets signing in find the user an identity created. */
val UserIdentity = unique("UserIdentity", value = Identity, holder = User)
  .claimedBy(userSignedUp)(value = _.identity, holder = _.user)
  .rejects("IdentityTaken")

final case class SignIn(identity: IdentityId)

/** Create-or-find: replies with the user that holds the identity, appending nothing, or signs a new user up. Two first
  * sign-ins of one identity both claim it, so one of them conflicts, is decided again and finds the other's user.
  */
val signIn = command("SignIn", input = field("identity", IdentityId.schema).toRecord.to[SignIn], reply = UserId.schema)
  .reads(i => (existing = UserIdentity.holder.of(i.identity)))
  .emits(userSignedUp)
  .supplies((user = fresh(UserId.schema)))
  .decide: (input, state, supplied, _) =>
    state.existing match
      case Some(user) => Right(Accept(Nil, user))
      case None       => Right(Accept(List(userSignedUp(UserSignedUp(supplied.user, input.identity))), supplied.user))
