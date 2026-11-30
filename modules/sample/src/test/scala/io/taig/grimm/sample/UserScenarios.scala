package io.taig.grimm.sample

import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

/** Examples of signing in. */
object UserScenarios:
  import RegistrationScenarios.{ada, grace}

  val adaAtGoogle: IdentityId = IdentityId("google|1001")
  val graceAtGoogle: IdentityId = IdentityId("google|1002")

  val nobody: Author = Author(user = None)

  /** Ada signing in with what Google knows about her. */
  val adaSignsIn: SignIn = SignIn(adaAtGoogle, "Ada Lovelace", "ada@example.com")

  /** Grace, signed up with her name and email address. */
  val graceSignedUp: UserSignedUp =
    UserSignedUp(grace, graceAtGoogle, Revealed(grace, "Grace Hopper"), Revealed(grace, "grace@example.com"))

  val commands: List[Scenario.Command] = List(
    scenario(signIn, "An identity signing in for the first time signs a new user up, with a personal name and email")
      .givenEvents(userSignedUp(graceSignedUp))
      .when(adaSignsIn, nobody, (user = ada))
      .thenAccepted(
        List(
          userSignedUp(
            UserSignedUp(ada, adaAtGoogle, Revealed(ada, "Ada Lovelace"), Revealed(ada, "ada@example.com"))
          )
        ),
        ada
      ),
    scenario(signIn, "A known identity finds its user and signs nobody up")
      .givenEvents(
        userSignedUp(UserSignedUp(ada, adaAtGoogle, Revealed(ada, "Ada Lovelace"), Revealed(ada, "ada@example.com")))
      )
      .when(adaSignsIn, nobody, (user = grace))
      .thenAccepted(Nil, ada),
    scenario(signIn, "A known identity finds its user even once the user's name and email are shredded")
      .givenEvents(userSignedUp(UserSignedUp(ada, adaAtGoogle, Shredded(ada), Shredded(ada))))
      .when(adaSignsIn, nobody, (user = grace))
      .thenAccepted(Nil, ada)
  )
