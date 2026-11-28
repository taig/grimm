package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

/** Examples of signing in. */
object UserScenarios:
  import RegistrationScenarios.{ada, grace}

  val adaAtGoogle: IdentityId = IdentityId("google|1001")
  val graceAtGoogle: IdentityId = IdentityId("google|1002")

  val nobody: Author = Author(user = None)

  val commands: List[Scenario.Command] = List(
    scenario(signIn, "An identity signing in for the first time signs a new user up")
      .givenEvents(userSignedUp(UserSignedUp(grace, graceAtGoogle)))
      .when(SignIn(adaAtGoogle), nobody, (user = ada))
      .thenAccepted(List(userSignedUp(UserSignedUp(ada, adaAtGoogle))), ada),
    scenario(signIn, "A known identity finds its user and signs nobody up")
      .givenEvents(userSignedUp(UserSignedUp(ada, adaAtGoogle)))
      .when(SignIn(adaAtGoogle), nobody, (user = grace))
      .thenAccepted(Nil, ada)
  )
