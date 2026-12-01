package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

/** Examples of the last administrator, whom nobody can revoke or erase. */
object AdministratorScenarios:
  import ConferenceScenarios.carol
  import RegistrationScenarios.{ada, byAda, grace}

  val commands: List[Scenario.Command] = List(
    scenario(grantAdministrator, "A user is made an administrator, which claims the one global group")
      .givenEvents(administratorGranted(AdministratorGranted(ada)))
      .when(AdministratorGranted(grace), byAda)
      .thenAccepted(List(administratorGranted(AdministratorGranted(grace)))),
    scenario(revokeAdministrator, "The last administrator can't be revoked")
      .givenEvents(administratorGranted(AdministratorGranted(ada)))
      .when(AdministratorRevoked(ada), byAda)
      .thenRejected(LastAdministrator)(ada),
    scenario(revokeAdministrator, "An administrator is revoked while another remains")
      .givenEvents(administratorGranted(AdministratorGranted(ada)), administratorGranted(AdministratorGranted(grace)))
      .when(AdministratorRevoked(ada), byAda)
      .thenAccepted(List(administratorRevoked(AdministratorRevoked(ada)))),
    scenario(eraseUser, "The last administrator can't be erased")
      .givenEvents(administratorGranted(AdministratorGranted(ada)))
      .when(UserErased(ada), byAda)
      .thenRejected(LastAdministrator)(ada),
    scenario(eraseUser, "An administrator is erased while another remains")
      .givenEvents(administratorGranted(AdministratorGranted(ada)), administratorGranted(AdministratorGranted(grace)))
      .when(UserErased(ada), byAda)
      .thenAccepted(List(userErased(UserErased(ada)))),
    scenario(revokeAdministrator, "An administrator erased before no longer counts")
      .givenEvents(
        administratorGranted(AdministratorGranted(ada)),
        administratorGranted(AdministratorGranted(grace)),
        userErased(UserErased(grace))
      )
      .when(AdministratorRevoked(ada), byAda)
      .thenRejected(LastAdministrator)(ada),
    scenario(eraseUser, "Erasing a user who isn't an administrator releases nothing")
      .givenEvents(administratorGranted(AdministratorGranted(ada)))
      .when(UserErased(carol), byAda)
      .thenAccepted(List(userErased(UserErased(carol)))),
    scenario(eraseUser, "An administrator revoked before is erased like any other user")
      .givenEvents(
        administratorGranted(AdministratorGranted(ada)),
        administratorGranted(AdministratorGranted(grace)),
        administratorRevoked(AdministratorRevoked(grace))
      )
      .when(UserErased(grace), byAda)
      .thenAccepted(List(userErased(UserErased(grace))))
  )
