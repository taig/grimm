package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario

/** Every scenario of the sample. */
object SampleScenarios:
  val commands: List[Scenario.Command] =
    RegistrationScenarios.commands ++ UserScenarios.commands ++ AdministratorScenarios.commands ++
      ConferenceScenarios.commands ++ PublishingScenarios.commands ++ VoucherScenarios.commands ++ VoucherScenarios.redemptions ++
      ScheduleScenarios.commands ++ SessionScenarios.commands ++ CancellationScenarios.commands ++
      AbstractScenarios.commands ++ RecordingScenarios.commands

  val decodes: List[Scenario.Decode] = RegistrationScenarios.decodes ++ SessionScenarios.decodes

  val reactions: List[Scenario.Reaction] =
    AbstractScenarios.reactions ++ RegistrationScenarios.reactions ++ CancellationScenarios.reactions

  val attempts: List[Scenario.Attempt] = RecordingScenarios.attempts

  val givingUp: List[Scenario.GivingUp] = RecordingScenarios.givingUp

  /** What the Pure runner can run: everything but the reads. */
  val pure: List[Scenario.Command | Scenario.Decode | Scenario.Reaction | Scenario.Attempt | Scenario.GivingUp] =
    List.concat(commands, decodes, reactions, attempts, givingUp)

  /** What only the Store runner can run. */
  val reads: List[Scenario.Read] = AgendaScenarios.reads ++ CancellationScenarios.reads ++ DirectoryScenarios.reads ++
    ScheduleScenarios.reads ++ RecordingScenarios.reads

  /** What the Store runner can run: everything but the decodes. */
  val store: List[Scenario.Command | Scenario.Read | Scenario.Reaction | Scenario.Attempt | Scenario.GivingUp] =
    List.concat(commands, reads, reactions, attempts, givingUp)

  val all: List[Scenario] = pure ++ reads
