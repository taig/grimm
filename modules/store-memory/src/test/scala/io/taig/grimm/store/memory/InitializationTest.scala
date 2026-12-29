package io.taig.grimm.store.memory

import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.GlobalProjection
import io.taig.grimm.Inline
import io.taig.grimm.ReadModel
import io.taig.grimm.global
import io.taig.grimm.projection
import io.taig.otter.component.JsonComponent.int
import zio.ZIO
import zio.test.*

import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit

/** Two threads that initialize a read model's object and the object holding its event model at once. The JVM lets one
  * thread at a time initialize an object, so they wait for each other for good if each object needs the other one.
  */
object InitializationTest extends ZIOSpecDefault:
  /** Where both threads meet, each while it initializes an object of its own. */
  object Meeting:
    private val barrier = new CyclicBarrier(2)

    /** Waits for the other thread to arrive as well. */
    def arrive(): Unit =
      val _ = barrier.await(10, TimeUnit.SECONDS)

    /** What the read model needs from the object that holds it, once the other thread is initializing that one. A
      * method, as the compiler moves an argument with a block in it into the object that holds the read model.
      */
    def projected() =
      arrive()
      Holding.Giving

  object Holding:
    Meeting.arrive()

    val Giving: GlobalProjection["Giving", Int, "Donated", Author] =
      projection("Giving", global)(0).on(donated)((count, _) => count + 1)

    object Given extends ReadModel(Meeting.projected(), int, version = 1, Inline):
      val exactly = lookup(state => Equal(state, int)).single

    val model = EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = Given)

  /** A thread that a failure leaves behind, waiting, but that doesn't keep the JVM from exiting. */
  def thread(body: => Any): Thread =
    val thread = new Thread(() => { val _ = body })
    thread.setDaemon(true)
    thread

  override val spec: Spec[TestEnvironment, Any] = suite("InitializationTest")(
    test("two threads initialize a read model and the event model that holds it at once"):
      ZIO.attemptBlocking:
        val threads = List(thread(Holding.Given.lookups), thread(Holding.model.name))
        threads.foreach(_.start())
        threads.foreach(_.join(20_000))
        val done = threads.forall(!_.isAlive)
        // Neither object can be touched while a thread is stuck in it
        val names = if done then Holding.model.readModels.flatMap(_.lookups.map(_.name)) else Nil
        assertTrue(done, names == List("exactly"))
  )
