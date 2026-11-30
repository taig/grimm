package io.taig.grimm.scenario

import cats.effect.Resource
import io.taig.grimm.Tag
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Key
import io.taig.grimm.store.KeyStore
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

/** The contract every key store keeps (ADR 0014). A key store passes when every test here passes on a fresh, empty one
  * from `acquire`.
  */
object KeyStores:
  val ada: Tag = Tag("User", "ada")
  val grace: Tag = Tag("User", "grace")
  val linus: Tag = Tag("Speaker", "linus")

  /** What a key's bytes are, so two keys compare by value. */
  def bytes(key: Key): Seq[Byte] = key.bytes.toSeq

  def apply(acquire: Resource[Task, KeyStore[Task]]): Spec[Any, Throwable] =
    def on(name: String)(f: KeyStore[Task] => Task[TestResult]) = test(name)(acquire.use(f))

    suite("KeyStore")(
      on("create-or-get creates a key of 256 bits per subject once, and gets the same one after"): keys =>
        for
          created <- keys.createOrGet(Set(ada, grace))
          again <- keys.createOrGet(Set(ada, linus))
        yield assertTrue(
          created.keySet == Set(ada, grace),
          again.keySet == Set(ada, linus),
          created.values.forall(_.bytes.length == 32),
          bytes(again(ada)) == bytes(created(ada)),
          bytes(created(ada)) != bytes(created(grace))
        )
      ,
      on("a batch gets the key of each subject"): keys =>
        for
          created <- keys.createOrGet(Set(ada, grace, linus))
          got <- keys.get(Set(ada, linus))
        yield assertTrue(
          got.keySet == Set(ada, linus),
          got.toList.forall:
            case (subject, KeyStore.Entry.Present(key)) => bytes(key) == bytes(created(subject))
            case (_, KeyStore.Entry.Tombstone)          => false
        )
      ,
      on("destroying a key leaves a tombstone, and the others' keys"): keys =>
        for
          created <- keys.createOrGet(Set(ada, grace))
          _ <- keys.destroy(ada)
          got <- keys.get(Set(ada, grace))
        yield assertTrue(
          got(ada) == KeyStore.Entry.Tombstone,
          got(grace) match
            case KeyStore.Entry.Present(key) => bytes(key) == bytes(created(grace))
            case KeyStore.Entry.Tombstone    => false
        )
      ,
      on("destroying a subject without a key leaves a tombstone, and destroying it again changes nothing"): keys =>
        for
          _ <- keys.destroy(ada)
          _ <- keys.destroy(ada)
          got <- keys.get(Set(ada))
        yield assertTrue(got == Map(ada -> KeyStore.Entry.Tombstone))
      ,
      on("create-or-get refuses a tombstoned subject, so no key is created for it again"): keys =>
        for
          _ <- keys.createOrGet(Set(ada))
          _ <- keys.destroy(ada)
          _ <- keys.destroy(grace)
          refused <- keys.createOrGet(Set(ada, linus)).exit
          never <- keys.createOrGet(Set(grace)).exit
          got <- keys.get(Set(ada, grace))
        yield assertTrue(
          refused.causeOption.flatMap(_.failureOption) == Some(Defect.Erased(ada)),
          never.causeOption.flatMap(_.failureOption) == Some(Defect.Erased(grace)),
          got == Map(ada -> KeyStore.Entry.Tombstone, grace -> KeyStore.Entry.Tombstone)
        )
      ,
      on("a subject with neither a key nor a tombstone is an error, never shredded"): keys =>
        for
          _ <- keys.createOrGet(Set(ada))
          missing <- keys.get(Set(ada, grace)).exit
          empty <- keys.get(Set.empty)
        yield assertTrue(
          missing.causeOption.flatMap(_.failureOption) == Some(Defect.MissingKey(grace)),
          empty.isEmpty
        )
      ,
      on("two first create-or-gets of one subject at once agree on its key"): keys =>
        ZIO
          .collectAllPar(List.fill(8)(keys.createOrGet(Set(ada))))
          .map(created => assertTrue(created.map(keys => bytes(keys(ada))).distinct.size == 1))
    )
