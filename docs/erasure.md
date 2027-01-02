# Erasure

Grimm keeps every event forever, so it can't delete a data subject's personal data from the event store. It erases
them by crypto-shredding: each personal value is encrypted under its subject's key, and erasing the subject destroys the
key. This page describes what that does, and what it leaves untouched.

It is not legal advice, and Grimm makes no claim that crypto-shredding satisfies the right to erasure (Art. 17 GDPR) or
any other obligation. Whether your system complies depends on all of it, Grimm being one part. Decide that with
whoever is responsible for data protection in your organisation.

## What erasure does

- **Personal values are declared in the schema.** `personal(Subject, schema)` marks a value, at any depth of an event's
  data, as personal to a data subject. The event has to carry that subject's tag. Metadata can't hold personal values.
- **Events never hold plaintext.** An append encrypts each personal value with AES-256-GCM under its subject's key, and
  the event store keeps only the ciphertext. The keys live in the key store, apart from the events.
- **An erasure is an event.** An event type marked `.erases(Subject)` erases every subject of that type it is tagged
  with. It is part of the history like any other event.
- **The erasure runner destroys the key, then rebuilds.** For each erasure event, in order, the erasure runner
  destroys the subject's key and leaves a tombstone in its place. Then it rebuilds every read model row that held one
  of the subject's values, folding it again from the events. Once the key is gone, every read of the subject's values
  gives `Shredded`, in commands, read models, automations, jobs and upcasters alike. A row that is rebuilt holds
  them shredded, and whatever a projection derived from them, such as initials or a search column, is gone with them.
- **The tombstone keeps the subject erased.** The key store refuses to create a key for a tombstoned subject, so a
  later append of a revealed value for that subject fails as a defect.

## What erasure doesn't cover

- **External side effects.** Whatever left the store before the erasure is out of Grimm's reach. A mail an automation
  or a job sent, a request it made of a port, such as a text sent to a translation service, and anything the port's handler
  stored or forwarded are not undone.
- **Application tables.** Grimm erases only what it stores. Your own tables, caches, search indexes, exports, and any
  copy your SQL made of a read model's view keep whatever they hold. Erase those yourself, for example from the same
  erasure event.
- **Logs.** Grimm logs nothing, its signals carry identifiers only, and a statement that fails shows no values
  (ADR 0036). But your application's logs, your port handlers' logs, and the database's logs can hold personal values,
  and erasure doesn't touch them. `operations.md` says how to keep values out of the database's log.
- **Backups of the key store.** Destroying a key deletes it from the live key store only. A backup, a snapshot, a
  replica or an archived write-ahead log taken before the erasure still holds the key. Anyone who has one of them and
  the events can decrypt the subject's values. Until Postgres vacuums the table, the deleted key also stays in the
  database file. Plan for backups to expire, and never restore a key store backup over erasures made after it was taken.
- **Plaintext copies in read models.** Read model rows hold personal values in plaintext, so lookups can filter and
  sort by them. The erasure runner rewrites those rows, but the same caveats apply to them as to the key store: old row
  versions stay until vacuum, and backups, replicas and archived write-ahead logs keep the plaintext they had.
- **The erasure runner's lag.** Between an erasure event and the moment the erasure runner passes it, the subject's
  values still read revealed. Commands can still write new ones. A value written in that window is encrypted under the
  key about to be destroyed, so it reads `Shredded` once it is. `store.status` shows the erasure runner's lag, and
  `store.awaitErasure(position)` waits until it has passed an erasure.
- **A deploy.** Someone erased while a new version builds its read models may read revealed in them until the erasure
  runner has erased them again, which it does right after the takeover (ADR 0057).
- **What a command returned.** `Accepted` holds the command's events and the rows it changed, with their personal
  values as they read then. `store.get(readModel, key, after = accepted)` still answers them revealed once the subject is
  erased (ADR 0060). Answer the command with it, and don't keep it.
- **Read models that the event model no longer declares.** Such a read model stays in the database as it was, and no
  later erasure reaches it until it is declared again. The start that takes the store over names each one as
  `Signal.Startup.Undeclared`.
- **The ciphertext itself.** The events keep the ciphertext for good. Destroying the key makes it unreadable for as long
  as AES-256-GCM holds and the key never leaked. It doesn't make the data disappear.
- **Identifiers.** A subject's id, its tag and every other value not declared `personal` stay readable. The id is
  pseudonymous, not anonymous, as long as anything else links it to the person.

## The EDPB's position

The European Data Protection Board discusses this technique in its guidelines on blockchain technologies, which, like
an event store, can't delete what they recorded. It does not say that destroying a key erases personal data. From
EDPB, _Guidelines 02/2025 on processing of personal data through blockchain technologies_, version 2.0, adopted on
7 July 2026:

> Encryption of personal data: To address this issue, one measure is to encrypt personal data before storing it on a
> blockchain. Using state-of-the-art encryption algorithms and keys, the data will be accessible in clear text only to
> those knowing the appropriate key. This also means that upon deletion of this decryption key, the encrypted data will
> be unintelligible, at least until the algorithm is broken, the decryption techniques advance sufficiently to allow the
> decryption of the cipher text, or if the key had already been compromised or leaked. The EDPB recalls that encrypted
> personal data is still personal data and encryption does not remove the need for GDPR compliance. Further, even
> state-of-the-art encryption perfectly implemented will be overtaken by time if the blockchain is retained
> indefinitely. This needs to be taken into consideration by the controller when deciding whether to store encrypted
> personal data on the chain.

(§ 4.2, paragraph 51)

> The EDPB emphasises that technical impossibility cannot be invoked to justify non-compliance with GDPR requirements.

(§ 4.2, paragraph 50)

Source: <https://www.edpb.europa.eu/documents/guideline/guidelines-022025-on-processing-of-personal-data-through-blockchain_en>
