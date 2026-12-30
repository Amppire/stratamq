# Committed record contract

Status: draft for [#32](https://github.com/Amppire/stratamq/issues/32). It defines what a record is, how it is identified, and what the network and disk formats must preserve. It describes the target behavior. The in-memory part is implemented; [Implementation status](#implementation-status) lists what is not.

## Terms

- **Proposed record:** what a publisher sends. It has no ID, position, timestamp or revision.
- **Accepted:** the broker has validated the proposed record and given it a place in a journal. This is the moment it becomes a record.
- **Saved:** the record is durable on disk. This happens after it is accepted.

This document avoids the word "committed" for either moment, because the issue and the architecture document use it for both.

## The record

| Field | Set by | Present | Meaning |
| --- | --- | --- | --- |
| ID | Broker | Always | UUIDv7 that identifies the record |
| Journal ID | Broker | Always | The journal the record belongs to |
| Position | Broker | Always | The record's place in that journal's order |
| Timestamp | Broker | Always | Broker clock when the record was accepted, in milliseconds since the Unix epoch |
| Revision | Broker | Only with a subject | The record's number within its subject's history, starting at 0 |
| Subject | Publisher | Optional | What the record is about; the broker keeps a revision history for it |
| Key | Publisher | Optional | Groups records that must be worked on one at a time |
| Headers | Publisher | Optional | Named metadata values |
| Payload | Publisher | Always | The message content |

## Rules

### Identity and immutability

1. The broker assigns the ID once, when it accepts the record. Delivery, replay and recovery use that ID and never generate a new one.
2. An accepted record is frozen: no field changes afterwards. A change is a new record with its own ID and position. If it has the same subject, it is that subject's next revision.
3. Batches, segments and disk offsets are not part of a record's identity. Delivery state, such as leases and attempt counts, is kept outside the record.

### Position

4. Each journal numbers its own records. A position only has meaning together with its journal ID.
5. Positions only increase and are never reused, including after a crash or retention. Gaps are therefore valid, and consumers must not assume that positions are consecutive. For now, reading from a skipped position moves on to the next record.

### Time

6. The broker's clock is the only source of the timestamp. A publisher that needs its own event time can put it in a header or the payload.

### Visibility and receipts

7. Consumers can see a record as soon as it is accepted, before it is saved. This favors lower latency: if the broker crashes before the save, a consumer may have seen a record that no longer exists.
8. A publish receipt returns the record's ID, position and, when it has a subject, revision.
9. The receipt is sent only after the record is saved. This rule comes from [the architecture document](../architecture.md) ("Publish acknowledges only achieved durability"), not from a new decision here.

### Finding records

10. Consumers can find a record by its ID, then use its journal ID and position to keep reading from there.
11. Looking up an ID that isn't there returns "not found", whether the record was removed, lost or never existed.
12. Reading from an expired position still returns the explicit expired-position error required by the architecture document.

## Network and disk formats

The two formats are independent and can change separately. Both carry every field in the table above, and decoding either one gives back the same record with the same ID.

| | Network | Disk |
| --- | --- | --- |
| Record and journal IDs | 36-character hyphenated UUID text | 16 raw bytes, in standard UUID byte order |
| Fields | Full record for every consumer | Full record |

The same ID in both forms:

```
Network: 01941f2e-7c3a-7b21-9f04-5d8e2a6b1c90
Disk:    01 94 1f 2e 7c 3a 7b 21 9f 04 5d 8e 2a 6b 1c 90
```

The broker converts between the two. Clients use the text form everywhere, including in receipts and when finding a record by ID.

The rest of the byte layout is defined by #10 for the network and by #38 and #42 for disk.

## Conflicts to resolve

These are differences between the rules above and the existing documents. They are recorded here, not resolved.

1. **Seeing records before they are saved (rule 7).** The architecture document requires stable IDs, subject heads and cursor checkpoints to survive a restart, and #32 requires the same ID on delivery and recovery. A record that was delivered but never saved cannot be recovered at all. A saved cursor or acknowledgement could also refer to a record that no longer exists. To settle with #35.
2. **Revisions after a crash.** Positions are never reused, but no equivalent decision exists for revisions. If a consumer sees revision 5 and the broker crashes before saving it, the next record for that subject could also become revision 5. A publisher's expected-revision check could then match a different record from the one it saw. To settle with #35.
3. **Receipt contents (rule 8).** #17 also asks for the timestamp and the achieved durability in the receipt.

## Open questions

- **Failed saves, retries and crash handling.** Deferred. This includes what happens when a save keeps failing. The direction discussed so far is that the broker retries the save.

## Left to other issues

- How positions stay unique after a crash, which needs something saved ahead of time: #37 and #38.
- Whether finding by ID needs an index: the in-memory journal scans for now.
- Recognizing a publisher's retry as a duplicate: #65. Until then, publishing again creates a new record with a new ID.

## Implementation status

Implemented, in memory only:

- `Journal::append` returns the ID, position and revision.
- Records carry their journal ID and position. Positions come from a counter, not from the record's index in the journal.
- Journal and stream reads handle position gaps.
- `Record::from_parts` rebuilds a record with its existing ID.
- `Journal::find` finds a record by ID by scanning the journal.

Not implemented yet:

- The network and disk formats, including converting IDs between text and raw bytes.
- Saving records, and sending the receipt only after the save (rule 9).
- Keeping IDs and positions across a restart.
- The expired-position error (rule 12), which depends on retention (#33 and #43).

## Acceptance criteria for #32

| Criterion | Status |
| --- | --- |
| Same ID on receipt, delivery, replay and recovery | Tested in memory for receipt, delivery, replay and rebuilding a record; recovery needs #37 and #38 and is subject to conflict 1 |
| Publish and committed/delivery representations documented | Covered here at field level; byte layouts belong to #10, #38 and #42 |
| Stored ID survives segment roll/restart | Cannot be tested until #37 and #38 exist |
| Identity tests assert equality, not just content | Done for the in-memory code |
