# 0085 — The content of a message is stored once, under a number

Status: **Accepted** (26 December 2026, by the project owner). Applies to
`mqttiumd-store-sqlite`: SQLite schema 28, and 29 with pinned certificates.
Amended 29 December 2026, by the project owner (the check of each content).

## Decision

1. **A number leads to a content.** The number is the key of the content;
   the row of each publication that has a content names it. The identity
   of the content is in both rows, and every search compares it: a number
   may be given again once its content has left, and a publication that
   outlives its content finds none.

2. **The count of the references is written in place,** in the transaction
   of the command that changes it.

3. **No index finds the publications of a content.** That an identity is
   not used twice is known from the receipt of the operation that brought
   it, and from the frontier of its origin once that receipt is collected.

4. **The start refuses a damaged link.** It refuses a file in which a
   publication that a copy or a retained message needs does not lead to
   its own content, and one whose contents are not those that it counts.

5. **A content that was altered is given to nobody.** Its row has the
   CRC-32C that the bytes had when they were stored. A checkpoint compares
   them before it writes the content, and the log that has it is kept until
   the file does. Whoever reads the content from the file compares them
   again. One that differs is a damage of the store: the start is refused,
   or the broker stops, and nothing of it is sent. The rest of the rows,
   topics and sessions among them, has no such check.

6. **No conversion.** A file of an earlier schema is refused, and not
   changed. No version was released with one.

## Why

The key of a content was its identity, of 32 bytes. SQLite keeps the rows
of such a table in the tree of its keys, so each search and each change of
a count went through the contents themselves. Under a number, the row of a
content is found and changed without reading it.

Measured on the store alone, before the index of point 3 was removed: for
a message of 1 KiB that waits for one receiver, the file takes 1,756 bytes
in place of 5,063. A client that comes back takes 500 messages of 100 KiB
in half the time. With contents of 100 bytes, a message takes 6 % less
processor time from its publication to its acknowledgement, in commits of
64.

## Consequences

- The image that the `log` and `volatile` modes write has the same format,
  and the `log` mode checks the links by the same rule before it writes
  one.
- As before, the start does not compare the count written beside a content
  with the copies that are there.
