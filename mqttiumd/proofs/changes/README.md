# The changes of a table, written to the file

`mqttiumd_store_api::changes::Changes` tells which rows of a table held in
memory the file lacks or holds otherwise, so that a write brings those only.

What is shown, with Kani on the production body, for keys and rows of one byte:

- `a_write_gives_the_file_the_rows_of_the_table`: from any state that the
  invariant allows, after one more change of any row, a write leaves in the file
  the row of the table (C2), and inserts none where one is (C1). The rows that
  the file lacks are found once each: those noted, then those past the mark (C6,
  C7);
- `the_next_changes_start_from_the_file`: the state after a write is one that
  the invariant allows (C3, C4), and a row that the file may hold is noted when
  it is touched (C5).

The invariant, for each row: the file has none past the mark; the table has none
past the greatest key touched; up to the mark, a row that is not noted is the
same in both. The rows are independent, so one row stands for all. The two
harnesses together make an induction: they hold for any number of changes and
writes, without a bound.

What is not shown: that the store calls `touch` for each row it changes, and
that the writer deletes and inserts as `Taken` says. A test of the store
compares the file with the whole state at each write. Nor that a walk of the
parts of a table that changed visits each of those rows: a debug build compares
it with a walk of the whole table at each write.

~~~sh
python3 proofs/prove.py changes
~~~
