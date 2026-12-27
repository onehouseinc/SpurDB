<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Hudi: acks, crashes and restarts

Why an acked span survives a crash of the Hudi writer, and why a second writer does not start.
The code is in `src/writer/hudi/staging.rs`, the tests in `tests/hudi_lease.rs`.

## Assumptions

1. **One writer per table.** SpurDB does not coordinate two running writers. The start check below
   catches one started by mistake; it is a guard, not concurrency control.
2. The store is durable and strongly consistent: a stored object shows in every later read and list.
3. A request that a dead process sent takes effect within the expiry (30 s) or not at all.
4. Clocks of two hosts may differ by any amount, but run at nearly the same rate.
5. Every writer of the table uses the same heartbeat interval (5 s) and tolerated misses (6), whose
   product is the expiry. They are constants, not settings.

## How it works

- **Flush.** Create the marker, store the data file, store the file's write status under
  `.hoodie/.spurdb-staged/<instant>/`, then ack.
- **Commit.** Send new flushes to the spare instant, wait for those in flight into the open one,
  commit that one with all its statuses, delete the stored statuses, then begin the next spare. One
  loop does this in order, on an interval that runs from when the last commit was stored.
- **Spare.** The instant that the next commit opens. No file goes to it before. Without one, because
  beginning it failed or its heartbeat expired, the commit begins an instant first, and rolls an
  expired spare back. The writer always has a pending instant while another commits, and hudi-rs
  then skips metadata table compaction, so the metadata table must stay off; the writer refuses a
  table that has it.
- **Heartbeat.** hudi-rs stores `.hoodie/.heartbeat/<instant>` before the instant is on the
  timeline and refreshes it every 5 s. A refresh that takes longer than 5 s counts as missed. It
  refuses to commit an instant whose last refresh is older than the expiry.
- **Start.** Read the heartbeat of every pending instant until none has changed for the expiry,
  then complete each one with its stored statuses. Roll back one that cannot be completed: a crash
  left it half begun, or another engine did. After 40 s, at the next poll, refuse to start if any
  heartbeat changed in the last 30 s, even if its writer died since; the next attempt starts.
- **Shutdown.** Commit, refuse new flushes, commit the open instant with what arrived meanwhile, then
  complete the spare without files.

## Claims

**An acked span is committed, by this process or the next start.** An ack follows the stored status,
so when a process dies, each acked file is in one of three states:

- Its instant is pending. The next start completes it with every stored status, which includes this
  one.
- Its instant is completed and the statuses are not yet deleted. A commit takes its statuses only
  once no flush into the instant is in flight, so it names every acked file. The next start checks
  that and deletes the statuses.
- Its instant is completed and the statuses are deleted. Nothing is left to do.

A file with no stored status was never acked. Completing its instant deletes it, by its marker. A
status can be stored although its request failed, so its flush was not acked; the next commit deletes
that file, and a start leaves out a status whose file is gone.

**A completed instant names every acked file, once.** A running writer retries a failed commit only
through hudi-rs `recommit`, with the same statuses, which does nothing for a completed instant. If
the first request takes effect after the retry looked, the instant has two completed files that name
the same data files, and readers return each row once. A start completes an instant only if it is
pending after the expiry. By assumption 3, a commit that the dead process sent has either taken
effect by then, so the instant is no longer pending, or never will.

**A start does not take over from a running writer.** Say the writer last refreshed at time *r*. The
starting process first sees that refresh at *s* ≥ *r* and acts only after *s* + expiry with no
change, measured on its own monotonic clock. A running writer refreshes every 5 s, so the heartbeat
changes and the start is refused. A writer that could not refresh for that long refuses its own
commit from *r* + expiry on, which is no later. No step compares a host clock with a stored time, so
clock skew does not matter.

**A restart finishes in bounded time.** After a shutdown nothing is pending and it does not wait.
After a crash it waits 30 s and at most one poll (2.5 s), plus the requests to complete the pending
instants, of which there are normally two or three.

## When an assumption breaks

- **Storage stalls longer than the expiry.** The writer cannot commit its open instant any more. It
  refuses writes with an error that names the instant, stops its heartbeats, and `/health` returns
  503 with the cause. A restart commits what it acked. A writer finds this out at its next commit,
  so an idle one still reports healthy until a span arrives.
- **A second writer runs anyway**, after such a stall. The first one stops at its next commit, so it
  can ack for up to one commit interval more. Those spans are committed by its next restart if the
  other writer completed or rolled back their instant. Two cases are not repaired: files the other
  writer deleted are lost, and files of an instant that was archived meanwhile are in no commit, so
  only snapshot reads return them. hudi-rs looks for another live writer when an instant begins,
  which for a spare is one commit before it is used; what protects a commit is that hudi-rs refuses
  one whose instant is no longer pending or whose heartbeat expired.
- **Beginning an instant fails halfway.** hudi-rs may leave it pending, and it archives no commit
  after a pending one, so the active timeline grows until the next start completes or rolls it back.
  No row is affected. The running writer leaves it alone, since it could be another engine's.
- **A commit lands after the expiry** (assumption 3). The instant then has two completed files.
  hudi-rs has no lock between processes that would prevent it. Both name the same files, since the
  statuses were stored before the first commit was sent, and hudi-rs and Spark read each row once.
