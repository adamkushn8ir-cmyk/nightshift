[← Back](../README.md)

# How it works

Nightshift keeps its jobs in one PostgreSQL table. There is no second system to run: no Redis, no message broker. Everything it promises comes down to a few SQL statements, each of which either happens completely or not at all.

## Taking a job

[`JobStore.ClaimAsync`](../src/Nightshift/Storage/JobStore.cs)

Many workers ask "what's next?" at the same moment. The danger is two of them being handed the same job.

```sql
with next as (
    select id from jobs
    where status = 'pending' and queue = any($1) and run_at <= now()
    order by priority desc, run_at, id
    limit $2
    for update skip locked
)
update jobs set status = 'running', attempts = attempts + 1, locked_by = $3, locked_until = now() + $4
from next where jobs.id = next.id
returning jobs.*
```

`for update` locks the rows a worker is about to take. `skip locked` tells every other worker to step over rows that are already locked and take the next ones. Nobody waits and nobody collides.

A test starts eight workers grabbing jobs as fast as they can and checks that 400 jobs were handed out 400 times, to 400 different takers.

## Finding the next job quickly

That query is only fast if PostgreSQL does not have to look at every row. One index covers it:

```sql
create index jobs_ready on jobs (queue, priority desc, run_at, id) where status = 'pending';
```

It holds only waiting jobs, already in the order workers want them. A table with ten million finished jobs and fifty waiting ones has an index fifty entries long.

## When a worker dies

A worker that crashes cannot say so. So a job is never simply "taken": it is taken *until a time*, and the worker keeps pushing that time back while it is alive.

- On taking a job, the worker's hold lasts 30 seconds.
- Every 10 seconds it renews the hold on everything it is running.
- A job whose hold has run out belonged to a worker that stopped. Any worker's housekeeping puts it back in line.

Renewing at a third of the hold means two renewals in a row can be lost before a job is thought abandoned.

### The worker that was only slow

Sometimes the "dead" worker is alive: its network dropped for a minute. By the time it comes back, another worker has the job. Two things stop that from going wrong:

- When it renews, it is told which jobs are still its own. The ones that are not, it stops working on.
- Marking a job done only works for the worker whose name is on it:

  ```sql
  update jobs set status = 'succeeded' ... where id = $1 and locked_by = $2 and status = 'running'
  ```

  A late result from the old worker changes nothing.

This means a job can *run* more than once, but it is only ever *recorded* once. Handlers should be safe to repeat.

## Retrying

A failed job goes back to waiting, with a later start time: 5 seconds, then 10, 20, 40, up to an hour, each nudged by up to 15% at random so a burst of failures does not all come back in the same instant.

After its last allowed try it is marked failed and left alone until someone retries or deletes it. A handler can also throw `JobFailedForGoodException` to say "trying again cannot help", which skips the remaining tries.

## Not queuing the same thing twice

Give a job a unique key and a second one with the same key is not added while the first is waiting or running:

```sql
create unique index jobs_unique_key on jobs (unique_key)
    where unique_key is not null and status in ('pending', 'running');
```

Because the index only covers unfinished jobs, the key is free again once the job is done.

The database enforces this, not the application. Twenty requests arriving in the same millisecond still make one job, and a test does exactly that.

## Starting at once

Workers do not find new jobs by asking over and over. Adding a job also sends a PostgreSQL notification, and each worker keeps one connection open that does nothing but listen. A new job starts within milliseconds.

Polling is still there, every two seconds, for the jobs that nothing announces: ones scheduled for later, and ones waiting to be retried.

## Schedules

[`ScheduleStore.EnqueueDueAsync`](../src/Nightshift/Scheduling/ScheduleStore.cs) · [`CronExpression.cs`](../src/Nightshift/Scheduling/CronExpression.cs)

A schedule is a row with a cron expression and the time it is next due. Every worker's housekeeping looks for rows that are due, adds their jobs and moves them on.

Several workers will notice the same due schedule. Two things keep that to one job:

- The due rows are locked with `skip locked`, so only one worker handles each.
- The job's unique key is the schedule's name plus the minute it was due.

If every worker was down for three hours, an every-minute schedule runs once when they come back, not 180 times.

Times are read in the schedule's own time zone. "9am in London" stays at 9am when the clocks change. A time that does not exist on the day clocks go forward is skipped, and a time that happens twice when they go back counts once.

## Shutting down

When the application stops, the worker stops taking jobs and gives running ones 20 seconds. Anything still going is handed back as if it had never been taken: no try is used up, and another worker picks it up straight away.

## The clock

Every "is it time yet?" is answered by the database's clock, never the worker's. Workers on machines whose clocks disagree still agree about when a job is due.

## What it does not do

- **It does not run a job exactly once.** Nothing can, across a crash. It runs each job at least once and records it once.
- **It is not for millions of jobs a second.** It is for the far more common case of an application that already has PostgreSQL and needs dependable background work without another system to look after.
