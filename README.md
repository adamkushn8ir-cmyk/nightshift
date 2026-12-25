# Nightshift

[![Tests](https://github.com/adamkushn8ir-cmyk/nightshift/actions/workflows/tests.yml/badge.svg)](https://github.com/adamkushn8ir-cmyk/nightshift/actions/workflows/tests.yml)

**Background jobs that survive crashes, on the PostgreSQL you already have.**

<img src="docs/images/dashboard.webp" alt="The Nightshift dashboard while jobs are running: how many are waiting, running, retrying and failed in each queue, a bar for every minute's finished jobs, and the list of jobs underneath" width="100%">

Sending an email, calling another service, building a report: work like this should not make a person wait, and should not be lost when a server restarts halfway through. Nightshift takes the work, runs it in the background, and keeps trying until it is done.

It needs nothing but PostgreSQL. There is no Redis or message broker to run beside it.

## What it does

- **Tries again.** A failed job waits and goes again: 5 seconds, then 10, 20, 40, up to an hour apart.
- **Picks up after a crash.** If a worker dies mid-job, another notices within about half a minute and takes the job over.
- **Never hands one job to two workers**, however many are asking at once.
- **Runs things in order.** A workflow is a set of jobs where each step waits for the ones before it. Steps that do not depend on each other run side by side. If one fails, the rest wait until it is retried.
- **Runs things on a schedule**, with ordinary cron expressions, in any time zone. "9am in London" stays at 9am when the clocks change.
- **Will not queue the same thing twice.** Give a job a key, and a double click or a retried request adds nothing.
- **Starts jobs at once.** Workers are told about a new job by the database and do not wait for the next poll.
- **Works from any language.** A job can simply be "call this web address", so a Python or Node app can use it over HTTP.
- **Shows you what is going on**, and lets you retry, cancel or delete a job from the page.

<table>
<tr>
<td width="50%"><img src="docs/images/failed.webp" alt="A failed job opened up: the error the other service gave, the job's payload, and Retry and Delete buttons"></td>
<td width="50%"><img src="docs/images/schedules.webp" alt="The schedules list: three schedules with their cron expressions, time zones and when each runs next"></td>
</tr>
<tr>
<td><b>When a job fails for good</b>, the reason is kept with it. Fix the cause, press Retry.</td>
<td><b>Schedules</b> can be run now, paused or deleted.</td>
</tr>
</table>

## How a job moves

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Waiting: added
    [*] --> Blocked: added as a later step
    Blocked --> Waiting: the steps before it succeeded
    Waiting --> Running: a worker takes it
    Running --> Done: finished
    Running --> Waiting: failed, tries left
    Running --> Waiting: its worker died
    Running --> Failed: failed, no tries left
    Waiting --> Cancelled: cancelled
    Failed --> Waiting: retried
    Cancelled --> Waiting: retried
    Done --> [*]
```

## Run it

You need the [.NET 10 SDK](https://dotnet.microsoft.com/download) and PostgreSQL. If you have Docker, this starts a database:

```bash
docker run -d --name nightshift-db -p 5432:5432 -e POSTGRES_PASSWORD=change-me postgres:17-alpine
```

Then:

```bash
git clone https://github.com/adamkushn8ir-cmyk/nightshift.git
cd nightshift

export Nightshift__ConnectionString="Host=localhost;Username=postgres;Password=change-me"
dotnet run --project src/Nightshift.Server
```

Open <http://localhost:5080>. It makes its own tables the first time.

### Add a job from anything that can make a web request

```bash
curl -X POST http://localhost:5080/api/jobs -H "Content-Type: application/json" -d '{
  "type": "http",
  "payload": { "url": "https://example.com/webhooks/order-shipped", "body": { "order": 7 } },
  "uniqueKey": "order-7-shipped"
}'
```

Nightshift calls that address in the background. A server error, a timeout or a "too many requests" is retried. Other 4xx answers are not, because asking again would get the same answer. Every call carries `Nightshift-Job-Id` and `Nightshift-Attempt` headers, so the receiver can spot a repeat.

### Run something every weekday morning

```bash
curl -X PUT http://localhost:5080/api/schedules/morning-report -H "Content-Type: application/json" -d '{
  "cron": "0 9 * * 1-5",
  "timeZone": "Europe/London",
  "type": "http",
  "payload": { "url": "https://example.com/reports/daily" }
}'
```

### Do these, then that

<img src="docs/images/workflows.webp" alt="The Workflows page of the Nightshift dashboard, recorded live. A new order appears as five steps joined by arrows. The card is charged, then packing and labelling run side by side. Packing fails, the workflow turns red and says why, and the two steps after it wait. Retry is pressed, packing succeeds, and shipping and the receipt follow until all five are done" width="100%">

An order is charged, then packed and labelled side by side, then shipped once both are done:

```mermaid
flowchart LR
    charge --> pack --> ship --> receipt
    charge --> label --> ship
```

```bash
curl -X POST http://localhost:5080/api/workflows -H "Content-Type: application/json" -d '{
  "name": "order-1042",
  "steps": [
    { "name": "charge",  "type": "http", "payload": { "url": "https://example.com/charge/1042" } },
    { "name": "pack",    "type": "http", "payload": { "url": "https://example.com/pack/1042" },    "after": ["charge"] },
    { "name": "label",   "type": "http", "payload": { "url": "https://example.com/label/1042" },   "after": ["charge"] },
    { "name": "ship",    "type": "http", "payload": { "url": "https://example.com/ship/1042" },    "after": ["pack", "label"] },
    { "name": "receipt", "type": "http", "payload": { "url": "https://example.com/receipt/1042" }, "after": ["ship"] }
  ]
}'
```

Every step is an ordinary job: it is retried, picked up after a crash and shown on the dashboard like any other. If `pack` runs out of tries, `ship` and `receipt` wait. Retry it and the workflow carries on from there, without charging the card again. A workflow whose steps wait on each other in a loop is refused when it is added, with the names of the steps in the loop.

### Or use it inside a .NET app

```csharp
builder.Services
    .AddNightshift(options => options.ConnectionString = connectionString)
    .AddHandler<WelcomeEmail, WelcomeEmailHandler>("welcome-email");

public sealed record WelcomeEmail(string To);

public sealed class WelcomeEmailHandler(IEmailSender email) : IJobHandler<WelcomeEmail>
{
    public Task HandleAsync(WelcomeEmail job, JobContext context, CancellationToken cancellation) =>
        email.SendWelcomeAsync(job.To, cancellation);
}
```

```csharp
// Anywhere in the app:
await jobs.EnqueueAsync("welcome-email", new WelcomeEmail("sam@example.com"),
    new EnqueueOptions { UniqueKey = "welcome:sam@example.com" });
```

```csharp
// A workflow, from code:
await jobs.StartWorkflowAsync("order-1042", flow =>
{
    var charge = flow.Step("charge", "charge-card", new Order(1042));
    var pack = flow.Step("pack", "pack-order", new Order(1042)).After(charge);
    var label = flow.Step("label", "print-label", new Order(1042)).After(charge);
    flow.Step("ship", "book-courier", new Order(1042)).After(pack, label);
});
```

Throw from a handler and the job is tried again later. Throw `JobFailedForGoodException` when trying again could never help.

## How fast

On a two-core machine that was also running the database:

| | |
|---|---:|
| Adding jobs | 3,200 to 3,400 a second |
| Running them, four workers | 1,300 to 1,700 a second |
| Jobs that ran twice, out of 20,000 | 0 |
| Workflow steps, from adding to done | 400 to 900 a second |
| Steps that started before a step they wait for, out of 10,000 | 0 |

Every job is its own committed write to PostgreSQL, so these are numbers for work that survives a power cut, not for work held in memory.

Measured with [`bench/Nightshift.Bench`](bench/Nightshift.Bench/Program.cs), which also checks that every job ran exactly once, and that across 2,000 five-step workflows no step ever started early. The ranges are what five runs gave on a shared machine.

## How it stays correct

Each promise comes down to one SQL statement. [How it works](docs/HOW-IT-WORKS.md) goes through them in plain words.

| Promise | What makes it true |
|---|---|
| No job goes to two workers | `for update skip locked` when taking jobs |
| A dead worker's jobs are not lost | A hold on each job that runs out unless renewed |
| A late worker cannot overwrite a result | Finishing only works for the worker named on the job |
| No duplicate work | A unique index over unfinished jobs' keys |
| A step never starts early | Each waiting step counts the steps it waits for, and workers only take jobs that are not waiting |
| Two steps finishing together still let the next one go | Both count down the same row, so the second waits and counts from what the first left |
| A workflow is all there or not there at all | One statement adds every step and every "comes after" |
| A schedule fires once | Row locks, and a key naming the minute it was due |
| Finding the next job stays fast | An index holding only the jobs that are waiting |

## Tests

```bash
export NIGHTSHIFT_TEST_POSTGRES="Host=localhost;Username=postgres;Password=change-me"
dotnet test
```

The 125 tests run against a real PostgreSQL, not a stand-in, because the behaviour that matters is the database's. Among them:

- eight workers grabbing at once never get the same job
- twenty requests with the same key, at the same moment, make one job
- a job whose worker died is finished by another, and the dead worker's late result is refused
- a long job is not taken away while its worker is alive
- eight processes noticing the same due schedule add its job once
- two steps finishing in the same instant let the step after them go exactly once, forty times running
- eight workers on a sixty-step workflow run every step once, and none before what it waits for
- a failed step holds the rest back, and retrying it carries on without redoing what succeeded
- a database made by the previous version is upgraded in place, with its jobs intact
- cron times across both clock changes of the year
- shutting down lets a quick job finish and hands a long one back untouched

## Worth knowing

- **A job can run more than once.** If a worker dies after doing the work but before saying so, the job runs again. Write handlers so that a repeat does no harm.
- **One step of a workflow cannot be cancelled or deleted on its own.** The steps after it would wait for ever. Cancel or delete the workflow.
- **Set `Nightshift__ApiKey`** before the server is reachable by anything you do not control. Without it, anyone who can reach it can add jobs.
- **Set `Nightshift__AllowedHosts__0`** (then `__1`, and so on) to the hosts HTTP jobs may call. Otherwise anyone who can add jobs can make the server call addresses inside your network.

[MIT licence](LICENSE.txt)

The typefaces are Figtree, Barlow Condensed and Geist Mono, each under the SIL Open Font License: [FONTS.txt](FONTS.txt).

---

<sub>More of my projects, all built to the same look: [FrontierForge](https://github.com/adamkushn8ir-cmyk/frontierforge) · [Lodestone](https://github.com/adamkushn8ir-cmyk/lodestone) · [Yardstick](https://github.com/adamkushn8ir-cmyk/yardstick) · [Offline Chatbot](https://github.com/adamkushn8ir-cmyk/offline-chatbot) · [Tidemark](https://github.com/adamkushn8ir-cmyk/tidemark) · [Baseline Studio](https://github.com/adamkushn8ir-cmyk/baseline-studio)</sub>
