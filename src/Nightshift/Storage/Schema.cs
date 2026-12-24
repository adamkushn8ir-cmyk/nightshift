namespace Nightshift.Storage;

internal static class Schema
{
    /// <summary>Safe to run on every start: it only adds what is missing.</summary>
    public static string Create(string schema) => $"""
        create schema if not exists {schema};

        create table if not exists {schema}.jobs (
            id           bigint generated always as identity primary key,
            queue        text        not null,
            type         text        not null,
            payload      jsonb       not null,
            status       text        not null default 'pending',
            priority     integer     not null default 0,
            run_at       timestamptz not null default now(),
            attempts     integer     not null default 0,
            max_attempts integer     not null default 5,
            unique_key   text,
            locked_by    text,
            locked_until timestamptz,
            last_error   text,
            created_at   timestamptz not null default now(),
            started_at   timestamptz,
            finished_at  timestamptz,
            constraint jobs_status check (status in ('pending', 'running', 'succeeded', 'dead', 'cancelled'))
        );

        -- The one index a worker's "what is next?" walks, already in the order it wants.
        create index if not exists jobs_ready on {schema}.jobs (queue, priority desc, run_at, id) where status = 'pending';

        -- One unfinished job per key. A finished job frees its key.
        create unique index if not exists jobs_unique_key on {schema}.jobs (unique_key) where unique_key is not null and status in ('pending', 'running');

        create index if not exists jobs_leases on {schema}.jobs (locked_until) where status = 'running';
        create index if not exists jobs_finished on {schema}.jobs (finished_at) where status in ('succeeded', 'cancelled');
        create index if not exists jobs_recent on {schema}.jobs (status, id desc);

        create table if not exists {schema}.schedules (
            name             text primary key,
            cron             text        not null,
            time_zone        text        not null default 'UTC',
            queue            text        not null,
            type             text        not null,
            payload          jsonb       not null,
            max_attempts     integer     not null default 5,
            enabled          boolean     not null default true,
            next_run_at      timestamptz not null,
            last_enqueued_at timestamptz
        );
        """;
}
