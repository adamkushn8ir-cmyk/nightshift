namespace Nightshift.Storage;

internal static class Schema
{
    /// <summary>Safe to run on every start: it only adds what is missing.</summary>
    public static string Create(string schema) => $"""
        create schema if not exists {schema};

        create table if not exists {schema}.workflows (
            id         bigint generated always as identity primary key,
            name       text        not null,
            created_at timestamptz not null default now()
        );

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
            workflow_id  bigint references {schema}.workflows (id) on delete cascade,
            step         text,
            waiting_on   integer     not null default 0,
            constraint jobs_status check (status in ('pending', 'blocked', 'running', 'succeeded', 'dead', 'cancelled'))
        );

        -- A database made by an earlier version has the jobs table already, without workflows.
        alter table {schema}.jobs add column if not exists workflow_id bigint references {schema}.workflows (id) on delete cascade;
        alter table {schema}.jobs add column if not exists step text;
        alter table {schema}.jobs add column if not exists waiting_on integer not null default 0;
        do $$
        begin
            if not exists (
                select 1 from pg_constraint
                where conname = 'jobs_status' and conrelid = '{schema}.jobs'::regclass and pg_get_constraintdef(oid) like '%blocked%'
            ) then
                alter table {schema}.jobs drop constraint if exists jobs_status;
                alter table {schema}.jobs add constraint jobs_status check (status in ('pending', 'blocked', 'running', 'succeeded', 'dead', 'cancelled'));
            end if;
        end $$;

        -- Which job waits for which. A job is blocked until every job it depends on has succeeded.
        create table if not exists {schema}.job_dependencies (
            job_id     bigint not null references {schema}.jobs (id) on delete cascade,
            depends_on bigint not null references {schema}.jobs (id) on delete cascade,
            primary key (job_id, depends_on)
        );
        create index if not exists job_dependencies_parent on {schema}.job_dependencies (depends_on);
        create index if not exists jobs_workflow on {schema}.jobs (workflow_id) where workflow_id is not null;
        create index if not exists jobs_blocked on {schema}.jobs (id) where status = 'blocked';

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
