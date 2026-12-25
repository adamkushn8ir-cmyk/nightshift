using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace Nightshift.Storage;

/// <summary>
/// Everything that touches the jobs table. Each method is one statement, so each either happens
/// or does not: there is no half-claimed or half-finished job for a crash to leave behind.
/// </summary>
public sealed class JobStore : IAsyncDisposable
{
    public const string Channel = "nightshift_jobs";

    private const string Columns = "id, queue, type, payload, status, priority, run_at, attempts, max_attempts, unique_key, locked_by, locked_until, last_error, created_at, started_at, finished_at, workflow_id, step, waiting_on";

    private readonly NpgsqlDataSource _database;
    private readonly bool _ownsDatabase;
    private readonly string _schema;

    public JobStore(NightshiftOptions options, NpgsqlDataSource? database = null)
    {
        options.Validate();
        Options = options;
        _schema = options.Schema;
        _ownsDatabase = database is null;
        _database = database ?? NpgsqlDataSource.Create(options.ConnectionString);
    }

    public NightshiftOptions Options { get; }
    public NpgsqlDataSource Database => _database;

    public async Task MigrateAsync(CancellationToken cancellation = default)
    {
        await using var connection = await _database.OpenConnectionAsync(cancellation);
        // Two processes starting together would otherwise race to create the same tables.
        await using var transaction = await connection.BeginTransactionAsync(cancellation);
        await Execute(connection, "select pg_advisory_xact_lock(hashtext('nightshift-migrate'))", cancellation);
        await Execute(connection, Schema.Create(_schema), cancellation);
        await transaction.CommitAsync(cancellation);
    }

    public async Task<EnqueueResult> EnqueueAsync(string type, JsonElement payload, EnqueueOptions? options = null, CancellationToken cancellation = default)
    {
        options ??= new EnqueueOptions();
        if (string.IsNullOrWhiteSpace(type)) throw new ArgumentException("A job needs a type.", nameof(type));
        if (string.IsNullOrWhiteSpace(options.Queue)) throw new ArgumentException("A job needs a queue.", nameof(options));
        if (options.MaxAttempts < 1) throw new ArgumentException("A job needs at least one attempt.", nameof(options));

        for (var attempt = 0; ; attempt++)
        {
            // If an unfinished job already holds the key, nothing is inserted.
            await using (var command = _database.CreateCommand($"""
                with added as (
                    insert into {_schema}.jobs (queue, type, payload, priority, run_at, max_attempts, unique_key)
                    values ($1, $2, $3, $4, coalesce($5, now() + $6), $7, $8)
                    on conflict (unique_key) where unique_key is not null and status in ('pending', 'running') do nothing
                    returning id
                )
                select id, pg_notify('{Channel}', $1) from added
                """))
            {
                command.Parameters.AddWithValue(options.Queue);
                command.Parameters.AddWithValue(type);
                command.Parameters.Add(new NpgsqlParameter { Value = payload.GetRawText(), NpgsqlDbType = NpgsqlDbType.Jsonb });
                command.Parameters.AddWithValue(options.Priority);
                command.Parameters.Add(new NpgsqlParameter { Value = (object?)options.RunAt?.ToUniversalTime() ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.TimestampTz });
                command.Parameters.AddWithValue(options.Delay ?? TimeSpan.Zero);
                command.Parameters.AddWithValue(options.MaxAttempts);
                command.Parameters.Add(new NpgsqlParameter { Value = (object?)options.UniqueKey ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
                if (await command.ExecuteScalarAsync(cancellation) is long added) return new EnqueueResult(added, Created: true);
            }

            // Something else holds the key. It is looked up in a statement of its own, because the
            // insert above cannot see a row that another request committed while it was waiting.
            await using (var find = _database.CreateCommand($"select id from {_schema}.jobs where unique_key = $1 and status in ('pending', 'running')"))
            {
                find.Parameters.AddWithValue(options.UniqueKey!);
                if (await find.ExecuteScalarAsync(cancellation) is long existing) return new EnqueueResult(existing, Created: false);
            }

            // The job holding the key finished in between the two statements, so the key is free again.
            if (attempt == 4) throw new InvalidOperationException("The job could not be added because others with the same key kept finishing at that moment. Try again.");
        }
    }

    /// <summary>
    /// Takes up to <paramref name="limit"/> jobs that are due, marking them as this worker's.
    /// "skip locked" is what lets many workers ask at once: each steps over rows another is already
    /// taking, so no two are ever handed the same job and none waits on another.
    /// </summary>
    public async Task<IReadOnlyList<Job>> ClaimAsync(string worker, IReadOnlyCollection<string> queues, int limit, CancellationToken cancellation = default)
    {
        if (limit < 1 || queues.Count == 0) return [];
        await using var command = _database.CreateCommand($"""
            with next as (
                select id from {_schema}.jobs
                where status = 'pending' and queue = any($1) and run_at <= now()
                order by priority desc, run_at, id
                limit $2
                for update skip locked
            )
            update {_schema}.jobs job
            set status = 'running', attempts = attempts + 1, locked_by = $3, locked_until = now() + $4, started_at = now()
            from next where job.id = next.id
            returning {Qualified("job")}
            """);
        command.Parameters.AddWithValue(queues.ToArray());
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(worker);
        command.Parameters.AddWithValue(Options.Lease);
        var jobs = await ReadJobs(command, cancellation);
        return [.. jobs.OrderByDescending(job => job.Priority).ThenBy(job => job.RunAt).ThenBy(job => job.Id)];
    }

    /// <summary>
    /// Marks a job done, and in the same statement lets go of any step that was waiting for it.
    /// Returns false if the job is no longer this worker's, in which case another worker has it and
    /// its result stands.
    ///
    /// Each waiting step counts the steps it still waits for. Two of those finishing at the same
    /// moment both update that one row, so the second waits for the first and then counts down from
    /// what the first left: the step is let go exactly once, by whichever finishes last.
    /// </summary>
    public async Task<bool> CompleteAsync(long id, string worker, CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"""
            with done as (
                update {_schema}.jobs set status = 'succeeded', finished_at = now(), locked_by = null, locked_until = null, last_error = null
                where id = $1 and locked_by = $2 and status = 'running'
                returning id
            ),
            freed as (
                update {_schema}.jobs next
                set waiting_on = next.waiting_on - 1,
                    status = case when next.waiting_on <= 1 then 'pending' else 'blocked' end,
                    run_at = case when next.waiting_on <= 1 then now() else next.run_at end
                from {_schema}.job_dependencies link, done
                where link.depends_on = done.id and next.id = link.job_id and next.status = 'blocked'
                returning next.queue, next.status
            )
            select (select count(*) from done), (select count(pg_notify('{Channel}', queue)) from freed where status = 'pending')
            """);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(worker);
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        return await reader.ReadAsync(cancellation) && reader.GetInt64(0) == 1;
    }

    /// <summary>
    /// Marks done a job the caller already holds. Only a step of a workflow can have anything waiting
    /// for it, so any other job takes the short statement and pays nothing for workflows existing.
    /// </summary>
    public async Task<bool> CompleteAsync(Job job, string worker, CancellationToken cancellation = default)
    {
        if (job.WorkflowId is not null) return await CompleteAsync(job.Id, worker, cancellation);
        return await Execute($"""
            update {_schema}.jobs set status = 'succeeded', finished_at = now(), locked_by = null, locked_until = null, last_error = null
            where id = $1 and locked_by = $2 and status = 'running'
            """, cancellation, job.Id, worker) == 1;
    }

    /// <summary>
    /// Lets go of any step whose earlier steps have all succeeded but which is still marked as
    /// waiting. <see cref="CompleteAsync"/> normally does this the moment the last one finishes. This
    /// is the safety net behind it, run every few seconds: it goes by what the earlier steps actually
    /// are, not by the count, so a count that was ever left too high cannot strand a step.
    /// </summary>
    public Task<int> ReleaseReadyStepsAsync(CancellationToken cancellation = default) =>
        Execute($"""
            with ready as (
                update {_schema}.jobs step
                set status = 'pending', waiting_on = 0, run_at = now()
                where step.status = 'blocked' and not exists (
                    select 1 from {_schema}.job_dependencies link
                    join {_schema}.jobs earlier on earlier.id = link.depends_on
                    where link.job_id = step.id and earlier.status <> 'succeeded')
                returning step.queue
            )
            select pg_notify('{Channel}', queue) from ready
            """, cancellation, scalarRows: true);

    /// <summary>
    /// Records a failed try. The job waits and goes again, unless it is out of tries or
    /// <paramref name="forGood"/> says another try could not help.
    /// </summary>
    public async Task<bool> FailAsync(long id, string worker, string error, bool forGood = false, CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"""
            update {_schema}.jobs
            set status = case when $4 or attempts >= max_attempts then 'dead' else 'pending' end,
                run_at = case when $4 or attempts >= max_attempts then run_at
                              else now() + least($5 * power(2, attempts - 1), $6) * (0.85 + random() * 0.3) end,
                finished_at = case when $4 or attempts >= max_attempts then now() end,
                last_error = $3, locked_by = null, locked_until = null
            where id = $1 and locked_by = $2 and status = 'running'
            """);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(worker);
        command.Parameters.AddWithValue(error.Length > 4000 ? error[..4000] : error);
        command.Parameters.AddWithValue(forGood);
        command.Parameters.AddWithValue(Options.FirstRetryDelay);
        command.Parameters.AddWithValue(Options.MaximumRetryDelay);
        return await command.ExecuteNonQueryAsync(cancellation) == 1;
    }

    /// <summary>Hands a job back untouched, as if it had never been taken. Used when a worker is shutting down.</summary>
    public async Task<bool> ReleaseAsync(long id, string worker, CancellationToken cancellation = default) =>
        await Execute($"""
            update {_schema}.jobs set status = 'pending', attempts = greatest(attempts - 1, 0), locked_by = null, locked_until = null, started_at = null, run_at = now()
            where id = $1 and locked_by = $2 and status = 'running'
            """, cancellation, id, worker) == 1;

    /// <summary>
    /// Renews this worker's hold on the jobs it is running and returns the ones it still holds.
    /// Any that are missing were taken away, and the worker must stop working on them.
    /// </summary>
    public async Task<IReadOnlySet<long>> RenewAsync(string worker, IReadOnlyCollection<long> ids, CancellationToken cancellation = default)
    {
        if (ids.Count == 0) return new HashSet<long>();
        await using var command = _database.CreateCommand($"""
            update {_schema}.jobs set locked_until = now() + $3
            where id = any($1) and locked_by = $2 and status = 'running'
            returning id
            """);
        command.Parameters.AddWithValue(ids.ToArray());
        command.Parameters.AddWithValue(worker);
        command.Parameters.AddWithValue(Options.Lease);
        var held = new HashSet<long>();
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation)) held.Add(reader.GetInt64(0));
        return held;
    }

    /// <summary>
    /// Finds jobs whose worker stopped renewing them, which means it died, and puts them back in
    /// line. One that had already used its last try is given up on instead.
    /// </summary>
    public Task<int> RecoverAbandonedAsync(CancellationToken cancellation = default) =>
        Execute($"""
            update {_schema}.jobs
            set status = case when attempts >= max_attempts then 'dead' else 'pending' end,
                finished_at = case when attempts >= max_attempts then now() end,
                run_at = now(), locked_by = null, locked_until = null,
                last_error = 'The worker running this job stopped responding.'
            where status = 'running' and locked_until < now()
            """, cancellation);

    /// <summary>
    /// Clears out old finished jobs. A workflow goes all at once or not at all: its finished steps
    /// are kept for as long as any step is unfinished, so its history never has holes in it.
    /// </summary>
    public async Task<int> PurgeFinishedAsync(CancellationToken cancellation = default)
    {
        var jobs = await Execute($"delete from {_schema}.jobs where workflow_id is null and status in ('succeeded', 'cancelled') and finished_at < now() - $1", cancellation, Options.KeepFinishedFor);
        var workflows = await Execute($"""
            delete from {_schema}.workflows flow
            where flow.created_at < now() - $1 and not exists (
                select 1 from {_schema}.jobs step
                where step.workflow_id = flow.id and (step.status not in ('succeeded', 'cancelled') or step.finished_at >= now() - $1))
            """, cancellation, Options.KeepFinishedFor);
        return jobs + workflows;
    }

    public async Task<Job?> GetAsync(long id, CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"select {Columns} from {_schema}.jobs where id = $1");
        command.Parameters.AddWithValue(id);
        return (await ReadJobs(command, cancellation)).FirstOrDefault();
    }

    /// <summary>Newest first. Pass the last id of one page as <paramref name="before"/> to get the next.</summary>
    public async Task<IReadOnlyList<Job>> ListAsync(JobStatus? status = null, string? queue = null, string? type = null, long? before = null, int limit = 50, CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"""
            select {Columns} from {_schema}.jobs
            where ($1::text is null or status = $1) and ($2::text is null or queue = $2) and ($3::text is null or type = $3) and ($4::bigint is null or id < $4)
            order by id desc limit $5
            """);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)status?.ToString().ToLowerInvariant() ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)queue ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)type ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)before ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Bigint });
        command.Parameters.AddWithValue(Math.Clamp(limit, 1, 500));
        return await ReadJobs(command, cancellation);
    }

    /// <summary>
    /// Stops a job that has not started. A running job cannot be cancelled from here: its worker owns
    /// it. Nor can one step of a workflow, because the steps after it would wait for ever: cancel the
    /// workflow instead.
    /// </summary>
    public async Task<bool> CancelAsync(long id, CancellationToken cancellation = default) =>
        await Execute($"update {_schema}.jobs set status = 'cancelled', finished_at = now() where id = $1 and status = 'pending' and workflow_id is null", cancellation, id) == 1;

    /// <summary>Gives a dead or cancelled job a fresh set of tries, starting now.</summary>
    public async Task<bool> RetryAsync(long id, CancellationToken cancellation = default)
    {
        try
        {
            return await Execute($"""
                with revived as (
                    update {_schema}.jobs set status = 'pending', attempts = 0, run_at = now(), finished_at = null, last_error = null
                    where id = $1 and (status = 'dead' or (status = 'cancelled' and workflow_id is null))
                    returning queue
                )
                select pg_notify('{Channel}', queue) from revived
                """, cancellation, id, scalarRows: true) == 1;
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.UniqueViolation)
        {
            throw new InvalidOperationException("Another job with the same unique key is already waiting or running.");
        }
    }

    /// <summary>Removes a job that is not running. A step of a workflow goes only when its whole workflow is deleted.</summary>
    public async Task<bool> DeleteAsync(long id, CancellationToken cancellation = default) =>
        await Execute($"delete from {_schema}.jobs where id = $1 and status <> 'running' and workflow_id is null", cancellation, id) == 1;

    public async Task<IReadOnlyList<QueueStats>> StatsAsync(CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"""
            select queue,
                   count(*) filter (where status = 'pending' and run_at <= now() and attempts = 0),
                   count(*) filter (where status = 'pending' and run_at > now() and attempts = 0),
                   count(*) filter (where status = 'pending' and attempts > 0),
                   count(*) filter (where status = 'running'),
                   count(*) filter (where status = 'dead'),
                   count(*) filter (where status = 'succeeded' and finished_at > now() - interval '1 hour'),
                   extract(epoch from now() - min(run_at) filter (where status = 'pending' and run_at <= now())),
                   count(*) filter (where status = 'blocked')
            from {_schema}.jobs group by queue order by queue
            """);
        var stats = new List<QueueStats>();
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation))
        {
            stats.Add(new QueueStats(reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : Convert.ToDouble(reader.GetValue(7)), reader.GetInt64(8)));
        }
        return stats;
    }

    /// <summary>How many jobs finished in each of the last <paramref name="minutes"/> minutes, oldest first.</summary>
    public async Task<IReadOnlyList<long>> ThroughputAsync(int minutes = 30, CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"""
            select count(job.id)
            from generate_series(date_trunc('minute', now()) - make_interval(mins => $1 - 1), date_trunc('minute', now()), interval '1 minute') as minute
            left join {_schema}.jobs job on job.status = 'succeeded' and job.finished_at >= minute and job.finished_at < minute + interval '1 minute'
            group by minute order by minute
            """);
        command.Parameters.AddWithValue(minutes);
        var counts = new List<long>();
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation)) counts.Add(reader.GetInt64(0));
        return counts;
    }

    private static string Qualified(string alias) => string.Join(", ", Columns.Split(", ").Select(column => $"{alias}.{column}"));

    private static async Task<IReadOnlyList<Job>> ReadJobs(NpgsqlCommand command, CancellationToken cancellation)
    {
        var jobs = new List<Job>();
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation))
        {
            using var payload = JsonDocument.Parse(reader.GetString(3));
            jobs.Add(new Job(
                reader.GetInt64(0), reader.GetString(1), reader.GetString(2), payload.RootElement.Clone(),
                Enum.Parse<JobStatus>(reader.GetString(4), ignoreCase: true), reader.GetInt32(5), reader.GetFieldValue<DateTimeOffset>(6),
                reader.GetInt32(7), reader.GetInt32(8),
                reader.IsDBNull(9) ? null : reader.GetString(9), reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : reader.GetFieldValue<DateTimeOffset>(11), reader.IsDBNull(12) ? null : reader.GetString(12),
                reader.GetFieldValue<DateTimeOffset>(13),
                reader.IsDBNull(14) ? null : reader.GetFieldValue<DateTimeOffset>(14), reader.IsDBNull(15) ? null : reader.GetFieldValue<DateTimeOffset>(15),
                reader.IsDBNull(16) ? null : reader.GetInt64(16), reader.IsDBNull(17) ? null : reader.GetString(17), reader.GetInt32(18)));
        }
        return jobs;
    }

    internal string SchemaName => _schema;

    internal async Task<int> Execute(string sql, CancellationToken cancellation, params object[] parameters) => await Execute(sql, cancellation, scalarRows: false, parameters);

    private async Task<int> Execute(string sql, CancellationToken cancellation, object first, bool scalarRows) => await Execute(sql, cancellation, scalarRows, first);

    private async Task<int> Execute(string sql, CancellationToken cancellation, bool scalarRows, params object[] parameters)
    {
        await using var command = _database.CreateCommand(sql);
        foreach (var parameter in parameters) command.Parameters.AddWithValue(parameter);
        if (!scalarRows) return await command.ExecuteNonQueryAsync(cancellation);

        // A "select" that wraps a change reports rows by returning them, not by a count.
        var rows = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation)) rows++;
        return rows;
    }

    private static async Task Execute(NpgsqlConnection connection, string sql, CancellationToken cancellation)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(cancellation);
    }

    public async ValueTask DisposeAsync()
    {
        if (_ownsDatabase) await _database.DisposeAsync();
    }
}

/// <param name="Ready">Could run right now.</param>
/// <param name="Scheduled">Set to run later.</param>
/// <param name="Retrying">Failed at least once and waiting for another try.</param>
/// <param name="OldestWaitSeconds">How long the longest-waiting ready job has been waiting. A number that keeps growing means the workers cannot keep up.</param>
/// <param name="Blocked">Steps of workflows that are waiting for earlier steps.</param>
public sealed record QueueStats(string Queue, long Ready, long Scheduled, long Retrying, long Running, long Dead, long DoneLastHour, double OldestWaitSeconds, long Blocked = 0);
