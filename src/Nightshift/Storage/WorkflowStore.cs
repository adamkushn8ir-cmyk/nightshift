using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace Nightshift.Storage;

/// <summary>
/// Workflows: jobs that wait for other jobs. As with <see cref="JobStore"/>, each change is one
/// statement, so a workflow is either wholly there or not there at all.
/// </summary>
public sealed class WorkflowStore(JobStore store)
{
    private readonly NpgsqlDataSource _database = store.Database;
    private readonly string _schema = store.SchemaName;

    /// <summary>
    /// The status of a workflow is never stored. It is read off its steps each time, so it cannot
    /// disagree with them.
    /// </summary>
    private const string Status = """
        case when count(*) filter (where step.status = 'dead') > 0 then 'failed'
             when count(*) filter (where step.status = 'cancelled') > 0 then 'cancelled'
             when count(*) filter (where step.status <> 'succeeded') = 0 then 'succeeded'
             when count(*) filter (where step.status in ('running', 'succeeded') or step.attempts > 0) > 0 then 'running'
             else 'waiting' end
        """;

    /// <summary>
    /// Adds every step and every "comes after" in a single statement. Steps that wait for nothing
    /// can be taken by a worker straight away; the rest are held back until what they wait for is done.
    /// </summary>
    public async Task<StartedWorkflow> StartAsync(WorkflowDefinition workflow, CancellationToken cancellation = default)
    {
        workflow.Validate();
        var steps = workflow.Steps;
        var links = steps.SelectMany(step => step.After.Select(earlier => (Step: step.Name, After: earlier))).ToArray();

        await using var command = _database.CreateCommand($"""
            with flow as (
                insert into {_schema}.workflows (name) values ($1) returning id
            ),
            added as (
                insert into {_schema}.jobs (queue, type, payload, max_attempts, priority, workflow_id, step, waiting_on, status)
                select given.queue, given.type, given.payload, given.max_attempts, given.priority, flow.id, given.step, given.waiting_on,
                       case when given.waiting_on > 0 then 'blocked' else 'pending' end
                from unnest($2::text[], $3::text[], $4::jsonb[], $5::text[], $6::int[], $7::int[], $8::int[])
                     as given (step, type, payload, queue, max_attempts, priority, waiting_on), flow
                returning id, step, queue, status
            ),
            linked as (
                insert into {_schema}.job_dependencies (job_id, depends_on)
                select later.id, earlier.id
                from unnest($9::text[], $10::text[]) as link (step, after)
                join added later on later.step = link.step
                join added earlier on earlier.step = link.after
            )
            select (select id from flow), added.id, added.step,
                   case when added.status = 'pending' then pg_notify('{JobStore.Channel}', added.queue) end
            from added
            """);
        command.Parameters.AddWithValue(workflow.Name);
        command.Parameters.AddWithValue(steps.Select(step => step.Name).ToArray());
        command.Parameters.AddWithValue(steps.Select(step => step.Type).ToArray());
        command.Parameters.Add(new NpgsqlParameter { Value = steps.Select(step => step.Payload.GetRawText()).ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Jsonb });
        command.Parameters.AddWithValue(steps.Select(step => step.Queue).ToArray());
        command.Parameters.AddWithValue(steps.Select(step => step.MaxAttempts).ToArray());
        command.Parameters.AddWithValue(steps.Select(step => step.Priority).ToArray());
        command.Parameters.AddWithValue(steps.Select(step => step.After.Count).ToArray());
        command.Parameters.AddWithValue(links.Select(link => link.Step).ToArray());
        command.Parameters.AddWithValue(links.Select(link => link.After).ToArray());

        long id = 0;
        var jobs = new Dictionary<string, long>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation))
        {
            id = reader.GetInt64(0);
            jobs[reader.GetString(2)] = reader.GetInt64(1);
        }
        return new StartedWorkflow(id, jobs);
    }

    public async Task<Workflow?> GetAsync(long id, CancellationToken cancellation = default) =>
        (await ReadAsync("flow.id = $1", id, cancellation)).FirstOrDefault();

    /// <summary>The newest workflows with every step of each, newest first. For drawing them.</summary>
    public Task<IReadOnlyList<Workflow>> ListWithStepsAsync(int limit = 20, CancellationToken cancellation = default) =>
        ReadAsync($"flow.id in (select id from {_schema}.workflows order by id desc limit $1)", Math.Clamp(limit, 1, 100), cancellation);

    private async Task<IReadOnlyList<Workflow>> ReadAsync(string where, object parameter, CancellationToken cancellation)
    {
        await using var command = _database.CreateCommand($"""
            select flow.id, flow.name, flow.created_at,
                   (select {Status} from {_schema}.jobs step where step.workflow_id = flow.id),
                   step.step, step.id, step.type, step.queue, step.status, step.attempts, step.max_attempts, step.last_error, step.started_at, step.finished_at,
                   array(select earlier.step from {_schema}.job_dependencies link
                         join {_schema}.jobs earlier on earlier.id = link.depends_on
                         where link.job_id = step.id order by earlier.id)
            from {_schema}.workflows flow
            join {_schema}.jobs step on step.workflow_id = flow.id
            where {where}
            order by flow.id desc, step.id
            """);
        command.Parameters.AddWithValue(parameter);

        var workflows = new List<Workflow>();
        List<WorkflowStepState> steps = [];
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation))
        {
            var id = reader.GetInt64(0);
            if (workflows.Count == 0 || workflows[^1].Id != id)
            {
                steps = [];
                workflows.Add(new Workflow(id, reader.GetString(1), Enum.Parse<WorkflowStatus>(reader.GetString(3), ignoreCase: true), reader.GetFieldValue<DateTimeOffset>(2), steps));
            }
            steps.Add(new WorkflowStepState(
                reader.GetString(4), reader.GetInt64(5), reader.GetString(6), reader.GetString(7),
                Enum.Parse<JobStatus>(reader.GetString(8), ignoreCase: true), reader.GetFieldValue<string[]>(14),
                reader.GetInt32(9), reader.GetInt32(10), reader.IsDBNull(11) ? null : reader.GetString(11),
                reader.IsDBNull(12) ? null : reader.GetFieldValue<DateTimeOffset>(12), reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13)));
        }
        return workflows;
    }

    /// <summary>Newest first. Pass the last id of one page as <paramref name="before"/> to get the next.</summary>
    public async Task<IReadOnlyList<WorkflowSummary>> ListAsync(long? before = null, int limit = 50, CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"""
            select flow.id, flow.name, flow.created_at, {Status}, count(*), count(*) filter (where step.status = 'succeeded')
            from {_schema}.workflows flow
            join {_schema}.jobs step on step.workflow_id = flow.id
            where $1::bigint is null or flow.id < $1
            group by flow.id
            order by flow.id desc limit $2
            """);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)before ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Bigint });
        command.Parameters.AddWithValue(Math.Clamp(limit, 1, 500));

        var workflows = new List<WorkflowSummary>();
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation))
        {
            workflows.Add(new WorkflowSummary(reader.GetInt64(0), reader.GetString(1), Enum.Parse<WorkflowStatus>(reader.GetString(3), ignoreCase: true),
                reader.GetFieldValue<DateTimeOffset>(2), (int)reader.GetInt64(4), (int)reader.GetInt64(5)));
        }
        return workflows;
    }

    /// <summary>
    /// Stops every step that has not started. A step that is running is left to finish, and nothing
    /// that was waiting for it will start. Returns how many steps were stopped.
    /// </summary>
    public Task<int> CancelAsync(long id, CancellationToken cancellation = default) =>
        store.Execute($"""
            update {_schema}.jobs set status = 'cancelled', finished_at = now()
            where workflow_id = $1 and status in ('pending', 'blocked')
            """, cancellation, id);

    /// <summary>
    /// Picks a workflow up from where it stopped. Steps that failed or were cancelled get a fresh set
    /// of tries. Each one starts at once if everything before it has succeeded, and waits if not.
    /// Returns how many steps were revived.
    /// </summary>
    public async Task<int> RetryAsync(long id, CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"""
            with unfinished as (
                select link.job_id, count(*) as earlier
                from {_schema}.job_dependencies link
                join {_schema}.jobs job on job.id = link.depends_on
                where job.workflow_id = $1 and job.status <> 'succeeded'
                group by link.job_id
            ),
            revived as (
                update {_schema}.jobs step
                set status = case when coalesce(unfinished.earlier, 0) > 0 then 'blocked' else 'pending' end,
                    waiting_on = coalesce(unfinished.earlier, 0),
                    attempts = 0, run_at = now(), finished_at = null, last_error = null
                from {_schema}.jobs same
                left join unfinished on unfinished.job_id = same.id
                where step.id = same.id and step.workflow_id = $1 and step.status in ('dead', 'cancelled')
                returning step.queue, step.status
            )
            select (select count(*) from revived), (select count(pg_notify('{JobStore.Channel}', queue)) from revived where status = 'pending')
            """);
        command.Parameters.AddWithValue(id);
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        return await reader.ReadAsync(cancellation) ? (int)reader.GetInt64(0) : 0;
    }

    /// <summary>Removes a workflow and all its steps. Refused while any step is running.</summary>
    public async Task<bool> DeleteAsync(long id, CancellationToken cancellation = default) =>
        await store.Execute($"""
            delete from {_schema}.workflows flow
            where flow.id = $1 and not exists (select 1 from {_schema}.jobs step where step.workflow_id = flow.id and step.status = 'running')
            """, cancellation, id) == 1;

    public async Task<bool> ExistsAsync(long id, CancellationToken cancellation = default)
    {
        await using var command = _database.CreateCommand($"select 1 from {_schema}.workflows where id = $1");
        command.Parameters.AddWithValue(id);
        return await command.ExecuteScalarAsync(cancellation) is not null;
    }
}
