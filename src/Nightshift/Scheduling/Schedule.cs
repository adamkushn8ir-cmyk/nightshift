using System.Text.Json;
using Nightshift.Storage;
using Npgsql;
using NpgsqlTypes;

namespace Nightshift.Scheduling;

/// <summary>A job that is added again and again, on the times a cron expression describes.</summary>
public sealed record Schedule(
    string Name,
    string Cron,
    string TimeZone,
    string Queue,
    string Type,
    JsonElement Payload,
    int MaxAttempts,
    bool Enabled,
    DateTimeOffset NextRunAt,
    DateTimeOffset? LastEnqueuedAt);

public sealed record ScheduleDefinition(string Name, string Cron, string Type, JsonElement Payload, string Queue = "default", string TimeZone = "UTC", int MaxAttempts = 5, bool Enabled = true);

public sealed class ScheduleStore(JobStore jobs)
{
    private const string Columns = "name, cron, time_zone, queue, type, payload, max_attempts, enabled, next_run_at, last_enqueued_at";

    private string Table => $"{jobs.Options.Schema}.schedules";

    /// <summary>Adds a schedule, or changes the one with this name. Its next run is worked out from now.</summary>
    public async Task<Schedule> SaveAsync(ScheduleDefinition definition, CancellationToken cancellation = default)
    {
        if (string.IsNullOrWhiteSpace(definition.Name) || definition.Name.Length > 200) throw new ArgumentException("A schedule needs a name of up to 200 characters.");
        if (string.IsNullOrWhiteSpace(definition.Type)) throw new ArgumentException("A schedule needs a job type.");
        if (definition.MaxAttempts < 1) throw new ArgumentException("A job needs at least one attempt.");
        if (!CronExpression.TryParse(definition.Cron, out var cron, out var error)) throw new ArgumentException(error);
        var zone = Zone(definition.TimeZone);
        var next = cron!.Next(await NowAsync(cancellation), zone) ?? throw new ArgumentException($"'{definition.Cron}' never comes round.");

        await using var command = jobs.Database.CreateCommand($"""
            insert into {Table} (name, cron, time_zone, queue, type, payload, max_attempts, enabled, next_run_at)
            values ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            on conflict (name) do update set cron = excluded.cron, time_zone = excluded.time_zone, queue = excluded.queue, type = excluded.type,
                payload = excluded.payload, max_attempts = excluded.max_attempts, enabled = excluded.enabled, next_run_at = excluded.next_run_at
            returning {Columns}
            """);
        command.Parameters.AddWithValue(definition.Name);
        command.Parameters.AddWithValue(cron.Text);
        command.Parameters.AddWithValue(zone.Id);
        command.Parameters.AddWithValue(definition.Queue);
        command.Parameters.AddWithValue(definition.Type);
        command.Parameters.Add(new NpgsqlParameter { Value = definition.Payload.GetRawText(), NpgsqlDbType = NpgsqlDbType.Jsonb });
        command.Parameters.AddWithValue(definition.MaxAttempts);
        command.Parameters.AddWithValue(definition.Enabled);
        command.Parameters.AddWithValue(next);
        return (await Read(command, cancellation)).Single();
    }

    public async Task<IReadOnlyList<Schedule>> ListAsync(CancellationToken cancellation = default)
    {
        await using var command = jobs.Database.CreateCommand($"select {Columns} from {Table} order by name");
        return await Read(command, cancellation);
    }

    public async Task<bool> DeleteAsync(string name, CancellationToken cancellation = default) =>
        await jobs.Execute($"delete from {Table} where name = $1", cancellation, name) == 1;

    public async Task<bool> SetEnabledAsync(string name, bool enabled, CancellationToken cancellation = default) =>
        await jobs.Execute($"update {Table} set enabled = $2 where name = $1", cancellation, name, enabled) == 1;

    /// <summary>Adds the schedule's job once, right now, without moving its next run.</summary>
    public async Task<EnqueueResult?> RunNowAsync(string name, CancellationToken cancellation = default)
    {
        var schedule = (await ListAsync(cancellation)).FirstOrDefault(item => item.Name == name);
        return schedule is null ? null : await jobs.EnqueueAsync(schedule.Type, schedule.Payload, new EnqueueOptions { Queue = schedule.Queue, MaxAttempts = schedule.MaxAttempts }, cancellation);
    }

    /// <summary>
    /// Adds a job for every schedule that has come due, and moves each on to its next time.
    ///
    /// Several processes can call this at once. Each due schedule's row is locked while it is
    /// handled and other callers skip it, and the job's unique key names the exact time it was due,
    /// so one due time can never produce two jobs.
    /// </summary>
    public async Task<int> EnqueueDueAsync(CancellationToken cancellation = default)
    {
        await using var connection = await jobs.Database.OpenConnectionAsync(cancellation);
        await using var transaction = await connection.BeginTransactionAsync(cancellation);

        List<Schedule> due;
        DateTimeOffset now;
        await using (var command = new NpgsqlCommand($"select {Columns}, now() from {Table} where enabled and next_run_at <= now() order by next_run_at for update skip locked", connection, transaction))
        await using (var reader = await command.ExecuteReaderAsync(cancellation))
        {
            due = [];
            now = default;
            while (await reader.ReadAsync(cancellation))
            {
                due.Add(Map(reader));
                now = reader.GetFieldValue<DateTimeOffset>(10);
            }
        }

        foreach (var schedule in due)
        {
            await using (var add = new NpgsqlCommand($"""
                with added as (
                    insert into {jobs.Options.Schema}.jobs (queue, type, payload, max_attempts, unique_key)
                    values ($1, $2, $3, $4, $5)
                    on conflict (unique_key) where unique_key is not null and status in ('pending', 'running') do nothing
                    returning queue
                )
                select pg_notify('{JobStore.Channel}', queue) from added
                """, connection, transaction))
            {
                add.Parameters.AddWithValue(schedule.Queue);
                add.Parameters.AddWithValue(schedule.Type);
                add.Parameters.Add(new NpgsqlParameter { Value = schedule.Payload.GetRawText(), NpgsqlDbType = NpgsqlDbType.Jsonb });
                add.Parameters.AddWithValue(schedule.MaxAttempts);
                add.Parameters.AddWithValue($"schedule:{schedule.Name}:{schedule.NextRunAt.UtcDateTime:yyyy-MM-ddTHH:mm}");
                await add.ExecuteNonQueryAsync(cancellation);
            }

            // If the scheduler was down for a while, run once for the missed times, not once for each of them.
            var next = CronExpression.Parse(schedule.Cron).Next(now, Zone(schedule.TimeZone));
            await using var move = new NpgsqlCommand($"update {Table} set last_enqueued_at = now(), next_run_at = coalesce($2, 'infinity'), enabled = enabled and $2 is not null where name = $1", connection, transaction);
            move.Parameters.AddWithValue(schedule.Name);
            move.Parameters.Add(new NpgsqlParameter { Value = (object?)next ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.TimestampTz });
            await move.ExecuteNonQueryAsync(cancellation);
        }

        await transaction.CommitAsync(cancellation);
        return due.Count;
    }

    private async Task<DateTimeOffset> NowAsync(CancellationToken cancellation)
    {
        // The database's clock, so that every process agrees on what time it is.
        await using var command = jobs.Database.CreateCommand("select now()");
        return (DateTimeOffset)(DateTime)(await command.ExecuteScalarAsync(cancellation))!;
    }

    private static TimeZoneInfo Zone(string id)
    {
        try
        {
            return TimeZoneInfo.FindSystemTimeZoneById(id);
        }
        catch (Exception exception) when (exception is TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            throw new ArgumentException($"'{id}' is not a known time zone. Use a name like Europe/London.");
        }
    }

    private static async Task<IReadOnlyList<Schedule>> Read(NpgsqlCommand command, CancellationToken cancellation)
    {
        var schedules = new List<Schedule>();
        await using var reader = await command.ExecuteReaderAsync(cancellation);
        while (await reader.ReadAsync(cancellation)) schedules.Add(Map(reader));
        return schedules;
    }

    private static Schedule Map(NpgsqlDataReader reader)
    {
        using var payload = JsonDocument.Parse(reader.GetString(5));
        return new Schedule(
            reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3), reader.GetString(4), payload.RootElement.Clone(),
            reader.GetInt32(6), reader.GetBoolean(7), reader.GetFieldValue<DateTimeOffset>(8), reader.IsDBNull(9) ? null : reader.GetFieldValue<DateTimeOffset>(9));
    }
}
