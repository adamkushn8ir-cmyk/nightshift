using System.Text.RegularExpressions;

namespace Nightshift;

public sealed partial class NightshiftOptions
{
    public string ConnectionString { get; set; } = "";

    /// <summary>The database schema the tables live in. Created if it is not there.</summary>
    public string Schema { get; set; } = "nightshift";

    /// <summary>The queues this process works. A process that only adds jobs can leave it empty.</summary>
    public string[] Queues { get; set; } = ["default"];

    /// <summary>How many jobs this process runs at once.</summary>
    public int Concurrency { get; set; } = 8;

    /// <summary>
    /// How long a job is this worker's before another may take it. The worker keeps renewing it while
    /// it is alive, so this is really how long a crashed worker's jobs wait before being picked up.
    /// </summary>
    public TimeSpan Lease { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>How often to look for work when nothing has announced any. New jobs announce themselves, so this mostly matters for delayed ones.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>A job running longer than this is cancelled and counted as a failed try.</summary>
    public TimeSpan JobTimeout { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>On shutdown, how long running jobs are given to finish before they are handed back.</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>The wait before a second try. Each later try waits twice as long, up to <see cref="MaximumRetryDelay"/>.</summary>
    public TimeSpan FirstRetryDelay { get; set; } = TimeSpan.FromSeconds(5);
    public TimeSpan MaximumRetryDelay { get; set; } = TimeSpan.FromHours(1);

    /// <summary>Finished jobs older than this are deleted. Dead ones are kept until someone deals with them.</summary>
    public TimeSpan KeepFinishedFor { get; set; } = TimeSpan.FromDays(7);

    [GeneratedRegex("^[a-z_][a-z0-9_]{0,62}$")]
    private static partial Regex SafeName();

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(ConnectionString)) throw new InvalidOperationException("Nightshift needs a PostgreSQL connection string.");
        // The schema name goes into SQL as written, so it is held to plain identifiers.
        if (!SafeName().IsMatch(Schema)) throw new InvalidOperationException("The schema name must be lower-case letters, digits and underscores, starting with a letter.");
        if (Concurrency < 1) throw new InvalidOperationException("Concurrency must be at least 1.");
        if (Lease < TimeSpan.FromSeconds(1)) throw new InvalidOperationException("The lease must be at least a second.");
        if (PollInterval <= TimeSpan.Zero || JobTimeout <= TimeSpan.Zero) throw new InvalidOperationException("Intervals must be positive.");
    }

    /// <summary>How long to wait before try number <paramref name="attempt"/> + 1, given that many have failed.</summary>
    public TimeSpan RetryDelay(int attempt)
    {
        var seconds = FirstRetryDelay.TotalSeconds * Math.Pow(2, Math.Max(0, attempt - 1));
        return TimeSpan.FromSeconds(Math.Min(seconds, MaximumRetryDelay.TotalSeconds));
    }
}
