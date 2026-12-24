using Microsoft.Extensions.DependencyInjection;

namespace Nightshift.Workers;

/// <summary>What a handler is told about the job it is running.</summary>
public sealed record JobContext(Job Job)
{
    /// <summary>1 on the first try.</summary>
    public int Attempt => Job.Attempts;
    public bool IsLastAttempt => Job.Attempts >= Job.MaxAttempts;
}

/// <summary>
/// Does the work for one type of job. Finishing normally means the job succeeded. Throwing means
/// this try failed and the job will be tried again later, unless the exception is a
/// <see cref="JobFailedForGoodException"/> or the tries have run out.
///
/// A job can run more than once (a worker can die after doing the work but before saying so), so
/// a handler should be safe to repeat.
/// </summary>
public interface IJobHandler<in TPayload>
{
    Task HandleAsync(TPayload payload, JobContext context, CancellationToken cancellation);
}

/// <summary>Knows which handler runs which type of job.</summary>
public sealed class HandlerRegistry
{
    private readonly Dictionary<string, Func<IServiceProvider, Job, CancellationToken, Task>> _handlers = new(StringComparer.Ordinal);

    public IReadOnlyCollection<string> Types => _handlers.Keys;

    public void Add<TPayload, THandler>(string type) where THandler : class, IJobHandler<TPayload> =>
        Add(type, (services, job, cancellation) => services.GetRequiredService<THandler>().HandleAsync(job.PayloadAs<TPayload>(), new JobContext(job), cancellation));

    public void Add<TPayload>(string type, Func<TPayload, JobContext, CancellationToken, Task> handler) =>
        Add(type, (_, job, cancellation) => handler(job.PayloadAs<TPayload>(), new JobContext(job), cancellation));

    private void Add(string type, Func<IServiceProvider, Job, CancellationToken, Task> handler)
    {
        if (!_handlers.TryAdd(type, handler)) throw new InvalidOperationException($"Two handlers are registered for job type '{type}'.");
    }

    internal Func<IServiceProvider, Job, CancellationToken, Task>? Find(string type) => _handlers.GetValueOrDefault(type);
}
