using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Nightshift.Scheduling;
using Nightshift.Storage;
using Nightshift.Workers;

namespace Nightshift;

/// <summary>The handful of calls most code needs: add a job, or a set of jobs with an order to them.</summary>
public sealed class JobClient(JobStore store, WorkflowStore? workflows = null)
{
    private readonly WorkflowStore _workflows = workflows ?? new WorkflowStore(store);

    public Task<EnqueueResult> EnqueueAsync<TPayload>(string type, TPayload payload, EnqueueOptions? options = null, CancellationToken cancellation = default) =>
        store.EnqueueAsync(type, JsonSerializer.SerializeToElement(payload, JobJson.Options), options, cancellation);

    /// <summary>
    /// Starts a workflow: steps that each wait for the ones named in <see cref="WorkflowStepBuilder.After(WorkflowStepBuilder[])"/>.
    /// All of it is added together or none of it is.
    /// </summary>
    public Task<StartedWorkflow> StartWorkflowAsync(string name, Action<WorkflowBuilder> describe, CancellationToken cancellation = default)
    {
        var builder = new WorkflowBuilder();
        describe(builder);
        return _workflows.StartAsync(builder.Build(name), cancellation);
    }
}

public sealed class WorkflowBuilder
{
    private readonly List<WorkflowStepBuilder> _steps = [];

    /// <summary>Adds a step. It runs as soon as the workflow starts unless it is told to come <see cref="WorkflowStepBuilder.After(WorkflowStepBuilder[])"/> others.</summary>
    public WorkflowStepBuilder Step<TPayload>(string name, string type, TPayload payload, string queue = "default", int maxAttempts = 5)
    {
        var step = new WorkflowStepBuilder(name, type, JsonSerializer.SerializeToElement(payload, JobJson.Options), queue, maxAttempts);
        _steps.Add(step);
        return step;
    }

    internal WorkflowDefinition Build(string name) => new(name, [.. _steps.Select(step => step.Build())]);
}

public sealed class WorkflowStepBuilder
{
    private readonly List<string> _after = [];
    private readonly string _type;
    private readonly JsonElement _payload;
    private readonly string _queue;
    private readonly int _maxAttempts;

    internal WorkflowStepBuilder(string name, string type, JsonElement payload, string queue, int maxAttempts)
    {
        Name = name;
        _type = type;
        _payload = payload;
        _queue = queue;
        _maxAttempts = maxAttempts;
    }

    public string Name { get; }

    /// <summary>This step will not start until every one of these has succeeded.</summary>
    public WorkflowStepBuilder After(params WorkflowStepBuilder[] earlier)
    {
        _after.AddRange(earlier.Select(step => step.Name));
        return this;
    }

    internal WorkflowStep Build() => new(Name, _type, _payload, [.. _after], _queue, _maxAttempts);
}

public sealed class NightshiftBuilder(IServiceCollection services, HandlerRegistry registry)
{
    public IServiceCollection Services => services;

    /// <summary>Says which class runs jobs of this type. The class is created fresh for each job, with its own service scope.</summary>
    public NightshiftBuilder AddHandler<TPayload, THandler>(string type) where THandler : class, IJobHandler<TPayload>
    {
        services.TryAddScoped<THandler>();
        registry.Add<TPayload, THandler>(type);
        return this;
    }

    public NightshiftBuilder AddHandler<TPayload>(string type, Func<TPayload, JobContext, CancellationToken, Task> handler)
    {
        registry.Add(type, handler);
        return this;
    }

    /// <summary>Adds the built-in "http" job type, which calls a web address.</summary>
    public NightshiftBuilder AddHttpJobs(Action<HttpJobOptions>? configure = null)
    {
        var options = new HttpJobOptions();
        configure?.Invoke(options);
        services.AddSingleton(options);
        services.AddHttpClient(HttpJob.ClientName, client => client.Timeout = TimeSpan.FromSeconds(100));
        return AddHandler<HttpJob, HttpJobHandler>(HttpJob.Type);
    }
}

public static class NightshiftServiceExtensions
{
    /// <summary>Adds Nightshift, and a worker that runs in the background for as long as the app does.</summary>
    public static NightshiftBuilder AddNightshift(this IServiceCollection services, Action<NightshiftOptions> configure)
    {
        var options = new NightshiftOptions();
        configure(options);
        options.Validate();

        var registry = new HandlerRegistry();
        services.AddSingleton(options);
        services.AddSingleton(registry);
        services.AddSingleton(provider => new JobStore(provider.GetRequiredService<NightshiftOptions>()));
        services.AddSingleton<ScheduleStore>();
        services.AddSingleton<WorkflowStore>();
        services.AddSingleton<JobClient>();
        services.AddSingleton<Worker>();
        services.AddHostedService(provider => provider.GetRequiredService<Worker>());
        return new NightshiftBuilder(services, registry);
    }
}
