using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Nightshift.Scheduling;
using Nightshift.Storage;
using Nightshift.Workers;

namespace Nightshift;

/// <summary>The handful of calls most code needs: add a job, and that is all.</summary>
public sealed class JobClient(JobStore store)
{
    public Task<EnqueueResult> EnqueueAsync<TPayload>(string type, TPayload payload, EnqueueOptions? options = null, CancellationToken cancellation = default) =>
        store.EnqueueAsync(type, JsonSerializer.SerializeToElement(payload, JobJson.Options), options, cancellation);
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
        services.AddSingleton<JobClient>();
        services.AddSingleton<Worker>();
        services.AddHostedService(provider => provider.GetRequiredService<Worker>());
        return new NightshiftBuilder(services, registry);
    }
}
