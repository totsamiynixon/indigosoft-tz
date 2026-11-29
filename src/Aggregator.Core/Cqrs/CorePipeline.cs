using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Core.Cqrs;

public static class CorePipeline
{
    /// <summary>Registers Tracing → Logging → UnitOfWork (outermost first) on a MediatR configuration.</summary>
    public static MediatRServiceConfiguration AddAggregatorBehaviors(this MediatRServiceConfiguration cfg, bool transactional = true)
    {
        cfg.AddOpenBehavior(typeof(TracingBehavior<,>));
        cfg.AddOpenBehavior(typeof(LoggingBehavior<,>));
        if (transactional)
        {
            cfg.AddOpenBehavior(typeof(UnitOfWorkBehavior<,>));
        }
        return cfg;
    }
}
