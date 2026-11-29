using System.Globalization;
using Simulator.Faults;

namespace Simulator.Streaming;

internal sealed class HandshakeGate(FaultState faults, ILogger<HandshakeGate> logger)
{
    /// <summary>Writes the refusal into the response and returns true when the request must not proceed.</summary>
    public bool Reject(HttpContext context)
    {
        if (faults.UnavailableStatus is { } status)
        {
            return Refuse(context, status);
        }

        if (faults.RetryAfterSeconds is { } retryAfter)
        {
            context.Response.Headers.RetryAfter = retryAfter.ToString(CultureInfo.InvariantCulture);
            return Refuse(context, StatusCodes.Status429TooManyRequests);
        }

        return false;
    }

    private bool Refuse(HttpContext context, int status)
    {
        context.Response.StatusCode = status;
        logger.HandshakeRefused(context.Request.Path, status);
        return true;
    }
}
