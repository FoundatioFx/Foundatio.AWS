using System;
using System.Collections.Generic;
using Microsoft.Extensions.Logging;

namespace Foundatio.AWS.Utility;

internal static class TraceAttributes
{
    private static readonly string[] _dropOrder = ["baggage", "tracestate", "traceparent"];

    /// <summary>
    /// Removes trace context properties, least important first, until the message fits in the attribute limit.
    /// SQS and SNS allow a fixed number of message attributes, and the caller's own properties keep priority over
    /// trace context, which is best effort.
    /// </summary>
    /// <param name="properties">The writable properties of the message being sent.</param>
    /// <param name="reservedAttributeCount">The number of attributes sent in addition to the properties.</param>
    /// <param name="limit">The maximum number of attributes per message.</param>
    /// <param name="logger">The logger for the debug message written when attributes are dropped.</param>
    public static void Fit(IDictionary<string, string> properties, int reservedAttributeCount, int limit, ILogger logger)
    {
        if (reservedAttributeCount + properties.Count <= limit)
            return;

        int dropped = 0;
        foreach (string name in _dropOrder)
        {
            if (reservedAttributeCount + properties.Count <= limit)
                break;

            if (Remove(properties, name))
                dropped++;
        }

        if (dropped > 0)
            logger.LogDebug("Dropped {DroppedCount} trace context attributes because the message has {Count} attributes and the limit is {Limit}", dropped, reservedAttributeCount + properties.Count, limit);
    }

    private static bool Remove(IDictionary<string, string> properties, string name)
    {
        string? key = null;
        foreach (string candidate in properties.Keys)
        {
            if (String.Equals(candidate, name, StringComparison.OrdinalIgnoreCase))
            {
                key = candidate;
                break;
            }
        }

        return key is not null && properties.Remove(key);
    }
}
