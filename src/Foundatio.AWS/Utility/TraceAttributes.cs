using System;
using System.Collections.Generic;
using Microsoft.Extensions.Logging;

namespace Foundatio.AWS.Utility;

internal static class TraceAttributes
{
    private static readonly string[] _dropOrder = ["baggage", "tracestate", "traceparent"];

    /// <summary>
    /// Removes trace context attributes, least important first, from a message that is over the attribute limit.
    /// SQS and SNS allow a fixed number of message attributes, and the caller's own attributes keep priority over
    /// trace context, which is best effort.
    /// </summary>
    /// <param name="attributes">The writable attributes of the message being sent.</param>
    /// <param name="excess">The number of attributes the message has over the limit.</param>
    /// <param name="logger">The logger for the debug message written when attributes are dropped.</param>
    /// <returns>The number of attributes removed, which is less than <paramref name="excess"/> when the message still doesn't fit.</returns>
    public static int Trim<TValue>(IDictionary<string, TValue> attributes, int excess, ILogger logger)
    {
        int dropped = 0;
        foreach (string name in _dropOrder)
        {
            while (dropped < excess && Remove(attributes, name))
                dropped++;
        }

        if (dropped > 0)
            logger.LogDebug("Dropped {DroppedCount} trace context attributes because the message was {ExcessCount} over the attribute limit", dropped, excess);

        return dropped;
    }

    /// <summary>
    /// Attribute names are case-sensitive, so the map may hold the same trace context name in more than one casing.
    /// </summary>
    private static bool Remove<TValue>(IDictionary<string, TValue> attributes, string name)
    {
        foreach (string key in attributes.Keys)
        {
            if (String.Equals(key, name, StringComparison.OrdinalIgnoreCase))
                return attributes.Remove(key);
        }

        return false;
    }
}
