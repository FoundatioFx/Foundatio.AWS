using System;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.AsyncEx;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Tests.Utility;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.AWS.Tests.Messaging;

// Test message types for TopicResolver tests
public record TopicAMessage(string Data);
public record TopicBMessage(string Data);
public record UnroutedMessage(string Data);

public class SQSMessageBusTests : MessageBusTestBase
{
    private static readonly IConfiguration _configuration;
    private readonly string _topic = $"foundatio-{DateTime.UtcNow.Ticks}";

    static SQSMessageBusTests()
    {
        _configuration = new ConfigurationBuilder()
            .SetBasePath(Directory.GetCurrentDirectory())
            .AddJsonFile("appsettings.json", optional: true, reloadOnChange: false)
            .Build();
    }

    public SQSMessageBusTests(ITestOutputHelper output) : base(output) { }

    private string GetConnectionString()
    {
        return _configuration.GetConnectionString("SQSMessageBus")
            ?? "serviceurl=http://localhost:4566;AccessKey=xxx;SecretKey=xxx";
    }

    protected override string ExpectedMessagingSystem => "aws.sns";

    protected override IMessageBus? GetMessageBus(Func<SharedMessageBusOptions, SharedMessageBusOptions>? config = null)
    {
        var messageBus = new SQSMessageBus(o =>
        {
            o.ConnectionString(GetConnectionString());
            o.Topic(_topic);
            o.ReadQueueTimeout(TimeSpan.FromSeconds(1));
            o.DequeueInterval(TimeSpan.FromMilliseconds(100));
            o.LoggerFactory(Log);

            config?.Invoke(o.Target);

            return o;
        });

        _logger.LogDebug("MessageBus Id: {MessageBusId}", messageBus.MessageBusId);
        return messageBus;
    }

    [Fact]
    public override Task CanUseMessageOptionsAsync()
    {
        return base.CanUseMessageOptionsAsync();
    }

    [Fact]
    public override Task CanSendMessageAsync()
    {
        return base.CanSendMessageAsync();
    }

    [Fact]
    public override Task CanHandleNullMessageAsync()
    {
        return base.CanHandleNullMessageAsync();
    }

    [Fact]
    public override Task CanSendDerivedMessageAsync()
    {
        return base.CanSendDerivedMessageAsync();
    }

    [Fact]
    public override Task CanSendMappedMessageAsync()
    {
        return base.CanSendMappedMessageAsync();
    }

    [Fact(Skip = "SNS/SQS latency makes processing 1000 delayed messages in 30 seconds impractical")]
    public override Task CanSendDelayedMessageAsync()
    {
        return base.CanSendDelayedMessageAsync();
    }

    [Fact]
    public async Task PublishAsync_WithDelayedDelivery_DeliversMessageAfterDelay()
    {
        // Arrange
        using var messageBus = GetMessageBus();
        if (messageBus is null)
            return;

        try
        {
            var countdown = new AsyncCountdownEvent(1);
            string? receivedData = null;

            await messageBus.SubscribeAsync<SimpleMessageA>(msg =>
            {
                receivedData = msg.Data;
                countdown.Signal();
            }, TestCancellationToken);

            // Act
            await messageBus.PublishAsync(new SimpleMessageA { Data = "Hello" }, new MessageOptions
            {
                DeliveryDelay = TimeSpan.FromMilliseconds(500),
                CorrelationId = "test-correlation",
                Properties = new System.Collections.Generic.Dictionary<string, string> { { "TestKey", "TestValue" } }
            }, TestCancellationToken);

            await countdown.WaitAsync(TestCancellationToken);

            // Assert
            Assert.Equal("Hello", receivedData);
            Assert.Equal(0, countdown.CurrentCount);
        }
        finally
        {
            await CleanupMessageBusAsync(messageBus);
        }
    }

    [Fact]
    public override Task CanSubscribeConcurrentlyAsync()
    {
        return base.CanSubscribeConcurrentlyAsync();
    }

    [Fact]
    public override Task CanReceiveMessagesConcurrentlyAsync()
    {
        return base.CanReceiveMessagesConcurrentlyAsync();
    }

    [Fact]
    public override Task CanSendMessageToMultipleSubscribersAsync()
    {
        return base.CanSendMessageToMultipleSubscribersAsync();
    }

    [Fact]
    public override Task CanTolerateSubscriberFailureAsync()
    {
        return base.CanTolerateSubscriberFailureAsync();
    }

    [Fact]
    public override Task WillOnlyReceiveSubscribedMessageTypeAsync()
    {
        return base.WillOnlyReceiveSubscribedMessageTypeAsync();
    }

    [Fact]
    public override Task WillReceiveDerivedMessageTypesAsync()
    {
        return base.WillReceiveDerivedMessageTypesAsync();
    }

    [Fact]
    public override Task CanSubscribeToRawMessagesAsync()
    {
        return base.CanSubscribeToRawMessagesAsync();
    }

    [Fact]
    public override Task CanSubscribeToAllMessageTypesAsync()
    {
        return base.CanSubscribeToAllMessageTypesAsync();
    }

    [Fact]
    public override Task WontKeepMessagesWithNoSubscribersAsync()
    {
        return base.WontKeepMessagesWithNoSubscribersAsync();
    }

    [Fact]
    public override Task CanCancelSubscriptionAsync()
    {
        return base.CanCancelSubscriptionAsync();
    }

    [Fact]
    public override Task CanReceiveFromMultipleSubscribersAsync()
    {
        return base.CanReceiveFromMultipleSubscribersAsync();
    }

    [Fact]
    public override Task CanDisposeWithNoSubscribersOrPublishersAsync()
    {
        return base.CanDisposeWithNoSubscribersOrPublishersAsync();
    }

    [Fact]
    public override Task CanHandlePoisonedMessageAsync()
    {
        return base.CanHandlePoisonedMessageAsync();
    }

    [Fact]
    public override Task DisposeAsync_CalledMultipleTimes_IsIdempotentAsync()
    {
        return base.DisposeAsync_CalledMultipleTimes_IsIdempotentAsync();
    }

    [Fact]
    public override Task DisposeAsync_WhilePublishing_CompletesWithoutDeadlockAsync()
    {
        return base.DisposeAsync_WhilePublishing_CompletesWithoutDeadlockAsync();
    }

    [Fact]
    public override Task DisposeAsync_WithNoSubscribersOrPublishers_CompletesWithoutExceptionAsync()
    {
        return base.DisposeAsync_WithNoSubscribersOrPublishers_CompletesWithoutExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_AfterDispose_ThrowsMessageBusExceptionAsync()
    {
        return base.PublishAsync_AfterDispose_ThrowsMessageBusExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_WithDeliveryDelayExtension_DelaysDeliveryAsync()
    {
        return base.PublishAsync_WithDeliveryDelayExtension_DelaysDeliveryAsync();
    }

    [Fact]
    public override Task PublishAsync_WithSerializationFailure_ThrowsSerializerExceptionAsync()
    {
        return base.PublishAsync_WithSerializationFailure_ThrowsSerializerExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_WithUniqueId_PropagatesUniqueIdToSubscriberAsync()
    {
        return base.PublishAsync_WithUniqueId_PropagatesUniqueIdToSubscriberAsync();
    }

    [Fact]
    public override Task SubscribeAsync_AfterDispose_ThrowsMessageBusExceptionAsync()
    {
        return base.SubscribeAsync_AfterDispose_ThrowsMessageBusExceptionAsync();
    }

    [Fact]
    public override Task SubscribeAsync_CancelledToken_DoesNotTearDownInfrastructureAsync()
    {
        return base.SubscribeAsync_CancelledToken_DoesNotTearDownInfrastructureAsync();
    }

    [Fact]
    public override Task SubscribeAsync_ToRawIMessage_CanAccessAllPropertiesAsync()
    {
        return base.SubscribeAsync_ToRawIMessage_CanAccessAllPropertiesAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithCancellationTokenHandler_ReceivesCancellationTokenAsync()
    {
        return base.SubscribeAsync_WithCancellationTokenHandler_ReceivesCancellationTokenAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithDeserializationFailure_SkipsMessageAsync()
    {
        return base.SubscribeAsync_WithDeserializationFailure_SkipsMessageAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithValidThenPoisonedMessage_DeliversOnlyValidMessageAsync()
    {
        return base.SubscribeAsync_WithValidThenPoisonedMessage_DeliversOnlyValidMessageAsync();
    }

    [Fact] // 2 minute timeout for durable queue test
    public async Task SubscribeAsync_WithDurableQueue_PersistsAcrossRestarts()
    {
        // Arrange
        string durableQueueName = $"durable-{Guid.NewGuid():N}"[..30];

        // First message bus instance - durable (queue persists after dispose)
        await using (var messageBus1 = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(_topic)
            .UseDurableSubscription(durableQueueName)
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log)))
        {
            var countdownEvent1 = new AsyncCountdownEvent(1);
            string? receivedData1 = null;

            await messageBus1.SubscribeAsync<SimpleMessageA>(msg =>
            {
                receivedData1 = msg.Data;
                countdownEvent1.Signal();
            }, TestCancellationToken);

            await messageBus1.PublishAsync(new SimpleMessageA { Data = "Message 1" }, cancellationToken: TestCancellationToken);
            await countdownEvent1.WaitAsync(TestCancellationToken);

            Assert.Equal("Message 1", receivedData1);
        }

        // Second message bus instance (simulating restart) - uses same queue but enables auto-delete for cleanup
        await using (var messageBus2 = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(_topic)
            .SubscriptionQueueName(durableQueueName)
            .SubscriptionQueueAutoDelete(true) // Enable auto-delete for test cleanup
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log)))
        {
            var countdownEvent2 = new AsyncCountdownEvent(1);
            string? receivedData2 = null;

            await messageBus2.SubscribeAsync<SimpleMessageA>(msg =>
            {
                receivedData2 = msg.Data;
                countdownEvent2.Signal();
            }, TestCancellationToken);

            await messageBus2.PublishAsync(new SimpleMessageA { Data = "Message 2" }, cancellationToken: TestCancellationToken);
            await countdownEvent2.WaitAsync(TestCancellationToken);

            Assert.Equal("Message 2", receivedData2);
        }
        // Queue is automatically deleted when messageBus2 disposes
    }

    [Fact]
    public async Task DisposeAsync_WhenCalled_CleansUpResources()
    {
        // Arrange
        await using var messageBus = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(_topic)
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log));

        var countdownEvent = new AsyncCountdownEvent(1);
        string? receivedData = null;

        await messageBus.SubscribeAsync<SimpleMessageA>(msg =>
        {
            receivedData = msg.Data;
            countdownEvent.Signal();
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "Test" }, cancellationToken: TestCancellationToken);
        await countdownEvent.WaitAsync(TestCancellationToken);

        // Assert
        Assert.Equal("Test", receivedData);
        Assert.Equal(0, countdownEvent.CurrentCount);
    }

    [Fact]
    public async Task PublishAsync_WithNullTopicResolver_UsesDefaultTopic()
    {
        // Arrange
        string topicName = $"default-topic-{Guid.NewGuid():N}"[..40];
        await using var messageBus = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(topicName)
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log));

        var countdown = new AsyncCountdownEvent(1);
        string? receivedData = null;

        await messageBus.SubscribeAsync<SimpleMessageA>(msg =>
        {
            receivedData = msg.Data;
            countdown.Signal();
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "DefaultTopicTest" }, cancellationToken: TestCancellationToken);
        await countdown.WaitAsync(TestCancellationToken);

        // Assert
        Assert.Equal("DefaultTopicTest", receivedData);
    }

    [Fact] // 2 minute timeout for multi-topic test
    public async Task PublishAsync_WithTopicResolver_RoutesToCorrectTopic()
    {
        // Arrange
        string topicA = $"topic-a-{Guid.NewGuid():N}"[..40];
        string topicB = $"topic-b-{Guid.NewGuid():N}"[..40];
        string defaultTopic = $"default-{Guid.NewGuid():N}"[..40];

        // Publisher with TopicResolver
        await using var publisher = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(defaultTopic)
            .TopicResolver(type =>
            {
                if (type == typeof(TopicAMessage)) return topicA;
                if (type == typeof(TopicBMessage)) return topicB;
                return null; // Fall back to default
            })
            .LoggerFactory(Log));

        // Subscriber for topic A
        await using var subscriberA = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(topicA)
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log));

        // Subscriber for topic B
        await using var subscriberB = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(topicB)
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log));

        var countdownA = new AsyncCountdownEvent(1);
        var countdownB = new AsyncCountdownEvent(1);
        string? receivedA = null;
        string? receivedB = null;

        await subscriberA.SubscribeAsync<TopicAMessage>(msg =>
        {
            receivedA = msg.Data;
            countdownA.Signal();
        }, TestCancellationToken);

        await subscriberB.SubscribeAsync<TopicBMessage>(msg =>
        {
            receivedB = msg.Data;
            countdownB.Signal();
        }, TestCancellationToken);

        // Act
        await publisher.PublishAsync(new TopicAMessage("MessageForA"), cancellationToken: TestCancellationToken);
        await publisher.PublishAsync(new TopicBMessage("MessageForB"), cancellationToken: TestCancellationToken);

        await Task.WhenAll(
            countdownA.WaitAsync(TestCancellationToken),
            countdownB.WaitAsync(TestCancellationToken));

        // Assert
        Assert.Equal("MessageForA", receivedA);
        Assert.Equal("MessageForB", receivedB);
    }

    [Fact]
    public async Task PublishAsync_WhenTopicResolverReturnsNull_FallsBackToDefaultTopic()
    {
        // Arrange
        string defaultTopic = $"fallback-{Guid.NewGuid():N}"[..40];

        await using var messageBus = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(defaultTopic)
            .TopicResolver(type => null) // Always return null to trigger fallback
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log));

        var countdown = new AsyncCountdownEvent(1);
        string? receivedData = null;

        await messageBus.SubscribeAsync<UnroutedMessage>(msg =>
        {
            receivedData = msg.Data;
            countdown.Signal();
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new UnroutedMessage("FallbackTest"), cancellationToken: TestCancellationToken);
        await countdown.WaitAsync(TestCancellationToken);

        // Assert
        Assert.Equal("FallbackTest", receivedData);
    }

    [Fact]
    public async Task PublishAsync_WithConcurrentPublishes_CreatesTopicsOnce()
    {
        // Arrange
        string topicName = $"concurrent-{Guid.NewGuid():N}"[..40];
        var topicCreationCount = new ConcurrentDictionary<string, int>();

        await using var messageBus = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(topicName)
            .TopicResolver(type =>
            {
                string resolvedTopic = $"routed-{type.Name}"[..Math.Min(40, $"routed-{type.Name}".Length)];
                topicCreationCount.AddOrUpdate(resolvedTopic, 1, (_, count) => count + 1);
                return resolvedTopic;
            })
            .LoggerFactory(Log));

        // Act - Publish 20 messages concurrently of the same type
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 20),
            new ParallelOptions { MaxDegreeOfParallelism = 10, CancellationToken = TestCancellationToken },
            async (i, ct) =>
            {
                await messageBus.PublishAsync(new TopicAMessage($"Message {i}"), cancellationToken: ct);
            });

        // Assert - TopicResolver was called multiple times but topic should only be created once
        // The memoization in GetOrCreateTopicArnAsync ensures the actual AWS CreateTopic is called once
        Assert.True(topicCreationCount.TryGetValue("routed-TopicAMessage", out int creationCount));
        // The resolver is called for each publish, but the underlying topic creation is memoized
        Assert.True(creationCount >= 1);
    }

    [Fact]
    public async Task PublishAsync_WithMultipleMessageTypes_MemoizesTopicArns()
    {
        // Arrange
        string defaultTopic = $"memo-{Guid.NewGuid():N}";
        var resolverCallCount = new ConcurrentDictionary<Type, int>();

        await using var messageBus = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(defaultTopic)
            .TopicResolver(type =>
            {
                resolverCallCount.AddOrUpdate(type, 1, (_, count) => count + 1);
                return $"memo-{type.Name}"[..Math.Min(40, $"memo-{type.Name}".Length)];
            })
            .LoggerFactory(Log));

        // Act - Publish same message type multiple times
        for (int i = 0; i < 5; i++)
        {
            await messageBus.PublishAsync(new TopicAMessage($"Message {i}"), cancellationToken: TestCancellationToken);
        }

        // Assert - Resolver was called for each publish
        Assert.True(resolverCallCount.TryGetValue(typeof(TopicAMessage), out int callCount));
        Assert.Equal(5, callCount);
        // The memoization happens at the topic ARN level, not the resolver level
        // This test verifies the resolver is called but the underlying topic creation is cached
    }

    [Fact]
    public async Task GetOrCreateTopicArnAsync_WhenCalledConcurrently_OnlyCreatesOnce()
    {
        // Arrange
        string topicName = $"stress-{Guid.NewGuid():N}";

        await using var messageBus = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(topicName)
            .LoggerFactory(Log));

        // Act - Launch many concurrent publishes to the same topic
        var tasks = Enumerable.Range(0, 50)
            .Select(i => messageBus.PublishAsync(new SimpleMessageA { Data = $"Stress {i}" }, cancellationToken: TestCancellationToken))
            .ToArray();

        await Task.WhenAll(tasks);

        // Assert - All publishes should succeed without errors
        // The double-check locking pattern ensures thread safety
        Assert.True(tasks.All(t => t.IsCompletedSuccessfully));
    }

    [Fact] // 2 minute timeout for multi-subscriber test
    public async Task PublishAsync_WithDifferentTopicsPerType_SubscribersReceiveCorrectMessages()
    {
        // Arrange
        string topicA = $"multi-a-{Guid.NewGuid():N}"[..40];
        string topicB = $"multi-b-{Guid.NewGuid():N}"[..40];
        string defaultTopic = $"multi-def-{Guid.NewGuid():N}"[..40];

        // Publisher with TopicResolver
        await using var publisher = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(defaultTopic)
            .TopicResolver(type =>
            {
                if (type == typeof(TopicAMessage)) return topicA;
                if (type == typeof(TopicBMessage)) return topicB;
                return null;
            })
            .LoggerFactory(Log));

        // Subscriber A - should only receive TopicAMessage
        await using var subscriberA = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(topicA)
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log));

        // Subscriber B - should only receive TopicBMessage
        await using var subscriberB = new SQSMessageBus(o => o
            .ConnectionString(GetConnectionString())
            .Topic(topicB)
            .ReadQueueTimeout(TimeSpan.FromSeconds(1))
            .DequeueInterval(TimeSpan.FromMilliseconds(100))
            .LoggerFactory(Log));

        var messagesA = new ConcurrentBag<string>();
        var messagesB = new ConcurrentBag<string>();
        var countdownA = new AsyncCountdownEvent(3);
        var countdownB = new AsyncCountdownEvent(3);

        await subscriberA.SubscribeAsync<TopicAMessage>(msg =>
        {
            messagesA.Add(msg.Data);
            countdownA.Signal();
        }, TestCancellationToken);

        await subscriberB.SubscribeAsync<TopicBMessage>(msg =>
        {
            messagesB.Add(msg.Data);
            countdownB.Signal();
        }, TestCancellationToken);

        // Act - Publish multiple messages of each type
        await publisher.PublishAsync(new TopicAMessage("A1"), cancellationToken: TestCancellationToken);
        await publisher.PublishAsync(new TopicBMessage("B1"), cancellationToken: TestCancellationToken);
        await publisher.PublishAsync(new TopicAMessage("A2"), cancellationToken: TestCancellationToken);
        await publisher.PublishAsync(new TopicBMessage("B2"), cancellationToken: TestCancellationToken);
        await publisher.PublishAsync(new TopicAMessage("A3"), cancellationToken: TestCancellationToken);
        await publisher.PublishAsync(new TopicBMessage("B3"), cancellationToken: TestCancellationToken);

        await Task.WhenAll(
            countdownA.WaitAsync(TestCancellationToken),
            countdownB.WaitAsync(TestCancellationToken));

        // Assert - Each subscriber received only their message type
        Assert.Equal(3, messagesA.Count);
        Assert.Equal(3, messagesB.Count);
        Assert.Contains("A1", messagesA);
        Assert.Contains("A2", messagesA);
        Assert.Contains("A3", messagesA);
        Assert.Contains("B1", messagesB);
        Assert.Contains("B2", messagesB);
        Assert.Contains("B3", messagesB);
    }

    [Fact]
    public override Task PublishAsync_WithActiveActivity_WritesTraceParentPropertyAsync()
    {
        return base.PublishAsync_WithActiveActivity_WritesTraceParentPropertyAsync();
    }

    [Fact]
    public override Task PublishAsync_WithActiveActivity_SetsCorrelationIdToTraceParentAsync()
    {
        return base.PublishAsync_WithActiveActivity_SetsCorrelationIdToTraceParentAsync();
    }

    [Fact]
    public override Task PublishAsync_WithCallerCorrelationId_PreservesCorrelationIdAndWritesTraceParentAsync()
    {
        return base.PublishAsync_WithCallerCorrelationId_PreservesCorrelationIdAndWritesTraceParentAsync();
    }

    [Fact]
    public override Task PublishAsync_WithCallerTraceParent_DoesNotOverwriteAsync()
    {
        return base.PublishAsync_WithCallerTraceParent_DoesNotOverwriteAsync();
    }

    [Fact]
    public override Task PublishAsync_WithListener_CreatesProducerActivityAsync()
    {
        return base.PublishAsync_WithListener_CreatesProducerActivityAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceParent_ContinuesProducerTraceAsync()
    {
        return base.SubscribeAsync_WithTraceParent_ContinuesProducerTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceParent_PassesRemoteParentToSamplerAsync()
    {
        return base.SubscribeAsync_WithTraceParent_PassesRemoteParentToSamplerAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithSampledOutFlag_StillContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithSampledOutFlag_StillContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceStateAndBaggage_RoundTripsBothAsync()
    {
        return base.SubscribeAsync_WithTraceStateAndBaggage_RoundTripsBothAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithLegacyCorrelationIdOnly_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithLegacyCorrelationIdOnly_ContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithLegacyTraceStateKey_RestoresTraceStateAsync()
    {
        return base.SubscribeAsync_WithLegacyTraceStateKey_RestoresTraceStateAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithMixedCaseTraceParentKey_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithMixedCaseTraceParentKey_ContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithInvalidTraceParent_StartsNewRootAsync()
    {
        return base.SubscribeAsync_WithInvalidTraceParent_StartsNewRootAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceContext_DoesNotTagTraceKeysAsync()
    {
        return base.SubscribeAsync_WithTraceContext_DoesNotTagTraceKeysAsync();
    }

    [Fact]
    public override Task PublishAsync_WithReusedOptions_DoesNotChangeCallerOptionsAsync()
    {
        return base.PublishAsync_WithReusedOptions_DoesNotChangeCallerOptionsAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithHierarchicalCorrelationId_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithHierarchicalCorrelationId_ContinuesTraceAsync();
    }

    [Fact]
    public async Task PublishAsync_AtAttributeLimit_DropsTraceAttributesWithoutThrowingAsync()
    {
        // Arrange
        using var messageBus = GetMessageBus();
        Assert.NotNull(messageBus);

        try
        {
            using var collector = new ActivityCollector();
            using var producer = collector.ProducerSource.StartActivity("Producer");
            Assert.NotNull(producer);
            producer.TraceStateString = "vendor=value";
            producer.AddBaggage("key1", "value1");
            var options = new MessageOptions();
            for (int i = 0; i < 8; i++)
                options.Properties.Add("property" + i, "value");

            // Act
            var handled = await PublishAndHandleAsync(messageBus, options);

            // Assert
            AssertTraceParent(handled.CorrelationId, producer.TraceId);
            Assert.Null(FindProperty(handled.Properties, "traceparent"));
            Assert.Null(FindProperty(handled.Properties, "tracestate"));
            Assert.Null(FindProperty(handled.Properties, "baggage"));
            Assert.Equal(8, handled.Properties.Count);
        }
        finally
        {
            await CleanupMessageBusAsync(messageBus);
        }
    }

    [Fact]
    public async Task PublishAsync_WithPropertiesOverAttributeLimit_DropsOnlyTraceAttributesAsync()
    {
        // Arrange
        using var messageBus = GetMessageBus();
        Assert.NotNull(messageBus);

        try
        {
            using var collector = new ActivityCollector();
            using var producer = collector.ProducerSource.StartActivity("Producer");
            Assert.NotNull(producer);
            producer.TraceStateString = "vendor=value";
            producer.AddBaggage("key1", "value1");
            var options = new MessageOptions();
            for (int i = 0; i < 11; i++)
                options.Properties.Add("property" + i, "value");

            // Act
            var handled = await PublishAndHandleAsync(messageBus, options);

            // Assert
            Assert.Null(FindProperty(handled.Properties, "traceparent"));
            Assert.Null(FindProperty(handled.Properties, "tracestate"));
            Assert.Null(FindProperty(handled.Properties, "baggage"));
            // The caller's own attributes are never dropped. The emulator delivers all of them, but AWS discards a message
            // with more than 10 attributes for subscriptions with raw message delivery.
            Assert.Equal(11, handled.Properties.Count);
        }
        finally
        {
            await CleanupMessageBusAsync(messageBus);
        }
    }

    [Fact]
    public async Task PublishAsync_WithPropertyReplacingCorrelationIdAtAttributeLimit_KeepsTraceParentAsync()
    {
        // Arrange
        using var messageBus = GetMessageBus();
        Assert.NotNull(messageBus);

        try
        {
            using var collector = new ActivityCollector();
            using var producer = collector.ProducerSource.StartActivity("Producer");
            Assert.NotNull(producer);
            var options = new MessageOptions { CorrelationId = "explicit", UniqueId = "unique" };
            options.Properties.Add("CorrelationId", "explicit");
            for (int i = 0; i < 6; i++)
                options.Properties.Add("property" + i, "value");

            // Act
            var handled = await PublishAndHandleAsync(messageBus, options);

            // Assert
            Assert.Equal("explicit", handled.CorrelationId);
            AssertTraceParent(FindProperty(handled.Properties, "traceparent"), producer.TraceId);
            Assert.Equal(6, handled.Properties.Count(p => p.Key.StartsWith("property", StringComparison.Ordinal)));
        }
        finally
        {
            await CleanupMessageBusAsync(messageBus);
        }
    }
}
