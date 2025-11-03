
using Confluent.Kafka;
using System.Collections.Concurrent;
using System.Text.Json;
using TallerChallenge.WebAPI.Constants;
using TallerChallenge.WebAPI.Models;

namespace TallerChallenge.WebAPI.Consumer;

public class UserActivityConsumer : BackgroundService
{
    private readonly ConcurrentDictionary<Guid, UserActivityEvent> inMemoryStore = new();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var consumer = new ConsumerBuilder<Guid, UserActivityEvent>(new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "taller-challenge-consumer-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        }).Build();

        consumer.Subscribe(KafkaTopics.UserActivityTopic);

        while (!stoppingToken.IsCancellationRequested)
        {
            var consumeResult = consumer.Consume(stoppingToken);

            if (consumeResult.IsPartitionEOF) continue;

            try
            {
                var userActivityEvent = consumeResult.Message.Value;
                
                inMemoryStore.AddOrUpdate(userActivityEvent.EventId, userActivityEvent, (key, oldValue) => userActivityEvent);

                Console.WriteLine($"Received User Activity Event: {userActivityEvent.EventId}, Activity: {userActivityEvent.Activity}");

                consumer.Commit(consumeResult);
            }
            catch (Exception)
            {
                Console.WriteLine($"Something went wrong while consuming the message.");
                continue;
            }
        }
    }
}
