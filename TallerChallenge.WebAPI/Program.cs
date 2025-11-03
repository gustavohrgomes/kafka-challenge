using Confluent.Kafka;
using Microsoft.AspNetCore.Mvc;
using TallerChallenge.WebAPI.Constants;
using TallerChallenge.WebAPI.Models;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
// Learn more about configuring Swagger/OpenAPI at https://aka.ms/aspnetcore/swashbuckle


builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddSingleton(new ProducerConfig()
{
    BootstrapServers = "localhost:9092"
});

builder.Services.AddSingleton(sp =>
{
    var producerConfig = sp.GetRequiredService<ProducerConfig>();

    return new ProducerBuilder<Guid, UserActivityEvent>(producerConfig).Build();
});

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapPost("/user/activity", async (UserActivity userActivity, [FromServices] IProducer<Guid, UserActivityEvent> producer, CancellationToken cancellationToken) =>
{
    UserActivityEvent userActivityEvent = new(Guid.NewGuid(), userActivity);

    await producer.ProduceAsync(KafkaTopics.UserActivityTopic, new Message<Guid, UserActivityEvent>() { Value = userActivityEvent}, cancellationToken);
})
.WithName("UserActivity")
.WithDisplayName("User Activity")
.WithOpenApi();

app.Run();
