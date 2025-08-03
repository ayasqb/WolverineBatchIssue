// Program.cs
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.Kafka;
using BatchProcessingDurable.Models;
using JasperFx.Core;
using Wolverine.ErrorHandling;
using Confluent.Kafka;
using Wolverine.Postgresql;
using BatchProcessingDurable.Batcher;

const string KafkaBroker = "broker:9092";      // Change as needed
const string Topic = "telemetry-topic";

var kafkaDB2 = "Host=db;Port=5432;Database=KafkaDurableDB;Username=admin;Password=durable@123";

var builder = Host.CreateDefaultBuilder(args)
    .ConfigureServices(services =>
    {
        services.AddLogging(cfg => cfg.AddConsole());
    })
    .UseWolverine(opts =>
    {

        opts.PersistMessagesWithPostgresql(kafkaDB2);
        opts.UseKafka(KafkaBroker).ConfigureConsumers(consumer =>
        {
            consumer.BootstrapServers = KafkaBroker;
            consumer.AutoOffsetReset = AutoOffsetReset.Latest;
            consumer.GroupId = "message-batch";
        });

        opts.PublishMessage<KafkaMessage<TelemetryData>>().ToKafkaTopic(Topic);

        opts.ListenToKafkaTopic(Topic)
        .UseDurableInbox();

        // -- Issue 1: Batching with KafkaMessage<T> wrapper causes handler not to trigger --
        // To reproduce the issue, uncomment this block and use a handler like:
        // public Task Handle(KafkaMessage<TelemetryData>[] messages) { ... }
        // You may observe that messages are received but the handler is not invoked.

        //opts.BatchMessagesOf<KafkaMessage<TelemetryData>>(batch =>
        //{
        //    batch.BatchSize = 100;
        //    batch.TriggerTime = 5.Seconds();
        //});


        opts.BatchMessagesOf<KafkaMessage<TelemetryData>>(x =>
        {
            x.Batcher = new KafkaMessageBatcher<KafkaMessage<TelemetryData>>();
            x.BatchSize = 100;
            x.TriggerTime = 5.Seconds();
            x.LocalExecutionQueueName = "messages";
        });




        opts.OnAnyException().RetryOnce();
    });

var host = builder.Build();
await host.StartAsync();

// Send 200 sample messages to Kafka
var bus = host.Services.GetRequiredService<IMessageBus>();

for (int i = 0; i < 200; i++)
{
    var data = new TelemetryData
    {
        Value = Random.Shared.NextDouble() * 100
    };
    
    var message = new KafkaMessage<TelemetryData>
    {
        MessageHeader = new MessageHeader
        {
            Source = "/batchData",
            Subject = "batch-reading"
        }
    };
    message.SetBody(data);


    await bus.PublishAsync(message);
    Console.WriteLine($"✅ Sent message {i + 1}");
}

Console.WriteLine("🔄 Waiting for messages... (Press Ctrl+C to exit)");


await host.WaitForShutdownAsync();
