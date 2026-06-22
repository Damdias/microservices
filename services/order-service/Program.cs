using Confluent.Kafka;
using Order_Service.workers;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"];
var producerConfig = new ProducerConfig { BootstrapServers = bootstrapServers, Acks = Acks.All, ClientId = "order-service" };

builder.Services.AddHostedService(sp => new KafkaConsumerWorker<string, string>(builder.Configuration, "payment-successful", "order-group", sp));
builder.Services.AddSingleton<IProducer<string, string>>(sp => new ProducerBuilder<string, string>(producerConfig).Build());

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();


app.Run();

