using Confluent.Kafka;
using Email_Service.workers;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"];
var producerConfig = new ProducerConfig { BootstrapServers = bootstrapServers, Acks = Acks.All, ClientId = "email-service" };

builder.Services.AddHostedService(sp => new KafkaConsumerWorker<string, string>(builder.Configuration, "order-successful", "email-group", sp));
builder.Services.AddSingleton<IProducer<string, string>>(sp => new ProducerBuilder<string, string>(producerConfig).Build());
var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

app.Run();

