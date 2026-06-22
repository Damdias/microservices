using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Mvc;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"];
// Configure the HTTP request pipeline.
builder.Services.AddSingleton<IAdminClient>(_ =>
    new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build());
app.UseHttpsRedirection();

app.MapGet("/admin/topics", (IAdminClient admin) =>
{
    var metadata = admin.GetMetadata(TimeSpan.FromSeconds(10));
    var topics = metadata.Topics.Select(t => new { t.Topic, t.Partitions.Count });
    return Results.Ok(topics);
}).WithName("get-topics");

app.MapPost("/admin/topics", async (IAdminClient admin, [FromBody] TopicRequest req) =>
{
    await admin.CreateTopicsAsync([
        new TopicSpecification
        {
            Name = req.Name,
            NumPartitions = req.Partitions,
            ReplicationFactor = req.ReplicationFactor
        }
    ]);
    return Results.Ok(new { message = $"Topic '{req.Name}' created" });
}).WithName("create-topic");

app.MapDelete("/admin/topics/{name}", async (IAdminClient admin, string name) =>
{
    await admin.DeleteTopicsAsync([name]);
    return Results.Ok(new { message = $"Topic '{name}' deleted" });
}).WithName("delete-topic");

app.Run();



internal record class TopicRequest(string Name, int Partitions = 1, short ReplicationFactor = 1);
