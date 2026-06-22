using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Mvc;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(p =>
    {
        p.WithOrigins("http://localhost:3000");
        p.WithHeaders("Content-Type");
    });
});

var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"];
var config = new ProducerConfig { BootstrapServers = bootstrapServers, Acks = Acks.All };

builder.Services.AddSingleton<IProducer<string, string>>(sp => new ProducerBuilder<string, string>(config).Build());
var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}
//app.UseHttpsRedirection();
app.Use(async (context, next) =>
{
    try
    {
        await next();
    }
    catch (Exception e)
    {
        context.Response.StatusCode = StatusCodes.Status500InternalServerError;
        await context.Response.WriteAsJsonAsync(new ErrorDetails(e.Message));
    }
});

app.UseCors();

app.MapPost("/payment-service", async ([FromBody] PaymentDetails payment, [FromServices] IProducer<string, string> producer) =>
{
    producer.Produce("payment-successful", new Message<string, string>
    {
        Key = payment.Cart[0].Id.ToString(),
        Value = JsonSerializer.Serialize(payment.Cart[0])
    });
    Console.WriteLine(payment.Cart.Count);
    return "Payment successful" + payment.Cart[0].Id;
}).WithName("payment-service");

app.Run();

internal record class ErrorDetails(string Message);
public record class Cart(int Id, string Name, float Price, string Image, string Description);
// {
//     internal int Id { get; set; }
//     internal string Description { get; set; } = string.Empty;
// };

public class PaymentDetails
{
    public IList<Cart> Cart { get; set; } = [];
}