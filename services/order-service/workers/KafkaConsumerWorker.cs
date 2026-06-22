using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Confluent.Kafka;

namespace Order_Service.workers
{
    public class KafkaConsumerWorker<TKey, TValue> : BackgroundService
    {
        private readonly string _topic;
        private readonly IConsumer<TKey, TValue> _consumer;
        private readonly IServiceProvider _serviceProvider;

        public KafkaConsumerWorker(IConfiguration config, string topic, string groupId,
         IServiceProvider serviceProvider)
        {
            _topic = topic;
            _serviceProvider = serviceProvider;
            var bootstrapServers = config["kafka:BootstrapServers"];
            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = bootstrapServers,
                GroupId = groupId,
                AutoOffsetReset = AutoOffsetReset.Earliest,
            };
            _consumer = new ConsumerBuilder<TKey, TValue>(consumerConfig)

            //   .SetValueDeserializer(deserializer)
            .Build();

        }
        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            return Task.Run(() =>
              {
                  _consumer.Subscribe(_topic);
                  while (!stoppingToken.IsCancellationRequested)
                  {
                      var result = _consumer.Consume(stoppingToken);
                      using var scope = _serviceProvider.CreateScope();
                      Console.WriteLine("Order service consume payment success handler {0}", result.Message.Value);
                      Console.WriteLine("Order service produce Order success ");
                      var producer = _serviceProvider.GetService<IProducer<string, string>>();
                      producer!.Produce("order-successful", new Message<string, string> { Key = "orderId", Value = "12344" });

                  }
              }, stoppingToken);
        }
    }
}