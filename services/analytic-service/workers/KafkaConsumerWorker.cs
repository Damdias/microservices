using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Confluent.Kafka;

namespace Analytic_Service.workers
{
    public class KafkaConsumerWorker<TKey, TValue> : BackgroundService
    {
        private readonly IList<string> _topics;
        private readonly IConsumer<TKey, TValue> _consumer;
        private readonly IServiceProvider _serviceProvider;

        public KafkaConsumerWorker(IConfiguration config, IList<string> topics, string groupId,
         IServiceProvider serviceProvider)
        {
            _topics = topics;
            _serviceProvider = serviceProvider;
            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = config["kafka:BootstrapServers"],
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
                  _consumer.Subscribe(_topics);
                  while (!stoppingToken.IsCancellationRequested)
                  {
                      var result = _consumer.Consume(stoppingToken);
                      using var scope = _serviceProvider.CreateScope();
                      Console.WriteLine("message handler topic {0} message {1}", result.Topic, result.Message.Value);

                  }
              }, stoppingToken);
        }
    }
}