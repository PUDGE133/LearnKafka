using Confluent.Kafka;

namespace LearnKafka.Producer;

internal class Program
{
    internal static async Task Main()
    {
        Console.WriteLine("Запуск продюсера...");

        var config = new ProducerConfig
        {
            BootstrapServers = "kafka:29092"
        };

        using var producer = new ProducerBuilder<Null, string>(config).Build();

        var topicName = "test-topic";

        try
        {
            Console.WriteLine($"Отправка сообщения в топик '{topicName}'...");

            var deliveryResult = await producer.ProduceAsync(
                topicName,
                new Message<Null, string> { Value = "Привет, Kafka из .NET!" });

            Console.WriteLine($"Успешно доставлено в партицию {deliveryResult.Partition.Value} по смещению {deliveryResult.Offset.Value}");
        }
        catch (ProduceException<Null, string> e)
        {
            Console.WriteLine($"Ошибка отправки: {e.Error.Reason}");
        }

        // Даем продюсеру до 5 секунд, чтобы корректно завершить работу и очистить очередь
        Console.WriteLine("Завершение работы продюсера...");
        producer.Flush(TimeSpan.FromSeconds(5));
    }
}