using Confluent.Kafka;

namespace LearnKafka.Consumer;

internal class Program
{
    internal static void Main()
    {
        Console.WriteLine("Запуск консьюмера...");

        var config = new ConsumerConfig
        {
            BootstrapServers = "kafka:29092",
            GroupId = "test-group",
            AutoOffsetReset = AutoOffsetReset.Earliest // Читать с самого начала, если группа новая
        };

        using var consumer = new ConsumerBuilder<Null, string>(config).Build();

        var topicName = "test-topic";
        consumer.Subscribe(topicName);
        Console.WriteLine($"Подписались на топик '{topicName}'. Ожидание сообщений (Ctrl+C для выхода)...");

        // Бесконечный цикл прослушивания
        while (true)
        {
            try
            {
                // Ждем сообщение. Если сообщений нет, поток будет заблокирован здесь.
                var consumeResult = consumer.Consume();

                Console.WriteLine($"Получено сообщение: '{consumeResult.Message.Value}' " +
                                  $"(партиция {consumeResult.Partition.Value}, смещение {consumeResult.Offset.Value})");
            }
            catch (ConsumeException e)
            {
                Console.WriteLine($"Ошибка чтения: {e.Error.Reason}");
            }
        }
    }
}