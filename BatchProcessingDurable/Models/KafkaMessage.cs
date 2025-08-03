using System.Text.Json;
using System.Text.Json.Serialization;

namespace BatchProcessingDurable.Models;

public class KafkaMessage<T>
{
    public MessageHeader MessageHeader { get; set; } = new MessageHeader();
    public string MessageBody { get; set; } = string.Empty;

    /// <summary>
    /// Serializes an object into the message body.
    /// </summary>
    public void SetBody(T data, JsonSerializerOptions? options = null)
    {
        MessageBody = JsonSerializer.Serialize(data, options ?? DefaultJsonOptions());
    }

    /// <summary>
    /// Deserializes the message body back into the original object.
    /// </summary>
    public T? GetBody(JsonSerializerOptions? options = null)
    {
        if (string.IsNullOrWhiteSpace(MessageBody))
            return default;

        return JsonSerializer.Deserialize<T>(MessageBody, options ?? DefaultJsonOptions());
    }
    private static JsonSerializerOptions DefaultJsonOptions() => new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
        WriteIndented = false
    };
}