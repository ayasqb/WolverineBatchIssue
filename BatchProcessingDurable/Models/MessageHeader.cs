

using System.Text.Json.Serialization;

namespace BatchProcessingDurable.Models;
public class MessageHeader
{

    [JsonPropertyName("source")]
    public string Source { get; init; } = string.Empty;

    [JsonPropertyName("id")]
    public string Id { get; init; } = Guid.NewGuid().ToString();

    [JsonPropertyName("time")]
    public DateTimeOffset Time { get; init; } = DateTimeOffset.UtcNow;

    [JsonPropertyName("dataContentType")]
    public string DataContentType { get; init; } = "application/json";

    [JsonPropertyName("subject")]
    public string Subject { get; init; } = string.Empty;
}
