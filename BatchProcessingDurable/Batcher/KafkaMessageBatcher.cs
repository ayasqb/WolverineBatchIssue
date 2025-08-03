using Wolverine;
using Wolverine.Runtime.Batching;

namespace BatchProcessingDurable.Batcher;
public class KafkaMessageBatcher<T> : IMessageBatcher
{
    public IEnumerable<Envelope> Group(IReadOnlyList<Envelope> envelopes)
    {
        var groups = envelopes.GroupBy(x => x.TenantId).ToList();

        foreach (var group in groups)
        {
            var message = group.Select(x => x.Message).OfType<T>().ToList();

            yield return new Envelope(message, group)
            {
                TenantId = group.Key
            };
        }
    }
    
    public Type BatchMessageType => typeof(IReadOnlyList<T>);
}