using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using BatchProcessingDurable.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace BatchProcessingDurable.Handlers
{
    public class TelemetryHandler(ILogger<TelemetryHandler> logger)
    {
        //        public async Task Handle(KafkaMessage<TelemetryData>[] messages)
        public async Task Handle(IReadOnlyList<KafkaMessage<TelemetryData>> messages)
        {
            logger.LogInformation("Processing Message");

            ArgumentNullException.ThrowIfNull(messages);

            //logger.LogWarning("Message processed successfully - {MessageCount}", messages.Length);


            logger.LogWarning("Message processed successfully - {MessageCount}", messages.Count);

            await Task.CompletedTask;
        }
    }

}
