using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

namespace TransferMoney.Reliability.Tests;

/// <summary>
/// The point of the outbox: the API keeps accepting transfers while Kafka is down, and the transfer completes
/// after Kafka is back. Kafka is frozen with <c>docker pause</c> (broker process stops answering, sockets stay open).
/// </summary>
[Trait("Category", "EndToEnd")]
public class KafkaOutageTests(StackFixture stack) : IClassFixture<StackFixture>
{
    [Fact]
    public async Task Transfer_is_accepted_while_kafka_is_paused_and_completes_after_unpause()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);

        // Warm-up so the services, producer and consumers are connected before the outage.
        var warm = await stack.PostTransferAsync(from, to, 1m);
        var warmId = (await warm.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("transferId").GetGuid();
        await stack.WaitForStatusAsync(warmId, "COMPLETED");

        await stack.PauseKafkaAsync();
        Guid transferId;
        try
        {
            var sw = Stopwatch.StartNew();
            var response = await stack.PostTransferAsync(from, to, 10m);
            sw.Stop();

            Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"POST took {sw.Elapsed} while Kafka was paused");
            transferId = (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("transferId").GetGuid();

            // Stay down longer than the producer's message timeout (15 s) so at least one send attempt fails for real.
            await Task.Delay(TimeSpan.FromSeconds(20));

            var unsent = await InfraFixture.ScalarAsync(stack.TransferCs,
                "SELECT count(*) FROM outbox_messages WHERE sent_at IS NULL AND event_type = 'TransferRequested' AND convert_from(payload, 'UTF8') LIKE @p",
                ("p", $"%{transferId:D}%"));
            Assert.Equal(1, unsent);
            Assert.Equal("PENDING", (await stack.GetTransferAsync(transferId)).GetProperty("status").GetString());
        }
        finally
        {
            await stack.UnpauseKafkaAsync();
        }

        // Consumers may need a rebalance after the freeze (session timeout), the relay backs off up to 30 s.
        var done = await stack.WaitForStatusAsync(transferId, "COMPLETED", TimeSpan.FromSeconds(180));
        Assert.Equal(JsonValueKind.Null, done.GetProperty("failureReason").ValueKind);
        Assert.Equal(89m, await stack.BalanceAsync(from));
        Assert.Equal(11m, await stack.BalanceAsync(to));

        await InfraFixture.PollAsync(
            () => InfraFixture.ScalarAsync(stack.TransferCs, "SELECT count(*) FROM outbox_messages WHERE sent_at IS NULL"),
            n => n == 0, TimeSpan.FromSeconds(60), "outbox drained");
    }
}
