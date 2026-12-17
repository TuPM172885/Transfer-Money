using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using StackExchange.Redis;

namespace TransferMoney.EndToEnd.Tests;

/// <summary>
/// POST /api/transfers + Idempotency-Key against real Redis, Postgres and Kafka. Every test uses its own accounts and counts
/// transfer rows by source account, so the shared stack needs no cleanup.
/// </summary>
[Collection(StackCollection.Name)]
[Trait("Category", "EndToEnd")]
public class IdempotencyTests(StackFixture stack)
{
    private static string NewKey() => "qa-" + Guid.NewGuid().ToString("N");

    private static string HashOf(Guid from, Guid to, decimal amount) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(
            string.Create(CultureInfo.InvariantCulture, $"{from:D}|{to:D}|{amount:F2}"))));

    private static async Task<Guid> TransferIdAsync(HttpResponseMessage r) =>
        (await r.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("transferId").GetGuid();

    [Fact]
    public async Task Same_key_twice_returns_the_same_transferId_replayed_and_creates_exactly_one_transfer()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var key = NewKey();
        var body = new { fromAccountId = from, toAccountId = to, amount = 5m };

        var first = await stack.Transfers.PostTransferAsync(body, key);
        var second = await stack.Transfers.PostTransferAsync(body, key);

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.False(first.Headers.Contains("Idempotent-Replayed"));
        Assert.Equal(HttpStatusCode.Accepted, second.StatusCode);
        Assert.Equal("true", Assert.Single(second.Headers.GetValues("Idempotent-Replayed")));
        var id = await TransferIdAsync(first);
        Assert.Equal(id, await TransferIdAsync(second));
        Assert.Equal(first.Headers.Location, second.Headers.Location);
        Assert.Equal(1, await stack.TransferCountAsync(from));

        var done = await stack.WaitForTerminalAsync(id);
        Assert.Equal("COMPLETED", done.GetProperty("status").GetString());
        Assert.Equal(95m, await stack.BalanceAsync(from)); // debited once, not twice
    }

    [Fact]
    public async Task Same_key_with_a_different_amount_is_422_and_no_second_transfer()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var key = NewKey();

        var first = await stack.Transfers.PostTransferAsync(new { fromAccountId = from, toAccountId = to, amount = 5m }, key);
        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        var second = await stack.Transfers.PostTransferAsync(new { fromAccountId = from, toAccountId = to, amount = 6m }, key);

        Assert.Equal(HttpStatusCode.UnprocessableEntity, second.StatusCode);
        Assert.Equal(1, await stack.TransferCountAsync(from));
    }

    [Fact]
    public async Task Same_key_with_amount_5_and_5_00_is_the_same_request()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var key = NewKey();

        var first = await stack.Transfers.SendAsync(Raw(from, to, "5", key));
        var second = await stack.Transfers.SendAsync(Raw(from, to, "5.00", key));

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, second.StatusCode);
        Assert.True(second.Headers.Contains("Idempotent-Replayed"));
        Assert.Equal(await TransferIdAsync(first), await TransferIdAsync(second));
        Assert.Equal(1, await stack.TransferCountAsync(from));
    }

    /// <summary>Hand-written JSON so the amount keeps its literal spelling ("5" vs "5.00").</summary>
    private static HttpRequestMessage Raw(Guid from, Guid to, string amountLiteral, string key)
    {
        var json = $$"""{"fromAccountId":"{{from}}","toAccountId":"{{to}}","amount":{{amountLiteral}}}""";
        var request = new HttpRequestMessage(HttpMethod.Post, "/api/transfers")
        {
            Content = new StringContent(json, Encoding.UTF8, "application/json"),
        };
        request.Headers.Add("Idempotency-Key", key);
        return request;
    }

    [Fact]
    public async Task Missing_key_is_400_and_no_transfer()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);

        var response = await stack.Transfers.PostTransferAsync(new { fromAccountId = from, toAccountId = to, amount = 5m }, omitKey: true);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await stack.TransferCountAsync(from));
    }

    [Theory]
    [InlineData(100, HttpStatusCode.Accepted)]
    [InlineData(101, HttpStatusCode.BadRequest)]
    public async Task Key_length_limit_is_100_characters(int length, HttpStatusCode expected)
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);

        var response = await stack.Transfers.PostTransferAsync(
            new { fromAccountId = from, toAccountId = to, amount = 1m }, new string('k', length - 36) + Guid.NewGuid());

        Assert.Equal(expected, response.StatusCode);
        Assert.Equal(expected == HttpStatusCode.Accepted ? 1 : 0, await stack.TransferCountAsync(from));
    }

    [Fact]
    public async Task In_progress_record_in_redis_is_409_and_no_transfer()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var key = NewKey();
        // What a request that claimed the key and has not finished (or crashed) leaves behind.
        var record = JsonSerializer.Serialize(new { state = "in-progress", requestHash = HashOf(from, to, 5m) });
        await stack.RedisDb.StringSetAsync($"idem:transfer:{key}", record, TimeSpan.FromMinutes(5));

        var response = await stack.Transfers.PostTransferAsync(new { fromAccountId = from, toAccountId = to, amount = 5m }, key);

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal(0, await stack.TransferCountAsync(from));
    }

    [Fact]
    public async Task Ten_parallel_posts_with_one_key_create_exactly_one_transfer()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var key = NewKey();
        var body = new { fromAccountId = from, toAccountId = to, amount = 5m };

        var responses = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => Task.Run(() => stack.Transfers.PostTransferAsync(body, key))));

        var ok = responses.Where(r => r.StatusCode == HttpStatusCode.Accepted).ToList();
        var conflicts = responses.Where(r => r.StatusCode == HttpStatusCode.Conflict).ToList();
        Assert.Equal(10, ok.Count + conflicts.Count);
        Assert.Single(ok, r => !r.Headers.Contains("Idempotent-Replayed"));
        Assert.Equal(1, await stack.TransferCountAsync(from));
        var ids = await Task.WhenAll(ok.Select(TransferIdAsync));
        Assert.Single(ids.Distinct());
    }

    [Fact]
    public async Task Redis_down_fails_closed_with_503_and_no_row_and_works_again_after_restart()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var key = NewKey();
        var body = new { fromAccountId = from, toAccountId = to, amount = 5m };

        await stack.StopRedisAsync();
        try
        {
            var down = await stack.Transfers.PostTransferAsync(body, key);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, down.StatusCode);
            Assert.Equal(0, await stack.TransferCountAsync(from));
        }
        finally
        {
            await stack.StartRedisAsync();
        }

        // The services reconnect in the background: poll instead of asserting on the first try.
        HttpResponseMessage? back = null;
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            back = await stack.Transfers.PostTransferAsync(body, key);
            if (back.StatusCode == HttpStatusCode.Accepted)
            {
                break;
            }

            await Task.Delay(500);
        }

        Assert.Equal(HttpStatusCode.Accepted, back!.StatusCode);
        Assert.Equal(1, await stack.TransferCountAsync(from));
    }
}
