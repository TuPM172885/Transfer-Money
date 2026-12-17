using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

namespace TransferMoney.EndToEnd.Tests;

/// <summary>Cache-aside of GET /api/accounts/{id} (X-Cache header) against real Redis.</summary>
[Collection(StackCollection.Name)]
[Trait("Category", "EndToEnd")]
public class CacheTests(StackFixture stack)
{
    private async Task<(HttpResponseMessage Response, decimal Balance)> GetAsync(Guid id)
    {
        var response = await stack.Accounts.GetAsync($"/api/accounts/{id}");
        var json = await response.Content.ReadFromJsonAsync<JsonElement>();
        return (response, json.GetProperty("balance").GetDecimal());
    }

    private static string XCache(HttpResponseMessage r) => Assert.Single(r.Headers.GetValues("X-Cache"));

    [Fact]
    public async Task Get_account_is_a_miss_and_then_a_hit()
    {
        var id = await stack.NewAccountAsync(42m);

        var (first, b1) = await GetAsync(id);
        var (second, b2) = await GetAsync(id);

        Assert.Equal("MISS", XCache(first));
        Assert.Equal("HIT", XCache(second));
        Assert.Equal(42m, b1);
        Assert.Equal(42m, b2);
    }

    [Fact]
    public async Task Completed_transfer_evicts_both_accounts_and_the_next_read_has_the_new_balance()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(10m);
        await GetAsync(from); // warm both entries
        await GetAsync(to);
        Assert.Equal("HIT", XCache((await GetAsync(from)).Response));
        Assert.Equal("HIT", XCache((await GetAsync(to)).Response));

        var transferId = await stack.CreateTransferAsync(from, to, 30m);
        Assert.Equal("COMPLETED", (await stack.WaitForTerminalAsync(transferId)).GetProperty("status").GetString());

        var (rFrom, bFrom) = await GetAsync(from);
        var (rTo, bTo) = await GetAsync(to);
        Assert.Equal("MISS", XCache(rFrom));
        Assert.Equal(70m, bFrom);
        Assert.Equal("MISS", XCache(rTo));
        Assert.Equal(40m, bTo);
        Assert.Equal("HIT", XCache((await GetAsync(from)).Response));
    }

    [Fact]
    public async Task Get_account_still_works_from_the_database_while_redis_is_down()
    {
        var id = await stack.NewAccountAsync(77m);
        await GetAsync(id); // cached

        await stack.StopRedisAsync();
        try
        {
            var (response, balance) = await GetAsync(id);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("MISS", XCache(response));
            Assert.Equal(77m, balance);
        }
        finally
        {
            await stack.StartRedisAsync();
        }
    }
}
