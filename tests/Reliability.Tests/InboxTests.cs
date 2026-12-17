using TransferMoney.Shared.Inbox;

namespace TransferMoney.Reliability.Tests;

[Trait("Category", "Integration")]
public class InboxTests(InfraFixture infra) : IClassFixture<InfraFixture>
{
    [Fact]
    public async Task Same_event_and_group_is_new_first_then_duplicate()
    {
        var cs = await infra.CreateAccountDatabaseAsync();
        var eventId = Guid.NewGuid();

        // Within one transaction.
        await using (var db = InfraFixture.NewAccountContext(cs))
        {
            await using var tx = await db.Database.BeginTransactionAsync();
            var inbox = new EfInbox<TransferMoney.AccountService.Data.AccountDbContext>(db);
            Assert.True(await inbox.TryMarkProcessedAsync(eventId, "group-a", default));
            Assert.False(await inbox.TryMarkProcessedAsync(eventId, "group-a", default));
            await tx.CommitAsync();
        }

        // And again from a later, separate transaction (the committed row is seen).
        await using (var db = InfraFixture.NewAccountContext(cs))
        {
            await using var tx = await db.Database.BeginTransactionAsync();
            var inbox = new EfInbox<TransferMoney.AccountService.Data.AccountDbContext>(db);
            Assert.False(await inbox.TryMarkProcessedAsync(eventId, "group-a", default));
            await tx.RollbackAsync();
        }

        Assert.Equal(1, await InfraFixture.ScalarAsync(cs, "SELECT count(*) FROM processed_messages WHERE event_id = @e", ("e", eventId)));
    }

    [Fact]
    public async Task Same_event_in_a_different_group_is_new()
    {
        var cs = await infra.CreateAccountDatabaseAsync();
        var eventId = Guid.NewGuid();

        await using var db = InfraFixture.NewAccountContext(cs);
        await using var tx = await db.Database.BeginTransactionAsync();
        var inbox = new EfInbox<TransferMoney.AccountService.Data.AccountDbContext>(db);

        Assert.True(await inbox.TryMarkProcessedAsync(eventId, "group-a", default));
        Assert.True(await inbox.TryMarkProcessedAsync(eventId, "group-b", default));
        await tx.CommitAsync();

        Assert.Equal(2, await InfraFixture.ScalarAsync(cs, "SELECT count(*) FROM processed_messages WHERE event_id = @e", ("e", eventId)));
    }

    [Fact]
    public async Task Rolled_back_mark_is_forgotten_so_the_event_is_new_again()
    {
        var cs = await infra.CreateAccountDatabaseAsync();
        var eventId = Guid.NewGuid();

        await using (var db = InfraFixture.NewAccountContext(cs))
        {
            await using var tx = await db.Database.BeginTransactionAsync();
            Assert.True(await new EfInbox<TransferMoney.AccountService.Data.AccountDbContext>(db).TryMarkProcessedAsync(eventId, "g", default));
            await tx.RollbackAsync();
        }

        await using (var db = InfraFixture.NewAccountContext(cs))
        {
            await using var tx = await db.Database.BeginTransactionAsync();
            Assert.True(await new EfInbox<TransferMoney.AccountService.Data.AccountDbContext>(db).TryMarkProcessedAsync(eventId, "g", default));
            await tx.CommitAsync();
        }
    }

    [Fact]
    public async Task Throws_without_a_transaction_and_writes_nothing()
    {
        var cs = await infra.CreateAccountDatabaseAsync();
        var eventId = Guid.NewGuid();

        await using var db = InfraFixture.NewAccountContext(cs);
        var inbox = new EfInbox<TransferMoney.AccountService.Data.AccountDbContext>(db);

        await Assert.ThrowsAsync<InvalidOperationException>(() => inbox.TryMarkProcessedAsync(eventId, "g", default));
        Assert.Equal(0, await InfraFixture.ScalarAsync(cs, "SELECT count(*) FROM processed_messages"));
    }
}
