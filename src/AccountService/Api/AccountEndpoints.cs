using Microsoft.EntityFrameworkCore;
using TransferMoney.AccountService.Data;

namespace TransferMoney.AccountService.Api;

public sealed record AccountResponse(Guid Id, string OwnerName, decimal Balance, string Status, int Version, DateTimeOffset UpdatedAt);

public sealed record LedgerEntryResponse(Guid Id, Guid AccountId, Guid TransferId, decimal Amount, string Type, DateTimeOffset CreatedAt);

public sealed record CreateAccountRequest(string? OwnerName, decimal InitialBalance);

/// <summary>Read API for balances and ledger, plus account creation. Balances are only changed by the Kafka consumers.</summary>
public static class AccountEndpoints
{
    public static IEndpointRouteBuilder MapAccountEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/accounts");

        group.MapGet("/", async (AccountDbContext db, CancellationToken ct) =>
        {
            var accounts = await db.Accounts.AsNoTracking().OrderBy(a => a.OwnerName).ToListAsync(ct);
            return Results.Ok(accounts.Select(ToResponse));
        });

        // TODO phase 5: cache-aside in Redis (docs/PLAN.md section 6).
        group.MapGet("/{id:guid}", async (Guid id, AccountDbContext db, CancellationToken ct) =>
        {
            var account = await db.Accounts.AsNoTracking().SingleOrDefaultAsync(a => a.Id == id, ct);
            return account is null ? Results.NotFound() : Results.Ok(ToResponse(account));
        });

        group.MapGet("/{id:guid}/ledger", async (Guid id, AccountDbContext db, CancellationToken ct) =>
        {
            if (!await db.Accounts.AnyAsync(a => a.Id == id, ct))
            {
                return Results.NotFound();
            }

            var entries = await db.LedgerEntries.AsNoTracking()
                .Where(e => e.AccountId == id)
                .OrderByDescending(e => e.CreatedAt)
                .ToListAsync(ct);
            return Results.Ok(entries.Select(e => new LedgerEntryResponse(
                e.Id, e.AccountId, e.TransferId, e.Amount, e.Type.ToString().ToUpperInvariant(), e.CreatedAt)));
        });

        group.MapPost("/", async (CreateAccountRequest request, AccountDbContext db, CancellationToken ct) =>
        {
            var errors = Validate(request);
            if (errors.Count > 0)
            {
                return Results.ValidationProblem(errors);
            }

            // Kept simple: the initial balance is written directly, without a ledger entry
            // (ledger rows always belong to a transfer).
            var account = new Account
            {
                Id = Guid.NewGuid(),
                OwnerName = request.OwnerName!.Trim(),
                Balance = request.InitialBalance,
                Status = AccountStatus.Active,
                UpdatedAt = DateTimeOffset.UtcNow,
            };
            db.Accounts.Add(account);
            await db.SaveChangesAsync(ct);

            return Results.Created($"/api/accounts/{account.Id}", ToResponse(account));
        });

        return app;
    }

    private static Dictionary<string, string[]> Validate(CreateAccountRequest request)
    {
        var errors = new Dictionary<string, string[]>();
        if (string.IsNullOrWhiteSpace(request.OwnerName))
        {
            errors["ownerName"] = ["Owner name is required."];
        }
        else if (request.OwnerName.Trim().Length > 200)
        {
            errors["ownerName"] = ["Owner name must be at most 200 characters."];
        }

        if (request.InitialBalance < 0)
        {
            errors["initialBalance"] = ["Initial balance must not be negative."];
        }
        else if (decimal.Round(request.InitialBalance, 2) != request.InitialBalance)
        {
            errors["initialBalance"] = ["Initial balance must have at most 2 decimal places."];
        }
        else if (request.InitialBalance >= 10_000_000_000_000_000m)
        {
            errors["initialBalance"] = ["Initial balance is too large for numeric(18,2)."];
        }

        return errors;
    }

    private static AccountResponse ToResponse(Account a) =>
        new(a.Id, a.OwnerName, a.Balance, a.Status.ToString().ToUpperInvariant(), a.Version, a.UpdatedAt);
}
