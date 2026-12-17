using Microsoft.EntityFrameworkCore;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;
using TransferMoney.TransferService.Data;
using TransferMoney.TransferService.Domain;

namespace TransferMoney.TransferService.Api;

public sealed record CreateTransferRequest(Guid FromAccountId, Guid ToAccountId, decimal Amount);

/// <summary>Body of 202 Accepted: the transfer is only started, the saga finishes asynchronously.</summary>
public sealed record TransferAcceptedResponse(Guid TransferId, string Status);

public sealed record TransferResponse(
    Guid Id,
    Guid FromAccountId,
    Guid ToAccountId,
    decimal Amount,
    string Status,
    string? FailureReason,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt)
{
    public static TransferResponse From(Transfer t) =>
        new(t.Id, t.FromAccountId, t.ToAccountId, t.Amount, t.Status.ToName(), t.FailureReason, t.CreatedAt, t.UpdatedAt);
}

public static class TransferEndpoints
{
    private const int DefaultLimit = 50;
    private const int MaxLimit = 200;

    // numeric(18,2) holds at most 16 digits before the decimal point.
    private const decimal MaxAmount = 9_999_999_999_999_999.99m;

    public static IEndpointRouteBuilder MapTransferEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/transfers");
        group.MapPost("/", CreateAsync);
        group.MapGet("/{id:guid}", GetAsync).WithName("GetTransfer");
        group.MapGet("/", ListAsync);
        return app;
    }

    private static async Task<IResult> CreateAsync(
        CreateTransferRequest request,
        TransferDbContext db,
        IEventPublisher publisher,
        ILoggerFactory loggerFactory)
    {
        var logger = loggerFactory.CreateLogger(typeof(TransferEndpoints));
        var errors = Validate(request);
        if (errors.Count > 0)
        {
            return Results.ValidationProblem(errors);
        }

        var now = DateTimeOffset.UtcNow;
        var transfer = new Transfer
        {
            // Version 7 GUIDs are time-ordered: friendlier for the primary key index than random v4.
            Id = Guid.CreateVersion7(),
            FromAccountId = request.FromAccountId,
            ToAccountId = request.ToAccountId,
            Amount = request.Amount,
            Status = TransferStatus.Pending,
            CreatedAt = now,
            UpdatedAt = now,
        };

        db.Transfers.Add(transfer);
        await db.SaveChangesAsync();

        var evt = new TransferRequested
        {
            CorrelationId = transfer.Id, // correlationId = transferId for the whole saga
            FromAccountId = transfer.FromAccountId,
            ToAccountId = transfer.ToAccountId,
            Amount = transfer.Amount,
        };

        // DUAL WRITE (phase 2 limitation, on purpose): SaveChanges above and Publish below are two separate
        // operations with no shared transaction. If the process dies between them, the transfer stays PENDING
        // forever and Account Service never hears about it. Phase 3 fixes this with the transactional outbox:
        // the event is inserted into outbox_messages in the same DB transaction as the transfer row.
        try
        {
            // Key = fromAccountId: all debits of one account land on the same partition of transfer.requested,
            // so Account Service processes them in the order they were requested (ADR 0001 section 3).
            // CancellationToken.None: a client disconnect must not abandon a publish half-way.
            await publisher.PublishAsync(evt, transfer.FromAccountId, CancellationToken.None);
        }
        catch (Exception ex)
        {
            // Best effort: mark the transfer FAILED so it does not look in progress. Caveat: a timed-out
            // publish may still have reached the broker. Account Service would then debit and we would ignore
            // the late AccountDebited (FAILED is absorbing) - another dual-write problem the outbox removes.
            logger.LogError(ex, "Publishing TransferRequested for transfer {TransferId} failed", transfer.Id);
            await db.Transfers
                .Where(t => t.Id == transfer.Id && t.Status == TransferStatus.Pending)
                .ExecuteUpdateAsync(s => s
                    .SetProperty(t => t.Status, TransferStatus.Failed)
                    .SetProperty(t => t.FailureReason, "publish failed")
                    .SetProperty(t => t.UpdatedAt, DateTimeOffset.UtcNow));

            return Results.Problem(
                title: "Transfer could not be started",
                detail: "Kafka is unavailable. The transfer was marked FAILED; try again later.",
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }

        logger.LogInformation("Transfer {TransferId} accepted: {From} -> {To}, {Amount}",
            transfer.Id, transfer.FromAccountId, transfer.ToAccountId, transfer.Amount);

        // 202, not 201: the money has not moved yet. The client polls the Location (or waits for SignalR later).
        return Results.AcceptedAtRoute("GetTransfer", new { id = transfer.Id },
            new TransferAcceptedResponse(transfer.Id, transfer.Status.ToName()));
    }

    private static async Task<IResult> GetAsync(Guid id, TransferDbContext db, CancellationToken ct)
    {
        var transfer = await db.Transfers.AsNoTracking().SingleOrDefaultAsync(t => t.Id == id, ct);
        return transfer is null ? Results.NotFound() : Results.Ok(TransferResponse.From(transfer));
    }

    private static async Task<IResult> ListAsync(TransferDbContext db, Guid? accountId, int? limit, CancellationToken ct)
    {
        var take = Math.Clamp(limit ?? DefaultLimit, 1, MaxLimit);

        var query = db.Transfers.AsNoTracking();
        if (accountId is { } id)
        {
            query = query.Where(t => t.FromAccountId == id || t.ToAccountId == id);
        }

        var transfers = await query
            .OrderByDescending(t => t.CreatedAt)
            .ThenByDescending(t => t.Id)
            .Take(take)
            .ToListAsync(ct);

        return Results.Ok(transfers.Select(TransferResponse.From));
    }

    private static Dictionary<string, string[]> Validate(CreateTransferRequest request)
    {
        var errors = new Dictionary<string, string[]>();

        if (request.FromAccountId == Guid.Empty)
        {
            errors["fromAccountId"] = ["Required."];
        }

        if (request.ToAccountId == Guid.Empty)
        {
            errors["toAccountId"] = ["Required."];
        }

        if (request.FromAccountId != Guid.Empty && request.FromAccountId == request.ToAccountId)
        {
            errors["toAccountId"] = ["Must be different from fromAccountId."];
        }

        if (request.Amount <= 0)
        {
            errors["amount"] = ["Must be greater than 0."];
        }
        else if (decimal.Round(request.Amount, 2) != request.Amount)
        {
            errors["amount"] = ["At most 2 decimal places."];
        }
        else if (request.Amount > MaxAmount)
        {
            errors["amount"] = ["Too large."];
        }

        return errors;
    }
}
