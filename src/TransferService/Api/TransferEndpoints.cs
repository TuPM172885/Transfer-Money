using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Outbox;
using TransferMoney.TransferService.Data;
using TransferMoney.TransferService.Domain;
using TransferMoney.TransferService.Experiments;
using TransferMoney.TransferService.Idempotency;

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

    public const string IdempotencyKeyHeader = "Idempotency-Key";
    public const string IdempotentReplayedHeader = "Idempotent-Replayed";
    private const int MaxIdempotencyKeyLength = 100;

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
        [FromHeader(Name = IdempotencyKeyHeader)] string? idempotencyKey,
        HttpContext http,
        LinkGenerator links,
        IdempotencyStore idempotency,
        TransferDbContext db,
        IOutbox outbox,
        IOptions<ExperimentOptions> experiments,
        ILoggerFactory loggerFactory)
    {
        var logger = loggerFactory.CreateLogger(typeof(TransferEndpoints));
        var errors = Validate(request);
        if (string.IsNullOrEmpty(idempotencyKey) || idempotencyKey.Length > MaxIdempotencyKeyLength)
        {
            errors[IdempotencyKeyHeader] = [$"Header required, 1..{MaxIdempotencyKeyLength} characters."];
        }

        if (errors.Count > 0)
        {
            return Results.ValidationProblem(errors);
        }

        // 1. Claim the idempotency key in Redis BEFORE doing any work (see IdempotencyStore for the guarantees).
        var requestHash = HashOf(request);
        IdempotencyResult claim;
        try
        {
            claim = await idempotency.TryBeginAsync(idempotencyKey!, requestHash);
        }
        catch (Exception ex) when (RedisFailures.IsRedisFailure(ex))
        {
            // Timeouts (hung Redis) count as unavailable too. Fail CLOSED: without the guard we cannot tell a retry from a new request, and a duplicate transfer
            // moves real money twice. Refusing (503, client retries later with the same key) is the safe side.
            // Reads (GET) do not need Redis and keep working.
            logger.LogWarning(ex, "Redis unavailable, refusing transfer request with Idempotency-Key {Key}", idempotencyKey);
            return Results.Problem(statusCode: StatusCodes.Status503ServiceUnavailable,
                title: "Idempotency store unavailable, retry later with the same Idempotency-Key.");
        }

        switch (claim.Outcome)
        {
            case IdempotencyOutcome.Replay:
                var stored = claim.Record!;
                logger.LogInformation("Idempotent replay of transfer {TransferId} for key {Key}", stored.TransferId, idempotencyKey);
                http.Response.Headers[IdempotentReplayedHeader] = "true";
                return new ReplayResult(
                    Results.Json(stored.Body, statusCode: stored.Status ?? StatusCodes.Status202Accepted),
                    stored.Location);
            case IdempotencyOutcome.InProgress:
                return Results.Problem(statusCode: StatusCodes.Status409Conflict,
                    title: "A request with this Idempotency-Key is still being processed.");
            case IdempotencyOutcome.PayloadMismatch:
                return Results.Problem(statusCode: StatusCodes.Status422UnprocessableEntity,
                    title: "Idempotency-Key was already used with a different request body.");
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

        var evt = new TransferRequested
        {
            CorrelationId = transfer.Id, // correlationId = transferId for the whole saga
            FromAccountId = transfer.FromAccountId,
            ToAccountId = transfer.ToAccountId,
            Amount = transfer.Amount,
        };

        // Transactional outbox: the transfer row and the TransferRequested event are written in ONE DB transaction.
        // Both exist or neither does, so a crash can no longer leave a PENDING transfer whose event was never sent.
        // Kafka is not touched here at all: OutboxPublisher sends the event right after the commit, and if Kafka is
        // down it keeps retrying until it is back. The API therefore answers 202 even while Kafka is unavailable.
        // (One SaveChanges with two INSERTs would also be atomic; the explicit transaction makes the boundary visible.)
        //
        // Set right before COMMIT is sent. A failure after this point is ambiguous: the connection may have dropped
        // AFTER Postgres applied the commit, so the transfer may exist even though we got an exception.
        var commitAttempted = false;
        try
        {
            await using var tx = await db.Database.BeginTransactionAsync();
            db.Transfers.Add(transfer);

            // Key = fromAccountId: all debits of one account land on the same partition of transfer.requested,
            // so Account Service processes them in the order they were requested (ADR 0001 section 3).
            // EXPERIMENT ONLY (Experiments:RandomTransferRequestedKey, PLAN 10.3 variant A): a random key breaks that order.
            var key = experiments.Value.RandomTransferRequestedKey ? Guid.NewGuid() : transfer.FromAccountId;
            outbox.Add(evt, key);

            await db.SaveChangesAsync();
            commitAttempted = true;
            await tx.CommitAsync();
        }
        catch when (!commitAttempted)
        {
            // Failed before COMMIT, so nothing was committed: free the key so the client can retry with it right
            // away. If even this fails, the claim expires after its TTL (until then retries get 409, never a duplicate).
            // If the commit WAS attempted, this filter is false and the claim stays in place on purpose: releasing it
            // after an ambiguous commit could let a retry create a duplicate transfer. Retries get 409 until the TTL.
            try
            {
                await idempotency.ReleaseAsync(idempotencyKey!);
            }
            catch (Exception ex) when (RedisFailures.IsRedisFailure(ex))
            {
                logger.LogWarning(ex, "Could not release Idempotency-Key {Key}", idempotencyKey);
            }

            throw;
        }

        logger.LogInformation("Transfer {TransferId} accepted: {From} -> {To}, {Amount}",
            transfer.Id, transfer.FromAccountId, transfer.ToAccountId, transfer.Amount);

        // 202, not 201: the money has not moved yet. The client polls the Location (or waits for SignalR later).
        var body = new TransferAcceptedResponse(transfer.Id, transfer.Status.ToName());
        var location = links.GetUriByName(http, "GetTransfer", new { id = transfer.Id })
            ?? $"/api/transfers/{transfer.Id}";

        // 2. After the commit: store the response so retries get exactly the same answer.
        // Failing here must not fail the request: the transfer IS created. The key just stays "in-progress"
        // (retries get 409 until the TTL), which is still no duplicate.
        try
        {
            await idempotency.CompleteAsync(idempotencyKey!, new IdempotencyRecord(
                IdempotencyRecord.Completed, requestHash, transfer.Id, StatusCodes.Status202Accepted, location, body));
        }
        catch (Exception ex) when (RedisFailures.IsRedisFailure(ex))
        {
            // Best-effort: any Redis failure (including a timeout) is logged and the 202 still goes out.
            logger.LogWarning(ex, "Transfer {TransferId} created but Idempotency-Key {Key} could not be marked completed",
                transfer.Id, idempotencyKey);
        }

        return Results.Accepted(location, body);
    }

    /// <summary>
    /// Fingerprint of the payload, to detect a key reused with another body. Built from the validated values
    /// (amount always with 2 decimals) so 100 and 100.00 count as the same request.
    /// </summary>
    private static string HashOf(CreateTransferRequest r)
    {
        var canonical = string.Create(CultureInfo.InvariantCulture,
            $"{r.FromAccountId:D}|{r.ToAccountId:D}|{r.Amount:F2}");
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
    }

    /// <summary>Stored response + its Location header (Results.Json alone cannot set Location).</summary>
    private sealed class ReplayResult(IResult inner, string? location) : IResult
    {
        public Task ExecuteAsync(HttpContext httpContext)
        {
            if (location is not null)
            {
                httpContext.Response.Headers.Location = location;
            }

            return inner.ExecuteAsync(httpContext);
        }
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
