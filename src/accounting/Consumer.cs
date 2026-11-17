// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Oteldemo;
using Microsoft.EntityFrameworkCore;
using System.Diagnostics;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;

namespace Accounting;

internal class DBContext : DbContext
{
    public DbSet<OrderEntity> Orders { get; set; }
    public DbSet<OrderItemEntity> CartItems { get; set; }
    public DbSet<ShippingEntity> Shipping { get; set; }

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {
        var connectionString = Environment.GetEnvironmentVariable("DB_CONNECTION_STRING");

        optionsBuilder.UseNpgsql(connectionString).UseSnakeCaseNamingConvention();
    }
}


internal class Consumer : IDisposable
{
    private const string TopicName = "orders";

    private ILogger _logger;
    private IConsumer<string, byte[]> _consumer;
    private bool _isListening;
    private readonly string? _dbConnectionString;
    private static readonly ActivitySource MyActivitySource = new("Accounting.Consumer");
    private static readonly HttpClient FlagdHttp = new() { Timeout = TimeSpan.FromMilliseconds(250) };
    private static readonly Dictionary<int, SemaphoreSlim> AccountingPools = new()
    {
        { 4, new SemaphoreSlim(4, 4) },
        { 2, new SemaphoreSlim(2, 2) },
        { 1, new SemaphoreSlim(1, 1) },
    };

    private static string ResolveFlagdLevel(string flagKey)
    {
        try
        {
            var host = Environment.GetEnvironmentVariable("FLAGD_HOST") ?? "flagd";
            var ofrepPort = Environment.GetEnvironmentVariable("FLAGD_OFREP_PORT") ?? "8016";
            using var req = new HttpRequestMessage(HttpMethod.Post, $"http://{host}:{ofrepPort}/ofrep/v1/evaluate/flags/{flagKey}")
            {
                Content = new StringContent("{\"context\":{}}", Encoding.UTF8, "application/json")
            };
            using var resp = FlagdHttp.Send(req);
            if (!resp.IsSuccessStatusCode) return "off";
            using var doc = JsonDocument.Parse(resp.Content.ReadAsStream());
            if (doc.RootElement.TryGetProperty("value", out var valEl))
            {
                if (valEl.ValueKind == JsonValueKind.String)
                {
                    var s = (valEl.GetString() ?? "").Trim().ToLowerInvariant();
                    if (s == "low" || s == "med" || s == "high") return s;
                    if (s == "on" || s == "true" || s == "1") return "med";
                }
                else if (valEl.ValueKind == JsonValueKind.True)
                {
                    return "med";
                }
            }
        }
        catch
        {
            // Offline/unconfigured flagd defaults cleanly to "off"
        }
        return "off";
    }

    public Consumer(ILogger<Consumer> logger)
    {
        _logger = logger;

        var servers = Environment.GetEnvironmentVariable("KAFKA_ADDR")
            ?? throw new InvalidOperationException("The KAFKA_ADDR environment variable is not set.");

        _consumer = BuildConsumer(servers);
        _consumer.Subscribe(TopicName);

       if (_logger.IsEnabled(LogLevel.Information))
       {
           _logger.LogInformation("Connecting to Kafka: {servers}", servers);
       }

        _dbConnectionString = Environment.GetEnvironmentVariable("DB_CONNECTION_STRING");
    }

    public void StartListening()
    {
        _isListening = true;

        try
        {
            while (_isListening)
            {
                try
                {
                    var consumeResult = _consumer.Consume();
                    // v5.0 Basis e6b (Orphan Root Burst, C#): strip incoming W3C traceparent context when accountingKafkaOrphanRoot is active
                    var orphanLvl = ResolveFlagdLevel("accountingKafkaOrphanRoot");
                    if (orphanLvl != "off")
                    {
                        Activity.Current = null;
                    }
                    using var activity = orphanLvl != "off"
                        ? MyActivitySource.StartActivity("order-consumed", ActivityKind.Consumer, parentContext: default)
                        : MyActivitySource.StartActivity("order-consumed", ActivityKind.Internal);
                    if (orphanLvl != "off")
                    {
                        activity?.SetTag("app.accounting.traceparent_stripped", orphanLvl);
                    }
                    ProcessMessage(consumeResult.Message, activity);
                }
                catch (ConsumeException e)
                {
                    if (_logger.IsEnabled(LogLevel.Error))
                    {
                        _logger.LogError(e, "Consume error: {reason}", e.Error.Reason);
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Closing consumer");

            _consumer.Close();
        }
    }

    private void ProcessMessage(Message<string, byte[]> message, Activity? parentActivity = null)
    {
        try
        {
            var order = OrderResult.Parser.ParseFrom(message.Value);
            Log.OrderReceivedMessage(_logger, order);

            // v5.0 Basis e4 (Hourglass, Anchor 4A C#): bound DB persistence semaphore width to {4, 2, 1}
            var poolLvl = ResolveFlagdLevel("accountingPoolExhaustion");
            SemaphoreSlim? acquiredPool = null;
            int holdMs = 0;
            if (poolLvl != "off")
            {
                int width = poolLvl == "low" ? 4 : (poolLvl == "high" ? 1 : 2);
                holdMs = poolLvl == "low" ? 160 : (poolLvl == "high" ? 750 : 380);
                var sem = AccountingPools[width];
                var sw = Stopwatch.StartNew();
                if (!sem.Wait(TimeSpan.FromMilliseconds(4500)))
                {
                    parentActivity?.SetStatus(ActivityStatusCode.Error, "accounting DB pool semaphore timeout");
                    return;
                }
                sw.Stop();
                parentActivity?.SetTag("app.pool.width", width);
                parentActivity?.SetTag("app.pool.wait_ms", sw.ElapsedMilliseconds);
                acquiredPool = sem;
            }
            try
            {
                if (holdMs > 0)
                {
                    Thread.Sleep(holdMs);
                }

                if (_dbConnectionString == null)
                {
                    return;
                }

            using var dbContext = new DBContext();
            var orderEntity = new OrderEntity
            {
                Id = order.OrderId
            };
            dbContext.Add(orderEntity);
            foreach (var item in order.Items)
            {
                var orderItem = new OrderItemEntity
                {
                    ItemCostCurrencyCode = item.Cost.CurrencyCode,
                    ItemCostUnits = item.Cost.Units,
                    ItemCostNanos = item.Cost.Nanos,
                    ProductId = item.Item.ProductId,
                    Quantity = item.Item.Quantity,
                    OrderId = order.OrderId
                };

                dbContext.Add(orderItem);
            }

            var shipping = new ShippingEntity
            {
                ShippingTrackingId = order.ShippingTrackingId,
                ShippingCostCurrencyCode = order.ShippingCost.CurrencyCode,
                ShippingCostUnits = order.ShippingCost.Units,
                ShippingCostNanos = order.ShippingCost.Nanos,
                StreetAddress = order.ShippingAddress.StreetAddress,
                City = order.ShippingAddress.City,
                State = order.ShippingAddress.State,
                Country = order.ShippingAddress.Country,
                ZipCode = order.ShippingAddress.ZipCode,
                OrderId = order.OrderId
            };
                dbContext.Add(shipping);
                dbContext.SaveChanges();
            }
            finally
            {
                acquiredPool?.Release();
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Order parsing failed:");
        }
    }

    private static IConsumer<string, byte[]> BuildConsumer(string servers)
    {
        var conf = new ConsumerConfig
        {
            GroupId = $"accounting",
            BootstrapServers = servers,
            // https://github.com/confluentinc/confluent-kafka-dotnet/tree/07de95ed647af80a0db39ce6a8891a630423b952#basic-consumer-example
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        return new ConsumerBuilder<string, byte[]>(conf)
            .Build();
    }

    public void Dispose()
    {
        _isListening = false;
        _consumer?.Dispose();
    }
}
