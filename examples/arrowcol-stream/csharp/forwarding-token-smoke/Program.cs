using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Arrowcol.Dmv;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Logging;

// End-to-end smoke for WindowsLocalRuntime.ForwardingTokenProvider with the packaged Windows runtime. A token gate,
// standing in for an authenticating front end such as MISE, admits only the current bearer token to a downstream
// collector. Batches stay buffered while the provider fails, returns a wrong token or the identity is refused, are
// delivered once that recovers, and keep flowing as the token rotates: after a rejection (including one only a
// cache-bypassing forced refresh resolves) and ahead of expiry.
const string CpuId = "sqlserver_dmv_v2.sqlserver_cpu_utilization";
const string GateUrl = "http://127.0.0.1:42400";
var clock = Stopwatch.StartNew();
var lines = new ConcurrentQueue<string>();
var work = Path.Combine(Path.GetTempPath(), $"arrowcol token smoke {Guid.NewGuid():N}");
var down = Path.Combine(work, "downstream");
var runtimeDirectory = Path.Combine(AppContext.BaseDirectory, WindowsLocalRuntime.RuntimeFolder);
using var http = new HttpClient(new SocketsHttpHandler { UseProxy = false }) { Timeout = TimeSpan.FromSeconds(10) };
var catalog = DmvCatalog.LoadPackaged();
var provider = new TokenProvider();
var gate = new TokenGate();
var tokens = new List<string>();
var expected = 0L;
var succeeded = false;
try
{
    Directory.CreateDirectory(work);
    var authenticated = ForwardConfig("authenticated.yaml", Path.Combine(work, "root"), auth: true);
    var plain = ForwardConfig("plain.yaml", Path.Combine(work, "root"), auth: false);
    await RejectedAsync("auth: sdk_pipe without ForwardingTokenProvider",
        new(Path.Combine(work, "reject-config")) { Catalog = catalog, CollectorConfigPath = authenticated });
    await RejectedAsync("ForwardingTokenProvider without auth: sdk_pipe",
        new(Path.Combine(work, "reject-provider")) { Catalog = catalog, CollectorConfigPath = plain, ForwardingTokenProvider = provider.ProvideAsync });

    var downstream = await StartDownstreamAsync();
    try
    {
        await using var proxy = await StartGateAsync();
        var tokenA = Track("a");
        gate.Expected = tokenA;
        await ProbeGateAsync(tokenA);

        await using var runtime = await WindowsLocalRuntime.StartAsync(new(Path.Combine(work, "root"))
        {
            Catalog = catalog,
            CollectorConfigPath = authenticated,
            ForwardingTokenProvider = provider.ProvideAsync,
            ForwardingTokenTimeout = TimeSpan.FromSeconds(5),
            Log = Log,
        });

        provider.Set(null);
        await WriteAsync(runtime, 3);
        await WaitAsync("the failing provider to be retried", () => provider.Calls >= 2);
        Require(gate.Accepted + gate.Rejected == 0, "a request reached the gate without a token");
        Require(DownstreamRows() == 0, "rows were delivered without a token");
        Log($"provider failing: {provider.Calls} calls, nothing sent, rows stay buffered");

        provider.Set(Track("wrong"));
        await WaitAsync("the wrong token to be rejected after a forced refresh", () => gate.Rejected >= 2 && provider.ForcedCalls >= 1);
        Require(DownstreamRows() == 0, "rows were delivered with a wrong token");
        Log($"wrong token: {gate.Rejected} rejections, {provider.ForcedCalls} forced refreshes, rows stay buffered");

        provider.Set(tokenA);
        await DownstreamRowsAsync(expected);
        Log("right token: the buffered rows were delivered");

        var tokenB = Track("b");
        gate.Expected = tokenB;
        provider.Set(tokenB, TimeSpan.FromSeconds(40));
        var (rejected, forced) = (gate.Rejected, provider.ForcedCalls);
        await WriteAsync(runtime, 7);
        await DownstreamRowsAsync(expected);
        Require(gate.Rejected == rejected + 1 && provider.ForcedCalls == forced + 1,
            $"expected one rejection and one forced refresh, saw {gate.Rejected - rejected} and {provider.ForcedCalls - forced}");
        Log("rotation after rejection: one 401, one forced refresh, then delivered");

        // B lives 40s, so the collector replaces it 20s after issue without waiting for a rejection.
        var due = provider.LastIssued + TimeSpan.FromSeconds(22) - DateTimeOffset.UtcNow;
        if (due > TimeSpan.Zero) await Task.Delay(due);
        var tokenC = Track("c");
        gate.Expected = tokenC;
        provider.Set(tokenC);
        (rejected, forced) = (gate.Rejected, provider.ForcedCalls);
        var calls = provider.Calls;
        await WriteAsync(runtime, 5);
        await DownstreamRowsAsync(expected);
        Require(gate.Rejected == rejected && provider.ForcedCalls == forced && provider.Calls > calls,
            "the token was not refreshed ahead of expiry");
        Log("rotation ahead of expiry: refreshed with no rejection");

        // The downstream now wants D while the provider's cache still returns C, as MSAL does until its own refresh:
        // only the forced refresh after the 401, which bypasses the cache, obtains D.
        var tokenD = Track("d");
        gate.Expected = tokenD;
        provider.Set(tokenC, refresh: tokenD);
        (rejected, forced) = (gate.Rejected, provider.ForcedCalls);
        await WriteAsync(runtime, 4);
        await DownstreamRowsAsync(expected);
        Require(gate.Rejected == rejected + 1 && provider.ForcedCalls == forced + 1,
            $"expected one 401 resolved by one forced refresh, saw {gate.Rejected - rejected} and {provider.ForcedCalls - forced}");
        Log("401 resolved by a force-refreshed token that bypassed the provider's cache");

        // The downstream refuses the identity (403): rows stay buffered without forcing refreshes until it is authorized.
        provider.Set(tokenD);
        gate.Deny = true;
        (var denied, forced) = (gate.Denied, provider.ForcedCalls);
        await WriteAsync(runtime, 6);
        await WaitAsync("the refused identity to be retried", () => gate.Denied >= denied + 2);
        Require(DownstreamRows() == expected - 6, "rows were delivered while the identity was refused");
        Require(provider.ForcedCalls == forced, "a 403 forced a token refresh");
        Log($"403: {gate.Denied - denied} refusals retried by durable_buffer, rows stay buffered");
        gate.Deny = false;
        await DownstreamRowsAsync(expected);
        Log("403 resolved: the buffered rows were delivered once the identity was authorized");

        await runtime.StopAsync();
        await runtime.Completion;
        calls = provider.Calls;
        await Task.Delay(TimeSpan.FromSeconds(1));
        Require(provider.Calls == calls, "the provider was called after StopAsync");
        Require(Forced() == provider.ForcedCalls, $"the SDK logged {Forced()} forced refreshes, the provider saw {provider.ForcedCalls}");
        Log("collector drained and stopped; the token pipe is closed");
    }
    finally
    {
        await StopDownstreamAsync(downstream);
    }
    Require(DownstreamRows() == expected, $"downstream Delta holds {DownstreamRows()} rows, expected {expected}");
    var logs = Directory.EnumerateFiles(work, "*.log*", SearchOption.AllDirectories).Select(File.ReadAllText).Concat(lines).ToList();
    Require(logs.All(text => tokens.All(token => !text.Contains(token, StringComparison.Ordinal))), "a token appears in a log");
    Log($"OK: {expected} rows forwarded through the token gate; {logs.Count} logs contain no token");
    succeeded = true;
}
finally
{
    if (succeeded)
    {
        for (var attempt = 0; Directory.Exists(work); attempt++)
        {
            try { Directory.Delete(work, recursive: true); }
            catch (IOException) when (attempt < 20) { await Task.Delay(500); }
        }
    }
    else Console.Error.WriteLine($"Kept {work} for inspection");
}

void Log(string message)
{
    lines.Enqueue(message);
    Console.WriteLine($"[{clock.Elapsed.TotalSeconds,6:0.0}s] {message}");
}

int Forced() => lines.Count(line => line.Contains("requested a new forwarding token", StringComparison.Ordinal));

string Track(string label)
{
    var token = $"e2e-{label}.{Convert.ToHexString(RandomNumberGenerator.GetBytes(24))}";
    tokens.Add(token);
    return token;
}

static void Require(bool condition, string failure)
{
    if (!condition) throw new InvalidOperationException(failure);
}

async Task WaitAsync(string what, Func<bool> condition)
{
    var start = Stopwatch.StartNew();
    while (!condition())
    {
        if (start.Elapsed > TimeSpan.FromSeconds(90)) throw new TimeoutException($"timed out waiting for {what}");
        await Task.Delay(250);
    }
}

async Task RejectedAsync(string what, WindowsLocalRuntimeOptions options)
{
    try
    {
        await (await WindowsLocalRuntime.StartAsync(options)).DisposeAsync();
    }
    catch (InvalidDataException error)
    {
        Log($"{what} rejected at start: {error.Message}");
        return;
    }
    throw new InvalidOperationException($"{what} was not rejected");
}

string ForwardConfig(string name, string root, bool auth)
{
    var path = Path.Combine(work, name);
    var credentials = auth ? "\n              auth:\n                type: bearer\n                source: sdk_pipe" : "";
    File.WriteAllText(path, $$"""
        version: otel_dataflow/v1
        engine:
          custom:
            dfe_host:
              shutdown_drain_timeout_seconds: 60
          http_admin:
            bind_address: '127.0.0.1:32312'
        policies:
          resources:
            core_allocation:
              type: core_count
              count: 1
        groups:
          arrowcol:
            pipelines:
              ingest:
                nodes:
                  flight:
                    type: receiver:arrow_flight
                    config:
                      listening_addr: '127.0.0.1:32310'
                      admin_listening_addr: '127.0.0.1:32311'
                      native_quiver: true
                      catalog:
                        type: remote
                        endpoint: 'http://127.0.0.1:8817'
                      routing:
                        type: standalone
                      registration:
                        instance_key: token-smoke
                        flight_endpoint: '127.0.0.1:32310'
                        max_concurrent_streams: 128
                        registration_ttl: 30s
                        buffered_bytes_limit: 134217728
                        buffered_rows_limit: 1000000
                        buffered_batches_limit: 256
                      limits:
                        admission_timeout: 30s
                        max_stream_duration: 5m
                  durable:
                    type: processor:durable_buffer
                    config:
                      path: '{{Path.Combine(root, "quiver").Replace('\\', '/')}}'
                      wal_flush_interval: 0s
                      retention_size_cap: 1 GiB
                      size_cap_policy: backpressure
                      initial_retry_interval: 500ms
                      max_retry_interval: 2s
                  forward:
                    type: exporter:arrow_flight
                    config:
                      endpoint: '{{GateUrl}}'
                      timeout: 5s
                      registration: shared_catalog{{credentials}}
                connections:
                  - from: flight
                    to: durable
                  - from: durable
                    to: forward
        """);
    return path;
}

async Task WriteAsync(WindowsLocalRuntime runtime, int rows)
{
    var table = new DataTable();
    table.Columns.Add("sample_time_utc", typeof(DateTime));
    table.Columns.Add("machine_name", typeof(string));
    table.Columns.Add("avg_cpu_percent", typeof(decimal));
    for (var row = 0; row < rows; row++) table.Rows.Add(DateTime.UtcNow, $"m{expected + row}", 1.5m);
    var options = new DmvWriteOptions(runtime.Endpoint, "smoke-customer") { Continuous = false, Log = Log };
    var result = await DmvWriter.WriteAsync(table.CreateDataReader(), runtime.Catalog.Get(CpuId), options);
    Require(result.RowsWritten == rows, $"wrote {result.RowsWritten} of {rows}");
    expected += rows;
    Log($"durably admitted {rows} rows");
}

async Task<WebApplication> StartGateAsync()
{
    var builder = WebApplication.CreateSlimBuilder();
    builder.Logging.ClearProviders();
    builder.WebHost.ConfigureKestrel(kestrel =>
    {
        kestrel.Limits.MaxRequestBodySize = null;
        kestrel.Listen(IPAddress.Loopback, 42400, listen => listen.Protocols = HttpProtocols.Http2);
    });
    var app = builder.Build();
    var upstream = new HttpMessageInvoker(new SocketsHttpHandler { UseProxy = false, AllowAutoRedirect = false });
    app.Run(context => gate.ForwardAsync(context, upstream));
    await app.StartAsync();
    Log($"token gate {GateUrl} forwards to the downstream collector at 127.0.0.1:42310");
    return app;
}

async Task ProbeGateAsync(string token)
{
    async Task<HttpResponseMessage> PutAsync(string? authorization)
    {
        var request = new HttpRequestMessage(HttpMethod.Post, $"{GateUrl}/arrow.flight.protocol.FlightService/DoPut")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent([]),
        };
        request.Content.Headers.ContentType = new("application/grpc");
        if (authorization is not null) request.Headers.TryAddWithoutValidation("authorization", authorization);
        return await http.SendAsync(request);
    }
    using (var missing = await PutAsync(null))
        Require(missing.Headers.TryGetValues("grpc-status", out var status) && status.Single() == "16", "the gate admitted a request without a token");
    using (var wrong = await PutAsync("Bearer not-" + token))
        Require(wrong.StatusCode == HttpStatusCode.Unauthorized, "the gate admitted a wrong token");
    Require(gate.Missing == 1 && gate.Rejected == 1 && gate.Accepted == 0, "unexpected gate counters");
    gate.Reset();
    Log("token gate rejects missing (gRPC UNAUTHENTICATED) and wrong (HTTP 401) tokens");
}

long DownstreamRows()
{
    var log = Path.Combine(down, "delta", "telemetry", "sqlserver_dmv_v2", "sqlserver_cpu_utilization", "_delta_log");
    if (!Directory.Exists(log)) return 0;
    var files = new Dictionary<string, long>(StringComparer.Ordinal);
    foreach (var commit in Directory.EnumerateFiles(log, "*.json").Order(StringComparer.Ordinal))
        foreach (var line in File.ReadLines(commit).Where(line => line.Length > 0))
        {
            using var action = JsonDocument.Parse(line);
            if (action.RootElement.TryGetProperty("add", out var add))
            {
                using var stats = JsonDocument.Parse(add.GetProperty("stats").GetString()!);
                files[add.GetProperty("path").GetString()!] = stats.RootElement.GetProperty("numRecords").GetInt64();
            }
            else if (action.RootElement.TryGetProperty("remove", out var remove)) files.Remove(remove.GetProperty("path").GetString()!);
        }
    return files.Values.Sum();
}

async Task DownstreamRowsAsync(long rows)
{
    await WaitAsync($"the downstream Delta table to hold {rows} rows", () =>
    {
        try { return DownstreamRows() == rows; }
        catch (IOException) { return false; }
    });
    Log($"downstream Delta holds {rows} rows");
}

async Task<(Process Catalog, Process Collector)> StartDownstreamAsync()
{
    foreach (var name in new[] { "state", "ddl", "delta", "logs" }) Directory.CreateDirectory(Path.Combine(down, name));
    var key = Path.Combine(down, "identity.key");
    File.WriteAllText(key, Convert.ToHexString(RandomNumberGenerator.GetBytes(32)).ToLowerInvariant(), Encoding.ASCII);
    foreach (var dataset in catalog.Datasets)
        File.WriteAllText(Path.Combine(down, "ddl", dataset.Id + ".sql"), dataset.Ddl, new UTF8Encoding(false));
    var delta = Path.Combine(down, "delta");
    var environment = new Dictionary<string, string>
    {
        ["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"] = key,
        ["ARROWCOL_DELTA_ROOT"] = delta.Replace('\\', '/'),
        ["ARROWCOL_PARTITION_GRANULARITY"] = "hour",
        ["RUST_LOG"] = "warn",
    };
    var catalogExe = Path.Combine(runtimeDirectory, "arrowcol-catalog-rust.exe");
    var catalogProcess = Launch(catalogExe, ["--listen", "127.0.0.1:9817", "--warehouse-root", new Uri(delta).AbsoluteUri,
        "--state-dir", Path.Combine(down, "state"), "--ddl-dir", Path.Combine(down, "ddl"), "--ddl-auth-mode", "signed_identity",
        "--ingestion-layout", "--shutdown-on-stdin-eof"], environment, "catalog.log");
    await WaitReadyAsync("downstream catalog", async () =>
    {
        using var check = Launch(catalogExe, ["--listen", "127.0.0.1:9817", "--ddl-auth-mode", "signed_identity", "--healthcheck"], environment, null);
        await check.WaitForExitAsync();
        return check.ExitCode == 0;
    });
    var config = File.ReadAllText(Path.Combine(runtimeDirectory, "config.sdk.yaml"))
        .Replace("127.0.0.1:32310", "127.0.0.1:42310").Replace("127.0.0.1:32311", "127.0.0.1:42311")
        .Replace("127.0.0.1:32312", "127.0.0.1:42312").Replace("http://127.0.0.1:8817", "http://127.0.0.1:9817")
        .Replace("arrowcol-windows-local", "token-downstream");
    File.WriteAllText(Path.Combine(down, "config.yaml"), config);
    var collector = Launch(Path.Combine(runtimeDirectory, "arrowcol-dataflow-rust.exe"), ["--config", Path.Combine(down, "config.yaml")], environment, "dataflow.log");
    await WaitReadyAsync("downstream collector", async () =>
    {
        if (collector.HasExited) throw new InvalidOperationException($"downstream collector exited {collector.ExitCode}");
        try
        {
            using var response = await http.GetAsync("http://127.0.0.1:42311/readyz");
            return response.StatusCode == HttpStatusCode.OK;
        }
        catch (HttpRequestException)
        {
            return false;
        }
    });
    Log("downstream catalog 127.0.0.1:9817 and collector 127.0.0.1:42310 ready");
    return (catalogProcess, collector);
}

async Task StopDownstreamAsync((Process Catalog, Process Collector) processes)
{
    try
    {
        using var _ = await http.PostAsync("http://127.0.0.1:42312/api/v1/groups/shutdown?wait=false&timeout_secs=60", null);
    }
    catch (HttpRequestException)
    {
    }
    if (!processes.Catalog.HasExited) processes.Catalog.StandardInput.Close();
    foreach (var process in new[] { processes.Collector, processes.Catalog })
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        try
        {
            await process.WaitForExitAsync(timeout.Token);
        }
        catch (OperationCanceledException)
        {
            process.Kill(entireProcessTree: true);
        }
    }
    Log($"downstream stopped: collector exit {processes.Collector.ExitCode}, catalog exit {processes.Catalog.ExitCode}");
}

Process Launch(string exe, string[] arguments, Dictionary<string, string> environment, string? log)
{
    var info = new ProcessStartInfo(exe)
    {
        UseShellExecute = false, CreateNoWindow = true, RedirectStandardInput = true,
        RedirectStandardOutput = true, RedirectStandardError = true, WorkingDirectory = down,
    };
    foreach (var argument in arguments) info.ArgumentList.Add(argument);
    foreach (var name in info.Environment.Keys.Where(key => key.StartsWith("ARROWCOL_", StringComparison.OrdinalIgnoreCase)).ToList())
        info.Environment.Remove(name);
    foreach (var (name, value) in environment) info.Environment[name] = value;
    var process = Process.Start(info)!;
    var writer = log is null ? null : TextWriter.Synchronized(new StreamWriter(Path.Combine(down, "logs", log), append: true) { AutoFlush = true });
    process.OutputDataReceived += (_, line) => { if (line.Data is not null) writer?.WriteLine(line.Data); };
    process.ErrorDataReceived += (_, line) => { if (line.Data is not null) writer?.WriteLine(line.Data); };
    process.Exited += (_, _) => writer?.Dispose();
    process.EnableRaisingEvents = true;
    process.BeginOutputReadLine();
    process.BeginErrorReadLine();
    return process;
}

async Task WaitReadyAsync(string what, Func<Task<bool>> probe)
{
    var start = Stopwatch.StartNew();
    while (!await probe())
    {
        if (start.Elapsed > TimeSpan.FromMinutes(3)) throw new TimeoutException($"{what} did not become ready");
        await Task.Delay(500);
    }
}

/// <summary>
/// Stands in for SCM's MSAL callback: returns its cached token, or <c>refresh</c> when the collector forces a refresh
/// (as <c>WithForceRefresh(true)</c> bypasses MSAL's cache), and throws while no token is configured.
/// </summary>
sealed class TokenProvider
{
    private readonly object sync = new();
    private string? token;
    private string? refreshed;
    private TimeSpan lifetime = TimeSpan.FromHours(1);
    private DateTimeOffset lastIssued;
    private int calls;
    private int forcedCalls;

    public int Calls => Volatile.Read(ref calls);
    public int ForcedCalls => Volatile.Read(ref forcedCalls);

    public DateTimeOffset LastIssued
    {
        get { lock (sync) return lastIssued; }
    }

    public void Set(string? value, TimeSpan? valid = null, string? refresh = null)
    {
        lock (sync)
        {
            token = value;
            refreshed = refresh;
            lifetime = valid ?? TimeSpan.FromHours(1);
        }
    }

    public ValueTask<ForwardingToken> ProvideAsync(ForwardingTokenRequest request, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref calls);
        if (request.ForceRefresh) Interlocked.Increment(ref forcedCalls);
        lock (sync)
        {
            var issued = request.ForceRefresh && refreshed is not null ? refreshed : token;
            if (issued is null) throw new InvalidOperationException("the token authority is unavailable");
            lastIssued = DateTimeOffset.UtcNow;
            return ValueTask.FromResult(new ForwardingToken(issued, lastIssued + lifetime));
        }
    }
}

/// <summary>
/// A gRPC reverse proxy that forwards only requests carrying <c>Bearer &lt;Expected&gt;</c>, as an HTTP authentication
/// front end does: a missing token gets a gRPC UNAUTHENTICATED status, a wrong one an HTTP 401, and a valid one an
/// HTTP 403 while <see cref="Deny"/> refuses the identity.
/// </summary>
sealed class TokenGate
{
    private static readonly HashSet<string> Hop = new(StringComparer.OrdinalIgnoreCase) { "Host", "Authorization", "Content-Length" };
    private int accepted;
    private int rejected;
    private int missing;
    private int denied;
    private volatile string expected = "";
    private volatile bool deny;

    public string Expected
    {
        get => expected;
        set => expected = value;
    }

    public bool Deny
    {
        get => deny;
        set => deny = value;
    }

    public int Denied => Volatile.Read(ref denied);

    public int Accepted => Volatile.Read(ref accepted);
    public int Rejected => Volatile.Read(ref rejected);
    public int Missing => Volatile.Read(ref missing);

    public void Reset() => accepted = rejected = missing = 0;

    public async Task ForwardAsync(HttpContext context, HttpMessageInvoker upstream)
    {
        var presented = context.Request.Headers.Authorization.ToString();
        if (presented.Length == 0)
        {
            Interlocked.Increment(ref missing);
            context.Response.ContentType = "application/grpc";
            context.Response.Headers["grpc-status"] = "16";
            context.Response.Headers["grpc-message"] = "missing bearer token";
            return;
        }
        if (!string.Equals(presented, "Bearer " + expected, StringComparison.Ordinal))
        {
            Interlocked.Increment(ref rejected);
            context.Response.StatusCode = StatusCodes.Status401Unauthorized;
            context.Response.Headers.WWWAuthenticate = "Bearer";
            return;
        }
        if (deny)
        {
            Interlocked.Increment(ref denied);
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }
        Interlocked.Increment(ref accepted);
        using var request = new HttpRequestMessage(new HttpMethod(context.Request.Method),
            $"http://127.0.0.1:42310{context.Request.Path}{context.Request.QueryString}")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new StreamContent(context.Request.Body),
        };
        foreach (var (name, values) in context.Request.Headers)
        {
            if (name.StartsWith(':') || Hop.Contains(name)) continue;
            if (!request.Headers.TryAddWithoutValidation(name, (IEnumerable<string?>)values))
                request.Content.Headers.TryAddWithoutValidation(name, (IEnumerable<string?>)values);
        }
        using var response = await upstream.SendAsync(request, context.RequestAborted);
        context.Response.StatusCode = (int)response.StatusCode;
        foreach (var (name, values) in response.Headers.Concat(response.Content.Headers))
            if (!name.Equals("Content-Length", StringComparison.OrdinalIgnoreCase)) context.Response.Headers[name] = values.ToArray();
        await response.Content.CopyToAsync(context.Response.Body, context.RequestAborted);
        foreach (var (name, values) in response.TrailingHeaders) context.Response.AppendTrailer(name, values.ToArray());
    }
}
