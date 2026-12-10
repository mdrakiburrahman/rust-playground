using System.Security.Cryptography;
using System.Text;
using Arrowcol.Dmv;
using Xunit;

namespace Arrowcol.Sdk.Tests;

public sealed class WindowsLocalRuntimeTests
{
    private const string Forwarding = """
        version: otel_dataflow/v1
        engine:
          http_admin:
            bind_address: '127.0.0.1:32312'
        groups:
          arrowcol:
            pipelines:
              ingest:
                nodes:
                  flight:
                    type: receiver:arrow_flight
                    config:
                      listening_addr: "127.0.0.1:32310"
                      admin_listening_addr: "127.0.0.1:32311"
                      native_quiver: true
                      catalog:
                        type: remote
                        endpoint: 'http://127.0.0.1:8817'
                  durable:
                    type: processor:durable_buffer
                  forward:
                    type: exporter:arrow_flight
                    config:
                      endpoint: 'https://mdrrahman-arrowcollector.australiaeast.arcdatadogfood.com:443'
        """;

    private static Dictionary<string, string?> Launched(string? deltaRoot)
    {
        var environment = new Dictionary<string, string?>
        {
            ["PATH"] = "path",
            ["ARROWCOL_DELTA_ROOT"] = "inherited",
            ["arrowcol_collector_limits_config"] = "{}",
        };
        WindowsLocalRuntime.SetEnvironment(environment, "identity.key", deltaRoot);
        return environment;
    }

    [Fact]
    public void DefaultRunsThePackagedConfigWithTheDeltaEnvironment()
    {
        var root = Directory.CreateTempSubdirectory("arrowcol-runtime-");
        try
        {
            var pinned = new List<FileStream>();
            var logged = new List<string>();
            var runtime = Path.Combine(root.FullName, WindowsLocalRuntime.RuntimeFolder);

            var config = WindowsLocalRuntime.PrepareCollectorConfig(root.FullName, runtime, null, pinned, logged.Add);

            Assert.Equal(Path.Combine(runtime, "config.sdk.yaml"), config);
            Assert.Empty(pinned);
            Assert.Empty(logged);
            Assert.False(File.Exists(Path.Combine(root.FullName, "collector.yaml")));
            Assert.Equal(new Dictionary<string, string?>
            {
                ["PATH"] = "path",
                ["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"] = "identity.key",
                ["ARROWCOL_DELTA_ROOT"] = "C:/arrowcol/delta",
                ["ARROWCOL_PARTITION_GRANULARITY"] = "hour",
                ["RUST_LOG"] = "warn",
            }, Launched(@"C:\arrowcol\delta"));
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void CallerConfigIsCopiedUnderRootPinnedAndLogged()
    {
        var root = Directory.CreateTempSubdirectory("arrowcol-runtime-");
        var pinned = new List<FileStream>();
        try
        {
            var source = Path.Combine(root.FullName, "shared-collector.yaml");
            File.WriteAllText(source, Forwarding);
            var logged = new List<string>();

            var config = WindowsLocalRuntime.PrepareCollectorConfig(
                root.FullName, Path.Combine(root.FullName, WindowsLocalRuntime.RuntimeFolder), source, pinned, logged.Add);
            File.WriteAllText(source, "changed after start");

            Assert.Equal(Path.Combine(root.FullName, "collector.yaml"), config);
            Assert.Equal(Forwarding, File.ReadAllText(config));
            var digest = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(Forwarding)));
            Assert.Equal($"ArrowCol collector config {config} (from {source}) SHA-256 {digest}", Assert.Single(logged));
            if (OperatingSystem.IsWindows()) Assert.Throws<IOException>(() => File.WriteAllText(config, "tampered"));
            Assert.Equal(new Dictionary<string, string?>
            {
                ["PATH"] = "path",
                ["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"] = "identity.key",
                ["RUST_LOG"] = "warn",
            }, Launched(deltaRoot: null));
        }
        finally
        {
            foreach (var stream in pinned) stream.Dispose();
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void CallerConfigMustKeepTheFixedLoopbackListeners()
    {
        WindowsLocalRuntime.ValidateCollectorConfig(Forwarding);
        WindowsLocalRuntime.ValidateCollectorConfig(Forwarding.Replace("\"127.0.0.1:32310\"", "127.0.0.1:32310 # Flight", StringComparison.Ordinal));
        string[] invalid =
        [
            Forwarding.Replace("\"127.0.0.1:32310\"", "\"0.0.0.0:32310\"", StringComparison.Ordinal),
            Forwarding.Replace("\"127.0.0.1:32311\"", "\"${env:ADMIN:-127.0.0.1:32311}\"", StringComparison.Ordinal),
            Forwarding.Replace("bind_address:", "# bind_address:", StringComparison.Ordinal),
            Forwarding + "\n          listening_addr: 127.0.0.1:4317",
            Forwarding.Replace("'http://127.0.0.1:8817'", "'http://127.0.0.1:9817'", StringComparison.Ordinal),
        ];

        Assert.All(invalid, yaml => Assert.Throws<InvalidDataException>(() => WindowsLocalRuntime.ValidateCollectorConfig(yaml)));
    }

    private static readonly string Authenticated = Forwarding.Replace(
        "      endpoint: 'https://mdrrahman-arrowcollector.australiaeast.arcdatadogfood.com:443'",
        "      endpoint: 'https://mdrrahman-arrowcollector.australiaeast.arcdatadogfood.com:443'\n" +
        "              auth:\n" +
        "                type: bearer\n" +
        "                source: sdk_pipe",
        StringComparison.Ordinal);

    [Fact]
    public void ForwardingAuthAndTokenProviderMustAgree()
    {
        Assert.NotEqual(Forwarding, Authenticated);
        WindowsLocalRuntime.ValidateForwardingAuth(Authenticated, forwardingTokenProvider: true);
        WindowsLocalRuntime.ValidateForwardingAuth(Forwarding, forwardingTokenProvider: false);
        foreach (var flow in new[] { "auth: { type: bearer, source: sdk_pipe }", "auth: {source: 'sdk_pipe', type: bearer}", "source: \"sdk_pipe\" # SCM" })
            WindowsLocalRuntime.ValidateForwardingAuth(Forwarding + "\n                      " + flow, forwardingTokenProvider: true);

        var missingProvider = Assert.Throws<InvalidDataException>(() =>
            WindowsLocalRuntime.ValidateForwardingAuth(Authenticated, forwardingTokenProvider: false));
        Assert.Contains("ForwardingTokenProvider is not set", missingProvider.Message, StringComparison.Ordinal);
        foreach (var unused in new[]
        {
            Forwarding,
            Authenticated.Replace("source: sdk_pipe", "# source: sdk_pipe", StringComparison.Ordinal),
            Forwarding + "\n                      path: 'C:/data/source_sdk_pipe'",
            Forwarding + "\n                      data_source: sdk_pipe",
        })
        {
            var error = Assert.Throws<InvalidDataException>(() => WindowsLocalRuntime.ValidateForwardingAuth(unused, forwardingTokenProvider: true));
            Assert.Contains("no exporter:arrow_flight", error.Message, StringComparison.Ordinal);
        }

        var root = Directory.CreateTempSubdirectory("arrowcol-runtime-");
        var pinned = new List<FileStream>();
        try
        {
            var source = Path.Combine(root.FullName, "shared-collector.yaml");
            File.WriteAllText(source, Authenticated);
            Assert.Throws<InvalidDataException>(() => WindowsLocalRuntime.PrepareCollectorConfig(
                root.FullName, Path.Combine(root.FullName, WindowsLocalRuntime.RuntimeFolder), source, pinned, null));
        }
        finally
        {
            foreach (var stream in pinned) stream.Dispose();
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task TokenProviderRequiresACallerConfigBeforeAnythingStarts()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "The local runtime is Windows-only");
        var options = new WindowsLocalRuntimeOptions(Path.Combine(Path.GetTempPath(), $"arrowcol-unused-{Guid.NewGuid():N}"))
        {
            ForwardingTokenProvider = (_, _) => ValueTask.FromResult(new ForwardingToken("t", DateTimeOffset.UtcNow.AddHours(1))),
        };
        var error = await Assert.ThrowsAsync<ArgumentException>(() => WindowsLocalRuntime.StartAsync(options, TestContext.Current.CancellationToken));
        Assert.Contains("CollectorConfigPath", error.Message, StringComparison.Ordinal);
        Assert.False(Directory.Exists(options.Root));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => WindowsLocalRuntime.StartAsync(
            options with { CollectorConfigPath = @"C:\collector.yaml", ForwardingTokenTimeout = TimeSpan.Zero }, TestContext.Current.CancellationToken));
    }

    [Fact]
    public void OnlyTheCollectorReceivesTheTokenPipe()
    {
        var environment = new Dictionary<string, string?>
        {
            ["PATH"] = "path",
            ["ARROWCOL_FORWARD_TOKEN_PIPE"] = @"\\.\pipe\inherited",
        };
        WindowsLocalRuntime.SetEnvironment(environment, "identity.key", null, @"\\.\pipe\arrowcol-token-abc");
        Assert.Equal(@"\\.\pipe\arrowcol-token-abc", environment["ARROWCOL_FORWARD_TOKEN_PIPE"]);
        Assert.DoesNotContain("ARROWCOL_FORWARD_TOKEN_PIPE", Launched(deltaRoot: null).Keys);
    }
}
