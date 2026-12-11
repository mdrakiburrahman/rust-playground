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
    public void ProviderEnvironmentSurvivesCollectorEnvironmentIsolation()
    {
        var environment = new Dictionary<string, string?>
        {
            ["IDENTITY_ENDPOINT"] = "http://127.0.0.1:40342/token",
            ["IMDS_ENDPOINT"] = "http://127.0.0.1:40342",
            ["ProgramData"] = @"C:\ProgramData",
            ["ARROWCOL_DELTA_ROOT"] = "inherited",
        };
        var providerEnvironment = environment.Where(pair => !pair.Key.StartsWith("ARROWCOL_")).ToArray();

        WindowsLocalRuntime.SetEnvironment(environment, "identity.key", deltaRoot: null);

        foreach (var (key, value) in providerEnvironment) Assert.Equal(value, environment[key]);
        Assert.False(environment.ContainsKey("ARROWCOL_DELTA_ROOT"));
        Assert.Equal("identity.key", environment["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"]);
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
}
