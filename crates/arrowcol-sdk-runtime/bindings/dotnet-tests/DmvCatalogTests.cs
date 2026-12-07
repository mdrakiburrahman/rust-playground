using System.Text.Json.Nodes;
using Arrowcol.Dmv;
using Xunit;

namespace Arrowcol.Sdk.Tests;

public sealed class DmvCatalogTests
{
    [Fact]
    public void PackagedDdlIsTheDdlTheRuntimeWrites()
    {
        var files = Directory.GetFiles(Path.Combine(AppContext.BaseDirectory, "arrow-ddl"), "*.sql")
            .ToDictionary(path => Path.GetFileNameWithoutExtension(path), StringComparer.Ordinal);
        var contracts = TestCatalog.Packaged.Datasets.ToDictionary(dataset => Path.GetFileName(dataset.ContractPath!), StringComparer.Ordinal);

        Assert.Equal(files.Keys.Order(StringComparer.Ordinal), contracts.Keys.Order(StringComparer.Ordinal));
        Assert.All(contracts, pair => Assert.Equal(File.ReadAllText(files[pair.Key]), pair.Value.Ddl));
    }

    [Fact]
    public void CompiledContractsMatchPackagedContracts()
    {
        var temp = Directory.CreateTempSubdirectory("arrowcol-dmv-");
        try
        {
            var json = JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, DmvCatalog.FileName)))!;
            foreach (var entry in json["datasets"]!.AsArray()) entry!.AsObject().Remove("contract");
            var path = Path.Combine(temp.FullName, DmvCatalog.FileName);
            File.WriteAllText(path, json.ToJsonString());

            var compiled = DmvCatalog.Load(path).CompileMissingContracts(Path.Combine(temp.FullName, "contracts"));

            Assert.Equal(TestCatalog.Packaged.Datasets.Count, compiled.Datasets.Count);
            Assert.All(compiled.Datasets, dataset =>
            {
                var packaged = TestCatalog.Packaged.Get(dataset.Id).ContractPath!;
                var names = Directory.GetFiles(packaged).Select(Path.GetFileName).Order(StringComparer.Ordinal).ToList();
                Assert.Equal(names, Directory.GetFiles(dataset.ContractPath!).Select(Path.GetFileName).Order(StringComparer.Ordinal));
                foreach (var name in names)
                    Assert.True(File.ReadAllBytes(Path.Combine(packaged, name!)).AsSpan().SequenceEqual(
                        File.ReadAllBytes(Path.Combine(dataset.ContractPath!, name!))), $"{dataset.Id}/{name} differs");
            });
        }
        finally
        {
            temp.Delete(recursive: true);
        }
    }

    [Fact]
    public void CatalogRejectsUnsafeOrAmbiguousDatasets()
    {
        var latch = TestCatalog.Packaged.Get("dmv.dm_os_latch_stats");
        Assert.Throws<InvalidDataException>(() => TestCatalog.Packaged.With([latch with { Dataset = "dm_os_latch_stats_copy" }]));
        DmvDataset[] invalid =
        [
            latch with { Query = "SELECT TOP (10) * FROM sys.dm_os_latch_stats", Top = 10 },
            latch with { Source = "sys.dm_os_latch_stats; DROP TABLE t" },
            latch with { OrderBy = "wait_time_ms DESC; --" },
            latch with { Watermark = "latch_class" },
            latch with { Columns = [.. latch.Columns, new DmvColumn("payload", "BINARY")] },
            latch with { Columns = [.. latch.Columns, new DmvColumn("observed_at", "TIMESTAMP_NTZ")] },
            latch with { Columns = latch.Columns.Where(column => column.Name != DmvCatalog.SampleTime).ToList() },
        ];

        Assert.All(invalid, dataset => Assert.Throws<InvalidDataException>(dataset.Validate));
    }

    [Fact]
    public void PackagedDmvCollectorTablesAreSchemaOnlyAndKeepTheirNames()
    {
        var collector = TestCatalog.Packaged.Datasets.Where(dataset => dataset.Family == "dmvcollector").ToList();

        Assert.Equal(276, collector.Count);
        Assert.All(collector, dataset =>
        {
            Assert.False(dataset.Collectable);
            Assert.StartsWith("tsf.events.", dataset.Table, StringComparison.Ordinal);
            Assert.DoesNotContain(dataset.Columns, column => column.Name == DmvCatalog.CustomerId);
        });
        Assert.Contains(collector, dataset => dataset.Interval == TimeSpan.FromDays(1));
        Assert.Contains(collector, dataset => dataset.Table != $"tsf.events.{dataset.Dataset}");
    }

    [Fact]
    public void SchemaOnlyDatasetsLoadWithoutCustomerId()
    {
        var temp = Directory.CreateTempSubdirectory("arrowcol-dmv-");
        try
        {
            var path = Path.Combine(temp.FullName, DmvCatalog.FileName);
            File.WriteAllText(path, """
                {"version": 1, "datasets": [{"family": "node", "dataset": "wait_stats", "table": "telemetry.node.wait_stats",
                  "interval": "00:05:00", "optional": false, "targets": [], "provenance": [],
                  "columns": [{"name": "sample_time_utc", "type": "TIMESTAMP"}, {"name": "wait_type", "type": "STRING", "nullable": false},
                              {"name": "wait_time_ms", "type": "BIGINT"}]}]}
                """);

            var dataset = DmvCatalog.Load(path).Get("node.wait_stats");

            Assert.False(dataset.Collectable);
            Assert.DoesNotContain(dataset.Columns, column => column.Name == DmvCatalog.CustomerId);
            Assert.Single(TestCatalog.Packaged.With([dataset]).Datasets, candidate => candidate.Id == "node.wait_stats");
        }
        finally
        {
            temp.Delete(recursive: true);
        }
    }
}
