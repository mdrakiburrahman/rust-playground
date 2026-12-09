import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import {
  collectorDdl, collectorDdlFile, collectorSnapshot, collectorSourceKey, collectorSourceText, datasetDdl, dmvCatalog,
  dmvDefinitions, formatCatalogSource, importCollectorSnapshot, xeventDdlFile, type DmvCatalogSource,
} from '../src/nuget-telemetry.js';

const fixture = readFileSync('projects/loadtest/schemas/sqlserver.sql', 'utf8');
const catalogText = readFileSync('tools/libs/arrowcol-sdk-gen/catalog/dmv-catalog.json', 'utf8').replace(/\r\n/g, '\n');
const source = JSON.parse(catalogText) as DmvCatalogSource;
const dmvcollectorText = readFileSync(collectorDdlFile, 'utf8').replace(/\r\n/g, '\n');
const xeventText = readFileSync(xeventDdlFile, 'utf8').replace(/\r\n/g, '\n');
const collectorText = `${dmvcollectorText}\n${xeventText}`;
const commit = '0123456789abcdef0123456789abcdef01234567';
const snapshot = (datasets: object[]) => `${JSON.stringify({ version: 1, datasets }, null, 2).replace(/\n/g, '\r\n')}\n`;
const sample = {
  family: 'dmvcollector', dataset: 'example_waits', table: 'tsf.events.example_waits_0123456789abcdef', interval: '1.00:00:00',
  targets: [], provenance: [], columns: [
    { name: 'wait_type', type: 'STRING', nullable: false }, { name: 'wait_ms', type: 'DECIMAL(19,4)', nullable: true },
    { name: 'observed_at', type: 'TIMESTAMP', nullable: true },
  ],
};

test('derive a distinct, nullable DMV contract preserving field order and exact numeric representation', () => {
  const definitions = dmvDefinitions(fixture);
  assert.equal(definitions.size, 32);
  assert.equal(definitions.get('sqlserver_cpu_utilization'), `CREATE TABLE telemetry.sqlserver_dmv_v2.sqlserver_cpu_utilization (
    customer_id STRING NOT NULL,
    sample_time_utc TIMESTAMP,
    process_sample_time_utc TIMESTAMP,
    sql_server_instance_name STRING,
    machine_name STRING,
    avg_cpu_percent DECIMAL(38,12),
    sql_process_cpu_percent INT,
    idle_cpu_percent INT
) USING DELTA;
`);
  for (const kind of ['common', 'detailed']) {
    assert.match(definitions.get(`sqlserver_performance_counters_${kind}`) ?? '', /^\s+cntr_value DOUBLE,$/m);
  }
  assert.match(definitions.get('sqlserver_missing_indexes') ?? '', /^\s+avg_total_user_cost DOUBLE,$/m);
});

test('reject unexpected fixture shapes rather than inventing a contract', () => {
  assert.throws(() => dmvDefinitions('CREATE TABLE telemetry.sqlserver.sqlserver_example (name STRING NOT NULL) USING DELTA;'), /missing customer_id/);
});

test('catalog keeps the legacy tables and adds PaaS families, one bounded table per public view and DmvCollector', () => {
  const datasets = dmvCatalog(fixture, source, collectorText);
  const count = (family: string) => datasets.filter(dataset => dataset.family === family).length;
  assert.deepEqual([datasets.length, count('sqlserver_dmv_v2'), count('sqldb_single_database'), count('sqldb_elastic_pool'),
    count('sqlmi'), count('dmv'), count('dmvcollector'), count('xevent')], [2477, 32, 9, 7, 9, 83, 276, 2061]);
  assert.equal(new Set(datasets.map(dataset => dataset.table)).size, datasets.length);
  const legacy = dmvDefinitions(fixture);
  for (const dataset of datasets.filter(dataset => dataset.family === 'sqlserver_dmv_v2')) {
    assert.equal(datasetDdl(dataset), legacy.get(dataset.dataset));
    assert.equal(dataset.source ?? dataset.query, undefined);
  }
  const pool = datasets.find(dataset => dataset.family === 'sqldb_elastic_pool' && dataset.dataset === 'wait_stats');
  assert.deepEqual(pool?.columns.slice(-4).map(column => column.name), source.identity.map(text => text.split(' ')[0]));
  assert.deepEqual(pool?.targets, ['sqldb_elastic_pool']);
  const databaseWaits = datasets.find(dataset => dataset.table === 'telemetry.dmv.dm_db_wait_stats');
  assert.equal(databaseWaits?.source, 'sys.dm_db_wait_stats');
  assert.deepEqual(databaseWaits?.targets, ['sqldb_single_database']);
  assert.deepEqual(databaseWaits?.columns.map(column => column.name), [
    'customer_id', 'sample_time_utc', ...source.identity.map(text => text.split(' ')[0]),
    'wait_type', 'waiting_tasks_count', 'wait_time_ms', 'max_wait_time_ms', 'signal_wait_time_ms',
  ]);
  const entities = datasets.find(dataset => dataset.dataset === 'dm_db_uncontained_entities');
  assert.equal(entities?.source, 'sys.dm_db_uncontained_entities');
  assert.deepEqual(entities?.columns.slice(0, 2), [
    { name: 'customer_id', type: 'STRING', nullable: false }, { name: 'sample_time_utc', type: 'TIMESTAMP', nullable: true },
  ]);
  assert.deepEqual(entities?.columns.find(column => column.name === 'entity_class'),
    { name: 'entity_class', type: 'INT', nullable: true, source: 'class' });
  for (const dataset of datasets.filter(dataset => dataset.family === 'dmv')) {
    assert.ok(dataset.query || dataset.columns.length > 6, `${dataset.dataset} projects no view columns`);
    assert.ok(!dataset.query || dataset.top === undefined, `${dataset.dataset} mixes a verbatim query with TOP`);
  }
});

test('reject catalog entries that would silently change what is collected', () => {
  const view = { view: 'dm_os_wait_stats', interval: '00:05:00', provenance: ['sql-docs'], targets: ['sqlserver'] };
  const reject = (entry: object, message: RegExp) =>
    assert.throws(() => dmvCatalog(fixture, { ...source, families: {}, views: [{ ...view, columns: ['wait_type STRING'], ...entry }] },
      collectorText), message);
  reject({ columns: ['wait_type NVARCHAR'] }, /Unsupported column/);
  reject({ columns: ['wait_type STRING', 'wait_type BIGINT'] }, /Duplicate column/);
  reject({ query: 'SELECT SYSUTCDATETIME() AS sample_time_utc, wait_type FROM sys.dm_os_wait_stats', top: 10 }, /carries its own bounds/);
  reject({ watermark: 'missing_column' }, /ordering column/);
  reject({ aliases: { other: 'x' } }, /alias other has no column/);
});

test('import a DsMainDev DmvCollector catalog losslessly and package its tables unchanged', () => {
  const bytes = Buffer.from(snapshot([sample]));
  const { source: collector, definitions } = importCollectorSnapshot(bytes, commit);
  assert.equal(collector.sha256, createHash('sha256').update(bytes).digest('hex'));
  assert.equal(collectorSnapshot(collector, definitions), bytes.toString('utf8'));
  assert.ok(definitions.endsWith(`
CREATE TABLE tsf.events.example_waits_0123456789abcdef (
    wait_type STRING NOT NULL,
    wait_ms DECIMAL(19,4),
    observed_at TIMESTAMP
) USING DELTA;
`));
  const datasets = dmvCatalog(fixture, { ...source, dmvcollector: collector }, definitions);
  const { family, dataset, table, interval, targets, provenance, columns } = sample;
  assert.deepEqual(datasets.filter(entry => entry.family === 'dmvcollector'),
    [{ family, dataset, table, interval, optional: false, targets, provenance, columns }]);
});

test('reject DmvCollector catalogs that would not rebuild byte for byte', () => {
  const reject = (text: string, message: RegExp, sha = commit) => assert.throws(() => importCollectorSnapshot(Buffer.from(text), sha), message);
  reject(`${JSON.stringify({ version: 1, datasets: [sample] }, null, 2)}\n`, /does not round-trip/);
  reject(snapshot([{ ...sample, source: 'sys.example' }]), /unknown keys source/);
  reject(snapshot([{ ...sample, columns: [{ name: 'wait_type', type: 'NVARCHAR', nullable: true }] }]), /Unsupported column/);
  reject(snapshot([sample, { ...sample, dataset: 'example_copy' }]), /Duplicate DDL table/);
  reject(snapshot([sample]), /full 40-character/, commit.slice(0, 8));
  reject(snapshot([{ ...sample, family: 'other' }]), /family other/);
  reject(snapshot([{ ...sample, contract: 'arrow-contracts/other' }]), /Unsupported contract path/);
  reject(snapshot([{ ...sample, columns: [{ ...sample.columns[0], source: '' }] }]), /Unsupported column source/);
});

test('import mixed DmvCollector and XEvent snapshots without losing source mappings or contract paths', () => {
  const xevent = {
    ...sample, family: 'xevent', dataset: 'login_adp_event', table: 'telemetry.xevent.login_adp_event',
    columns: [
      { name: 'sessionname', type: 'STRING', nullable: true, source: 'sessionName' },
      { name: 'constructor', type: 'STRING', nullable: true },
    ],
    contract: 'arrow-contracts/xevent.login_adp_event',
  };
  const text = snapshot([sample, xevent]).replace(/\n$/, '\r\n');
  const { source: collector, definitions } = importCollectorSnapshot(Buffer.from(text), commit);
  assert.equal(collectorSnapshot(collector, definitions), text);
  assert.equal(collector.finalNewline, '\r\n');
  assert.deepEqual(collector.datasets[1].columnSources, { sessionname: 'sessionName' });
  const datasets = dmvCatalog(fixture, { ...source, dmvcollector: collector }, definitions);
  assert.deepEqual(datasets.filter(dataset => dataset.family === 'xevent'), [{ ...xevent, optional: false }]);
  assert.throws(() => collectorSnapshot({
    ...collector, datasets: [collector.datasets[0], { ...collector.datasets[1], columnSources: { missing: 'source' } }],
  }, definitions), /source mapping missing has no column/);
});

test('the checked-in DmvCollector copy rebuilds the pinned DsMainDev catalog byte for byte', () => {
  const collector = source.dmvcollector!;
  assert.equal(createHash('sha256').update(collectorSnapshot(collector, collectorText)).digest('hex'), collector.sha256);
  assert.equal(source.sources[collectorSourceKey], collectorSourceText(collector));
  const datasets = dmvCatalog(fixture, source, collectorText)
    .filter(dataset => dataset.family === 'dmvcollector' || dataset.family === 'xevent');
  assert.equal(collectorDdl(collector, datasets.filter(dataset => dataset.family === 'dmvcollector')), dmvcollectorText);
  assert.equal(collectorDdl(collector, datasets.filter(dataset => dataset.family === 'xevent'), 'xevent'), xeventText);
});

test('format the catalog source exactly as it is checked in', () => {
  assert.equal(formatCatalogSource(source), catalogText);
});