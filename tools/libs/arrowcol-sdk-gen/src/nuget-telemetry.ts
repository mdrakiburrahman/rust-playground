import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, relative } from 'node:path';

export const catalogFileName = 'arrowcol-dmv-catalog.json';
export const legacyFixture = 'projects/loadtest/schemas/sqlserver.sql';
export const catalogSource = 'tools/libs/arrowcol-sdk-gen/catalog/dmv-catalog.json';
export const collectorDdlFile = 'tools/libs/arrowcol-sdk-gen/catalog/dmvcollector.sql';
export const xeventDdlFile = 'tools/libs/arrowcol-sdk-gen/catalog/xevent.sql';
export const collectorSourceKey = 'dsmaindev';
const collectorRepository = 'DsMainDev';
const collectorPath = 'Sql/xdb/Tools/DmvArrowContracts/arrowcol-dmv-catalog.json';
const legacyFamily = 'sqlserver_dmv_v2';
const viewFamily = 'dmv';
const collectorFamily = 'dmvcollector';
const xeventFamily = 'xevent';
const identifier = /^[a-z_][a-z0-9_]*$/;
const tableName = /^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$/;
const catalogType = /^(?:STRING|BOOLEAN|SMALLINT|INT|BIGINT|FLOAT|DOUBLE|DATE|TIMESTAMP|DECIMAL\((\d{1,2}),(\d{1,2})\))$/;
const interval = /^(?:\d+\.)?\d{2}:\d{2}:\d{2}$/;
const snapshotKeys = ['family', 'dataset', 'table', 'interval', 'optional', 'targets', 'provenance', 'columns', 'contract'];
const snapshotColumnKeys = ['name', 'type', 'nullable', 'source'];

const fixedScaleMetrics = new Set([
  'avg_cpu_percent',
  'data_size_used_mb',
  'data_size_allocated_mb',
  'log_size_used_mb',
  'log_size_allocated_mb',
  'persistent_version_store_size_mb',
  'online_index_version_store_size_mb',
  'memory_size_mb',
  'virtual_memory_committed_mb',
  'file_size_mb',
  'file_max_size_mb',
]);

export interface DmvColumn { name: string; type: string; nullable: boolean; source?: string }

export interface DmvDataset {
  family: string;
  dataset: string;
  table: string;
  source?: string;
  query?: string;
  top?: number;
  orderBy?: string;
  watermark?: string;
  interval: string;
  optional: boolean;
  targets: string[];
  provenance: string[];
  columns: DmvColumn[];
  contract?: string;
}

interface ViewEntry {
  view: string;
  interval: string;
  provenance: string[];
  targets: string[];
  columns: string[];
  aliases?: Record<string, string>;
  top?: number;
  orderBy?: string;
  watermark?: string;
  optional?: boolean;
  query?: string;
}

/** Per-dataset DsMainDev metadata that its DDL cannot express. */
export interface CollectorEntry {
  family?: string;
  dataset: string;
  table: string;
  interval: string;
  optional?: boolean;
  targets: string[];
  provenance: string[];
  columnSources?: Record<string, string>;
  contract?: string;
}

/** The synced DsMainDev catalog; definitions live in `dmvcollector.sql` and `xevent.sql`. */
export interface CollectorSource {
  repository: string;
  path: string;
  commit: string;
  sha256: string;
  finalNewline?: '\n' | '\r\n';
  datasets: CollectorEntry[];
}

export interface DmvCatalogSource {
  version: number;
  sources: Record<string, string>;
  identity: string[];
  families: Record<string, string[]>;
  views: ViewEntry[];
  dmvcollector?: CollectorSource;
}

function ddl(table: string, columns: DmvColumn[]): string {
  return `CREATE TABLE ${table} (\n    ${columns.map(column =>
    `${column.name} ${column.type}${column.nullable ? '' : ' NOT NULL'}`).join(',\n    ')}\n) USING DELTA;\n`;
}

export function datasetDdl(dataset: DmvDataset): string {
  return ddl(dataset.table, dataset.columns);
}

function legacyTables(source: string): Map<string, DmvColumn[]> {
  const tables = new Map<string, DmvColumn[]>();
  const sql = source.replace(/^\s*--[^\n]*$/gm, '').trim();
  for (const statement of sql.split(';').map(text => text.trim()).filter(Boolean)) {
    const match = /^CREATE TABLE telemetry\.sqlserver\.(sqlserver_[a-z0-9_]+) \(\s*([\s\S]+?)\s*\) USING DELTA$/.exec(statement);
    if (!match) throw new Error('Unsupported statement in the public SQL Server fixture');
    const [, table, body] = match;
    if (tables.has(table)) throw new Error(`Duplicate public DMV: ${table}`);
    const seen = new Set<string>();
    const columns = body.split(',').map(column => {
      const field = /^([a-z][a-z0-9_]*) ([A-Z]+) NOT NULL$/.exec(column.trim());
      if (!field) throw new Error(`Unsupported public DMV column in ${table}: ${column.trim()}`);
      const [, name, type] = field;
      if (seen.has(name)) throw new Error(`Duplicate public DMV column ${table}.${name}`);
      seen.add(name);
      const payloadType = type === 'DOUBLE' && fixedScaleMetrics.has(name) ? 'DECIMAL(38,12)' : type;
      return { name, type: payloadType, nullable: name !== 'customer_id' };
    });
    if (!seen.has('customer_id')) throw new Error(`Public DMV ${table} is missing customer_id`);
    tables.set(table, columns);
  }
  if (tables.size === 0) throw new Error('The public SQL Server fixture has no tables');
  return tables;
}

export function dmvDefinitions(source: string): Map<string, string> {
  return new Map([...legacyTables(source)].map(([table, columns]) =>
    [table, ddl(`telemetry.${legacyFamily}.${table}`, columns)]));
}

/** Parses canonical `CREATE TABLE` statements, exactly as `datasetDdl` writes them, keyed by table. */
export function ddlTables(text: string): Map<string, DmvColumn[]> {
  const tables = new Map<string, DmvColumn[]>();
  const sql = text.replace(/\r\n/g, '\n').replace(/^--[^\n]*\n/gm, '').trim();
  for (const statement of sql.split(';').map(part => part.trim()).filter(Boolean)) {
    const match = /^CREATE TABLE (\S+) \(\n([\s\S]+)\n\) USING DELTA$/.exec(statement);
    if (!match || !tableName.test(match[1])) throw new Error(`Unsupported DDL statement: ${statement.split('\n')[0]}`);
    const [, table, body] = match;
    if (tables.has(table)) throw new Error(`Duplicate DDL table ${table}`);
    const columns = body.split(',\n').map(line => {
      const field = /^ {4}(\S+) (\S+)( NOT NULL)?$/.exec(line);
      if (!field || !identifier.test(field[1]) || !catalogType.test(field[2])) {
        throw new Error(`Unsupported column in ${table}: ${line.trim()}`);
      }
      return { name: field[1], type: field[2], nullable: !field[3] };
    });
    if (ddl(table, columns) !== `${statement};\n`) throw new Error(`${table} is not canonical DDL`);
    tables.set(table, columns);
  }
  return tables;
}

function collectorDatasets(source: CollectorSource | undefined, definitions: string): DmvDataset[] {
  const tables = ddlTables(definitions);
  const datasets = (source?.datasets ?? []).map(entry => {
    const columns = tables.get(entry.table);
    if (!identifier.test(entry.dataset) || !columns) {
      throw new Error(`${collectorFamily}.${entry.dataset}: ${entry.table} has no DDL or is reused`);
    }
    tables.delete(entry.table);
    for (const name of Object.keys(entry.columnSources ?? {})) {
      if (!columns.some(column => column.name === name)) throw new Error(`${entry.dataset}: source mapping ${name} has no column`);
    }
    return {
      family: entry.family ?? collectorFamily, dataset: entry.dataset, table: entry.table, interval: entry.interval,
      optional: entry.optional ?? false, targets: entry.targets, provenance: entry.provenance,
      columns: columns.map(column => {
        const source = entry.columnSources && Object.hasOwn(entry.columnSources, column.name) ?
          entry.columnSources[column.name] : undefined;
        return source === undefined ? column : { ...column, source };
      }),
      ...(entry.contract === undefined ? {} : { contract: entry.contract }),
    };
  });
  if (tables.size) throw new Error(`DDL tables without ${collectorFamily} metadata: ${[...tables.keys()].join(', ')}`);
  return datasets;
}

/** Renders a family SQL file: a provenance header, then statements in catalog order. */
export function collectorDdl(
  source: CollectorSource, datasets: { table: string; columns: DmvColumn[] }[], family: 'dmvcollector' | 'xevent' = 'dmvcollector',
): string {
  return [
    `-- ${family === xeventFamily ? 'XEvent' : 'DmvCollector'} Delta tables synced from ${source.repository} ${source.path}`,
    `-- at commit ${source.commit}, sha256 ${source.sha256}.`,
    '-- Generated by the arrowcol-sdk-gen-tool:telemetrycollector-sync target; do not edit by hand.',
    '',
    ...datasets.map(dataset => ddl(dataset.table, dataset.columns)),
  ].join('\n');
}

export function collectorSourceText(source: CollectorSource): string {
  return `${source.repository} ${source.path} at ${source.commit}, sha256 ${source.sha256}`;
}

/** Rebuilds the DsMainDev catalog bytes, preserving its final newline convention. */
export function collectorSnapshot(source: CollectorSource, definitions: string): string {
  const datasets = collectorDatasets(source, definitions).map((dataset, index) => {
    const { optional, contract } = source.datasets[index];
    return {
      family: dataset.family, dataset: dataset.dataset, table: dataset.table, interval: dataset.interval,
      ...(optional === undefined ? {} : { optional }), targets: dataset.targets, provenance: dataset.provenance,
      columns: dataset.columns,
      ...(contract === undefined ? {} : { contract }),
    };
  });
  return `${JSON.stringify({ version: 1, datasets }, null, 2).replace(/\n/g, '\r\n')}${source.finalNewline ?? '\n'}`;
}

/** Converts a DsMainDev `arrowcol-dmv-catalog.json` into DDL plus metadata that rebuild it byte for byte. */
export function importCollectorSnapshot(bytes: Buffer, commit: string): { source: CollectorSource; definitions: string } {
  if (!/^[0-9a-f]{40}$/.test(commit)) throw new Error(`commit must be a full 40-character ${collectorRepository} commit`);
  const text = bytes.toString('utf8');
  const parsed = JSON.parse(text) as { version: number; datasets: (CollectorEntry & { family: string; columns: DmvColumn[] })[] };
  if (Object.keys(parsed).join() !== 'version,datasets' || parsed.version !== 1 || !Array.isArray(parsed.datasets)) {
    throw new Error('Unsupported DmvCollector catalog');
  }
  for (const dataset of parsed.datasets) {
    const unknown = [
      ...Object.keys(dataset).filter(key => !snapshotKeys.includes(key)),
      ...(dataset.columns ?? []).flatMap(column => Object.keys(column).filter(key => !snapshotColumnKeys.includes(key))),
    ];
    if (![collectorFamily, xeventFamily].includes(dataset.family) || unknown.length) {
      throw new Error(`Unsupported DmvCollector dataset ${dataset.dataset}: family ${dataset.family}, unknown keys ${unknown.join(', ')}`);
    }
    if ('contract' in dataset && dataset.contract !== `arrow-contracts/${dataset.family}.${dataset.dataset}`) {
      throw new Error(`Unsupported contract path for ${dataset.family}.${dataset.dataset}`);
    }
    if (dataset.columns.some(column => 'source' in column && (typeof column.source !== 'string' || !column.source.length))) {
      throw new Error(`Unsupported column source for ${dataset.family}.${dataset.dataset}`);
    }
  }
  const source: CollectorSource = {
    repository: collectorRepository, path: collectorPath, commit, sha256: createHash('sha256').update(bytes).digest('hex'),
    ...(text.endsWith('\r\n') ? { finalNewline: '\r\n' as const } : {}),
    datasets: parsed.datasets.map(({ family, dataset, table, interval, optional, targets, provenance, columns, contract }) => {
      const columnSources = Object.fromEntries(columns.flatMap(column =>
        column.source === undefined ? [] : [[column.name, column.source]]));
      return {
        ...(family === collectorFamily ? {} : { family }), dataset, table, interval,
        ...(optional === undefined ? {} : { optional }), targets, provenance,
        ...(Object.keys(columnSources).length ? { columnSources } : {}),
        ...(contract === undefined ? {} : { contract }),
      };
    }),
  };
  const definitions = collectorDdl(source, parsed.datasets);
  if (collectorSnapshot(source, definitions) !== text) {
    throw new Error('The DmvCollector catalog does not round-trip through DDL and metadata; its format changed');
  }
  return { source, definitions };
}

/** Formats `dmv-catalog.json`: two-space JSON with each string array on one line. */
export function formatCatalogSource(source: DmvCatalogSource): string {
  return `${JSON.stringify(source, null, 2).replace(/\[\n(\s+"[^\n]*"(?:,\n\s+"[^\n]*")*)\n\s+\]/g,
    (_, items: string) => `[${items.split(',\n').map(item => item.trim()).join(', ')}]`)}\n`;
}

function parseColumn(view: string, text: string, alias?: string): DmvColumn {
  const [name, type, ...rest] = text.split(' ');
  if (rest.length || !identifier.test(name) || !catalogType.test(type ?? '')) {
    throw new Error(`Unsupported column in ${view}: ${text}`);
  }
  return { name, type, nullable: true, ...(alias ? { source: alias } : {}) };
}

function checkDataset(dataset: DmvDataset): DmvDataset {
  const id = `${dataset.family}.${dataset.dataset}`;
  const names = new Set<string>();
  for (const column of dataset.columns) {
    if (names.has(column.name)) throw new Error(`Duplicate column ${id}.${column.name}`);
    names.add(column.name);
  }
  if (!interval.test(dataset.interval)) throw new Error(`${id}: interval must be [d.]hh:mm:ss`);
  if (dataset.query && (dataset.top || dataset.watermark || dataset.orderBy)) {
    throw new Error(`${id}: a verbatim query carries its own bounds`);
  }
  if (dataset.query && !/^SELECT SYSUTCDATETIME\(\) AS sample_time_utc, /.test(dataset.query)) {
    throw new Error(`${id}: a verbatim query must start with the sample time`);
  }
  for (const column of [dataset.watermark, ...(dataset.orderBy?.split(', ').map(term => term.split(' ')[0]) ?? [])]) {
    if (column && !names.has(column)) throw new Error(`${id}: ordering column ${column} is not in the table`);
  }
  // DsMainDev metadata is preserved as published; its origin is recorded in `sources`.
  if (![collectorFamily, xeventFamily].includes(dataset.family) && (!dataset.targets.length || !dataset.provenance.length)) {
    throw new Error(`${id}: targets and provenance are required`);
  }
  return dataset;
}

/**
 * Every packaged dataset: the legacy family, the PaaS families, one table per public view and the
 * DmvCollector and XEvent tables synced from DsMainDev, with columns from `collectorDefinitions`.
 */
export function dmvCatalog(fixture: string, source: DmvCatalogSource, collectorDefinitions = ''): DmvDataset[] {
  if (source.version !== 1) throw new Error(`Unsupported DMV catalog source version ${source.version}`);
  const legacy = legacyTables(fixture);
  const provenance = [legacyFixture];
  const identity = source.identity.map(text => parseColumn('identity', text));
  const datasets: DmvDataset[] = [...legacy].map(([table, columns]) => ({
    family: legacyFamily, dataset: table, table: `telemetry.${legacyFamily}.${table}`, interval: '00:05:00',
    optional: false, targets: ['sqlserver'], provenance, columns,
  }));
  for (const [family, names] of Object.entries(source.families)) {
    for (const name of names) {
      const columns = legacy.get(`sqlserver_${name}`);
      if (!columns) throw new Error(`${family}.${name} has no public SQL Server fixture table`);
      datasets.push({
        family, dataset: name, table: `telemetry.${family}.${name}`, interval: '00:05:00', optional: false,
        targets: [family], provenance, columns: [...columns, ...identity],
      });
    }
  }
  const keys: DmvColumn[] = [
    { name: 'customer_id', type: 'STRING', nullable: false }, { name: 'sample_time_utc', type: 'TIMESTAMP', nullable: true },
    ...identity,
  ];
  for (const view of source.views) {
    if (!identifier.test(view.view) || !view.view.startsWith('dm_')) throw new Error(`Unsupported view ${view.view}`);
    const aliases = view.aliases ?? {};
    const columns = view.columns.map(text => parseColumn(view.view, text, aliases[text.split(' ')[0]]));
    for (const alias of Object.keys(aliases)) {
      if (!columns.some(column => column.name === alias)) throw new Error(`${view.view}: alias ${alias} has no column`);
    }
    datasets.push({
      family: viewFamily, dataset: view.view, table: `telemetry.${viewFamily}.${view.view}`, source: `sys.${view.view}`,
      ...(view.query ? { query: view.query } : {}),
      ...(view.top ? { top: view.top } : {}),
      ...(view.orderBy ? { orderBy: view.orderBy } : {}),
      ...(view.watermark ? { watermark: view.watermark } : {}),
      interval: view.interval, optional: view.optional ?? false, targets: view.targets, provenance: view.provenance,
      columns: [...keys, ...columns],
    });
  }
  datasets.push(...collectorDatasets(source.dmvcollector, collectorDefinitions));
  const ids = new Set<string>();
  const tables = new Set<string>();
  for (const dataset of datasets.map(checkDataset)) {
    const id = `${dataset.family}.${dataset.dataset}`;
    if (ids.has(id) || tables.has(dataset.table)) throw new Error(`Duplicate DMV dataset ${id} or table ${dataset.table}`);
    ids.add(id);
    tables.add(dataset.table);
  }
  return datasets;
}

export function generateDmvPackageInputs(generator: string, root: string): void {
  const source = JSON.parse(readFileSync(catalogSource, 'utf8')) as DmvCatalogSource;
  const collector = [collectorDdlFile, xeventDdlFile]
    .map(path => existsSync(path) ? readFileSync(path, 'utf8') : '').join('\n');
  const datasets = dmvCatalog(readFileSync(legacyFixture, 'utf8'), source, collector);
  const assets = join(root, 'assets');
  const ddlRoot = join(assets, 'arrow-ddl');
  const models = join(root, 'models');
  mkdirSync(ddlRoot, { recursive: true });
  mkdirSync(models);
  let hasOptions = false;
  const entries = datasets.map(dataset => {
    const legacy = dataset.family === legacyFamily;
    const name = legacy ? dataset.dataset : `${dataset.family}.${dataset.dataset}`;
    const definition = join(ddlRoot, `${name}.sql`);
    const bundle = join(root, 'bundles', name);
    const contract = join(assets, 'arrow-contracts', name);
    writeFileSync(definition, datasetDdl(dataset));
    execFileSync(generator, ['fixture', '--ddl', definition, '--out', relative(process.cwd(), bundle)]);
    mkdirSync(contract, { recursive: true });
    for (const file of ['manifest.json', 'descriptor.pb', 'schema.arrow']) {
      copyFileSync(join(bundle, file), join(contract, file));
    }
    if (legacy) {
      copyFileSync(join(bundle, 'schema.proto'), join(models, `${name}.proto`));
      if (!hasOptions) {
        copyFileSync(join(bundle, 'options.proto'), join(models, 'options.proto'));
        hasOptions = true;
      }
    }
    return { ...dataset, contract: `arrow-contracts/${name}` };
  });
  writeFileSync(join(assets, catalogFileName),
    `${JSON.stringify({ version: 1, sources: source.sources, datasets: entries }, null, 2)}\n`);
}