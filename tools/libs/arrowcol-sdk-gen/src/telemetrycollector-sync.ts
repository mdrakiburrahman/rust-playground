import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import {
  catalogSource, collectorDdl, collectorDdlFile, collectorSourceKey, collectorSourceText, dmvCatalog, formatCatalogSource,
  importCollectorSnapshot, legacyFixture, xeventDdlFile, type DmvCatalogSource,
} from './nuget-telemetry.js';

const { values } = parseArgs({
  options: { catalog: { type: 'string' }, commit: { type: 'string' }, check: { type: 'boolean', default: false } },
});

try {
  if (!values.catalog || !values.commit) {
    throw new Error('Use telemetrycollector-sync.ts --catalog <DsMainDev arrowcol-dmv-catalog.json> --commit <full sha> [--check]');
  }
  const { source: collector, definitions } = importCollectorSnapshot(readFileSync(values.catalog), values.commit);
  const current = JSON.parse(readFileSync(catalogSource, 'utf8')) as DmvCatalogSource;
  const next: DmvCatalogSource = {
    ...current, sources: { ...current.sources, [collectorSourceKey]: collectorSourceText(collector) }, dmvcollector: collector,
  };
  const datasets = dmvCatalog(readFileSync(legacyFixture, 'utf8'), next, definitions)
    .filter(dataset => dataset.family === 'dmvcollector' || dataset.family === 'xevent');
  const count = (family: string) => datasets.filter(dataset => dataset.family === family).length;
  const files: [string, string][] = [
    [catalogSource, formatCatalogSource(next)],
    [collectorDdlFile, collectorDdl(collector, datasets.filter(dataset => dataset.family === 'dmvcollector'))],
    [xeventDdlFile, collectorDdl(collector, datasets.filter(dataset => dataset.family === 'xevent'), 'xevent')],
  ];
  if (values.check) {
    const stale = files.filter(([path, text]) => !existsSync(path) || readFileSync(path, 'utf8').replace(/\r\n/g, '\n') !== text);
    if (stale.length) {
      throw new Error(`${stale.map(([path]) => path).join(' and ')} differ from DsMainDev ${values.commit}; rerun without --check`);
    }
  } else {
    for (const [path, text] of files) writeFileSync(path, text);
  }
  console.log(`dmvcollector: ${count('dmvcollector')} datasets, xevent: ${count('xevent')} datasets, ` +
    `sha256 ${collector.sha256}, ${values.check ? 'match the checked-in copy' : 'written'}`);
} catch (error) {
  console.error(`telemetrycollector-sync: ${error instanceof Error ? error.message : String(error)}`);
  process.exitCode = 1;
}
