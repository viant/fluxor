import {createHash} from 'node:crypto';
import {readdir, readFile, writeFile} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {join} from 'node:path';
import {setTimeout} from 'node:timers/promises';

const {parse} = createRequire(new URL('../../../ui/package.json', import.meta.url))('yaml');
const [mode, downloads, runDir] = process.argv.slice(2);
const baseline = join(runDir, 'prior-downloads.json');
const exportsInDirectory = async () => (await readdir(downloads)).filter(name => /^workflow(?: \(\d+\))?\.yaml$/.test(name));

if (mode === 'before') {
  await writeFile(baseline, JSON.stringify(await exportsInDirectory()));
} else {
  const prior = new Set(JSON.parse(await readFile(baseline, 'utf8')));
  const deadline = Date.now() + 15000;
  let exported;
  while (!exported) {
    const added = (await exportsInDirectory()).filter(name => !prior.has(name));
    if (added.length > 1) throw new Error('Expected a single workflow download');
    exported = added[0];
    if (!exported && Date.now() >= deadline) throw new Error('Workflow export did not finish');
    if (!exported) await setTimeout(100);
  }
  // The fixture publication provider takes the JSON representation of the
  // exported document. Its exact bytes are the document hashed at admission.
  const document = JSON.stringify(parse(await readFile(join(downloads, exported), 'utf8')));
  await writeFile(join(runDir, 'authored.json'), document);
  console.log('fingerprint=' + createHash('sha256').update(document).digest('hex'));
}
