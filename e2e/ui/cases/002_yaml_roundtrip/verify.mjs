import {readFile} from 'node:fs/promises';
import {createRequire} from 'node:module';
import assert from 'node:assert/strict';
import {setTimeout} from 'node:timers/promises';
const {parse} = createRequire(new URL('../../../../ui/package.json', import.meta.url))('yaml');
const [source, downloaded] = process.argv.slice(2);
const expected = parse(await readFile(source, 'utf8'));
expected.steps.approve.performer.ref = 'release-reviewers';
expected.steps.approve.reviewAttachments = [{port: 'brief'}];
expected.tasks.notice.outcomes = ['sent'];
delete expected.steps['notify-owner'].message.deliveredOutcome;
delete expected.steps['notify-owner'].transitions.deferred;
delete expected.steps['notify-team'].transitions.deferred;
for (let attempt = 0; ; attempt++) {
  try {
    assert.deepEqual(parse(await readFile(downloaded, 'utf8')), expected);
    break;
  } catch (error) {
    if (error.code !== 'ENOENT' || attempt >= 100) throw error;
    await setTimeout(100);
  }
}
