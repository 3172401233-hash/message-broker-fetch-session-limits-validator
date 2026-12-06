import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const cliPath = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../bin/fetch-session-validator.js');

test('README 声明的演示命令 node bin/fetch-session-validator.js 自检通过', () => {
  const output = execFileSync(process.execPath, [cliPath], { encoding: 'utf8' });
  assert.match(output, /分区新增|分区——/);
  assert.match(output, /max_bytes/);
  assert.match(output, /session 过期/);
  assert.match(output, /进程内模拟/);
  assert.match(output, /\d+\/\d+ 通过/);
  assert.match(output, /全部场景自检通过/);
});
