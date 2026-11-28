// Smoke test only: this repo has no unit tests yet. index.js starts the
// tray app when loaded, so instead of requiring it we check that it parses
// and that every bundled notebook is valid JSON.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');

const root = path.join(__dirname, '..');

test('index.js passes a syntax check', () => {
  execFileSync(process.execPath, ['--check', path.join(root, 'index.js')]);
});

for (const dir of ['colab', 'kaggle']) {
  for (const f of fs.readdirSync(path.join(root, dir)).filter(n => n.endsWith('.ipynb'))) {
    test(`${dir}/${f} is a valid notebook`, () => {
      const nb = JSON.parse(fs.readFileSync(path.join(root, dir, f), 'utf8'));
      assert.ok(Array.isArray(nb.cells), 'notebook has a cells array');
    });
  }
}
