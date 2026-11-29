/**
 * Judges the output of the public-types compilation (scripts/check-public-types.sh): `judge <log> <tsc exit code>`.
 * Errors located in drizzle-orm's own declarations are dropped (they do not compile without skipLibCheck); an error
 * anywhere else fails, and so does a line that is neither an error of a file nor its indented continuation: output
 * the judge cannot classify is a refusal, not a pass. A non-zero exit code with no error at all fails too.
 */
const { readFileSync } = require('node:fs');

const [log, exitCode] = process.argv.slice(2);
const ERROR = /^(.+?)\(\d+,\d+\): error TS\d+: /;
const DRIZZLE_FILE = /(^|\/)node_modules\/\.pnpm\/drizzle-orm@[^/]+\/node_modules\/drizzle-orm\//;

const lines = readFileSync(log, 'utf8').split('\n').filter((line) => line.trim() !== '');
const ours = [];
const unclassified = [];
let dropped = 0;
let current = null;
for (const line of lines) {
  const error = ERROR.exec(line);
  if (error) {
    current = DRIZZLE_FILE.test(error[1]) ? 'dropped' : 'ours';
    if (current === 'ours') {
      ours.push(line);
    } else {
      dropped += 1;
    }
  } else if (/^\s/.test(line) && current !== null) {
    if (current === 'ours') {
      ours.push(line);
    }
  } else {
    unclassified.push(line);
  }
}
const failures = [...ours, ...unclassified.map((line) => `unclassified compiler output: ${line}`)];
if (failures.length === 0 && exitCode !== '0' && dropped === 0) {
  failures.push(`the compiler exited with ${exitCode} and reported no error`);
}
if (failures.length > 0) {
  console.error(failures.join('\n'));
  process.exit(1);
}
console.log(`  ${dropped} errors in drizzle-orm's own declarations dropped`);
