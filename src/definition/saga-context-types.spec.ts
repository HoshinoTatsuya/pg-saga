import { join } from 'node:path';

import ts from 'typescript';

/**
 * Context types on realistic usage (`testing/saga-consumer-types.ts`)
 * under the package settings (`strict`, `exactOptionalPropertyTypes`): not a single
 * error, including an "unused" `@ts-expect-error` (a type became `any`).
 */
describe('saga context types in a consumer', () => {
  it('the probe compiles without errors under tsc --strict', () => {
    const root = join(__dirname, '..', '..');
    const config = ts.getParsedCommandLineOfConfigFile(
      join(root, 'tsconfig.json'),
      {},
      {
        ...ts.sys,
        onUnRecoverableConfigFileDiagnostic: (diagnostic) => {
          throw new Error(ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n'));
        },
      },
    );
    if (config === undefined) {
      throw new Error('tsconfig.json could not be read');
    }
    const fixture = join(root, 'src', 'testing', 'saga-consumer-types.ts');
    const program = ts.createProgram([fixture], { ...config.options, noEmit: true });
    const diagnostics = ts.getPreEmitDiagnostics(program).map((diagnostic) => {
      const where =
        diagnostic.file === undefined || diagnostic.start === undefined
          ? ''
          : `${diagnostic.file.fileName.slice(root.length + 1)}:${
              diagnostic.file.getLineAndCharacterOfPosition(diagnostic.start).line + 1
            } `;
      return `${where}${ts.flattenDiagnosticMessageText(diagnostic.messageText, ' ')}`;
    });
    // The sample did not degenerate: the probe is in place and in the program.
    expect(program.getSourceFile(fixture)?.statements.length ?? 0).toBeGreaterThan(10);
    expect(diagnostics).toEqual([]);
  }, 60_000);
});
