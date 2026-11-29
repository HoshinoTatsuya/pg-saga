import type { OutboxExecutor } from '@hoshinotatsuya/outbox';

import type { SagaTransactionRunner } from '../types/saga-transaction-runner.type';

/** The repair CLI environment: variables, output and the database connection (replaced in checks). */
export interface SagaStuckCliIo {
  readonly env: Readonly<Record<string, string | undefined>>;
  readonly stdout: (line: string) => void;
  readonly stderr: (line: string) => void;
  /** Reading the context patch file (`--context-patch-file`); by default `fs.readFile` in UTF-8. */
  readonly readFile?: (path: string) => Promise<string>;
  readonly connect: (url: string) => Promise<{
    readonly executor: OutboxExecutor;
    readonly transaction: SagaTransactionRunner;
    close(): Promise<void>;
  }>;
}
