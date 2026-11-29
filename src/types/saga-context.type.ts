/**
 * The instance context: a JSON object. The saga input is the initial context, the output
 * of every step is merged over it (`{ ...context, ...output }`) and
 * stored in `saga_instances.context` (jsonb). Values are JSON only: the next step gets a Date
 * as a string.
 */
export type SagaContext = Record<string, unknown>;
