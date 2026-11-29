/**
 * `steps` is an array of names (an instance of version 0.1.0: no incarnation, the message ids
 * and the step key are of its format) or `{ names, stepKeyFormat: 2, incarnation }`.
 * A format 2 row without an incarnation (a build before the incarnation salt) gets
 * the incarnation from the creation moment: that is how its ids and keys were derived.
 */
export const decodeSagaSteps = (
  raw: unknown,
  createdAt: Date,
): { names: string[]; incarnation: number | null } => {
  if (Array.isArray(raw)) {
    return { names: raw as string[], incarnation: null };
  }
  const record = raw as { names?: unknown; stepKeyFormat?: unknown; incarnation?: unknown };
  const names = Array.isArray(record?.names) ? (record.names as string[]) : [];
  if (record?.stepKeyFormat !== 2) {
    return { names, incarnation: null };
  }
  const { incarnation } = record;
  return {
    names,
    incarnation:
      typeof incarnation === 'number' && Number.isSafeInteger(incarnation) && incarnation >= 0
        ? incarnation
        : createdAt.getTime(),
  };
};
