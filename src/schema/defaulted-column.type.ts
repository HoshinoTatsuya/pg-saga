/**
 * A column builder after `.default(…)`, as the consumer's drizzle-orm types it: 0.45 answers `HasDefault<this>`,
 * 1.0 `SetHasDefault<this>` (see `NotNullColumn`).
 */
export type DefaultedColumn<TBuilder extends { default(value: never): unknown }> = ReturnType<
  TBuilder['default']
>;
