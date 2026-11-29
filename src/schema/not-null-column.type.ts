/**
 * A column builder after `.notNull()`, as the consumer's drizzle-orm types it: 0.45 answers `NotNull<this>`,
 * 1.0 `SetNotNull<this>`. Taken from the method itself, so the published declarations name no type that exists in
 * only one of the two lines.
 */
export type NotNullColumn<TBuilder extends { notNull(): unknown }> = ReturnType<TBuilder['notNull']>;
