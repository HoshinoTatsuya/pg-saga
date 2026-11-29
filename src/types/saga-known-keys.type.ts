/**
 * The explicitly declared keys of a type, without index signatures (`Record<string, X>`
 * gives `keyof` = `string`). Merging the context by the `keyof` of a dictionary would erase all
 * the previous fields: `Omit<Ctx, string>` is an empty object.
 */
export type SagaKnownKeys<T> = keyof {
  [K in keyof T as string extends K ? never : number extends K ? never : symbol extends K ? never : K]: T[K];
};
