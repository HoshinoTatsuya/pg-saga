/**
 * The `JSON.stringify` text contains a lone half of a surrogate pair: stringify
 * escapes it (`\ud83d`), and writes a whole pair as is, and jsonb rejects such
 * a text (22P02) in the middle of a transition transaction. Before the escape there is an EVEN
 * number of backslashes: `\\ud83d` is literal text, jsonb stores it.
 */
export const sagaJsonHasLoneSurrogate = (text: string): boolean =>
  /(?:^|[^\\])(?:\\\\)*\\ud[89a-f][0-9a-f]{2}/i.test(text);
