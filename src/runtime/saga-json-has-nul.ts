/**
 * The JSON text contains NUL: an escaped `\u0000` preceded by an EVEN number
 * of backslashes (zero too): jsonb does not store such a character. `\\u0000` in a JSON
 * text is the literal string "\u0000" (a backslash and five characters), jsonb
 * stores it, and refusing it would be false.
 */
export const sagaJsonHasNul = (text: string): boolean => /(?:^|[^\\])(?:\\\\)*\\u0000/.test(text);
