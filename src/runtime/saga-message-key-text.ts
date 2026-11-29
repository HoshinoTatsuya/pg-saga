import type { SagaMessageKey } from '../types/saga-message-key.type';

/**
 * The key string for uuid v5: the message kind and the address fields joined by the unit
 * separator (U+001F). Without an incarnation (`incarnation: null`) it is the version 0.1.0 string:
 * by it the in-flight messages of its instances are recognized.
 */
export const sagaMessageKeyText = (kind: string, key: SagaMessageKey): string =>
  (key.incarnation === null
    ? [kind, key.sagaId, key.generation, key.phase, key.stepIndex, key.attempt]
    : [kind, key.sagaId, key.incarnation, key.generation, key.phase, key.stepIndex, key.attempt]
  ).join('\u001f');
