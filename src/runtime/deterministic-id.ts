import { uuidV5 } from './uuid-v5';

/**
 * A deterministic message id: the same key gives the same uuid
 * (the package namespace is a random uuid fixed once).
 * A command rewritten by a transition retry is not written to the outbox a second time
 * (the event `id` makes the write idempotent).
 */
export const deterministicId = (key: string): string => uuidV5('6f1d3b52-a8e4-4c0f-9b7e-2d5a91c3e7f4', key);
