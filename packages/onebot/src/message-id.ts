import { createHash } from 'node:crypto';

export const GROUP_MESSAGE_EVENT = 'group_message';
export const PRIVATE_MESSAGE_EVENT = 'private_message';
/** Legacy/fallback namespace for private messages sent by the current account. */
export const PRIVATE_SENT_MESSAGE_EVENT = 'private_message_sent';
/** Namespace for private messages keyed by QQ's conversation-wide NT sequence. */
export const PRIVATE_NT_MESSAGE_EVENT = 'private_message_nt';

export function privateMessageEventName(sentBySelf: boolean, hasNtSequence: boolean): string {
    if (hasNtSequence) {
        return PRIVATE_NT_MESSAGE_EVENT;
    }

    return sentBySelf ? PRIVATE_SENT_MESSAGE_EVENT : PRIVATE_MESSAGE_EVENT;
}

export function hashMessageIdInt32(sequence: number, sessionId: number, eventName: string): number {
    const seq = Number.isFinite(sequence) ? Math.trunc(sequence) : 0;
    const session = Number.isFinite(sessionId) ? Math.trunc(sessionId) : 0;
    const key = `${seq}:${session}:${eventName}`;
    const digest = createHash('sha1').update(key).digest();

    let id = digest.readInt32BE(0);

    if (id === 0) {
        id = 1;
    }

    return id;
}

/**
 * Deterministic secondary 32-bit signed non-zero hash probe for resolving
 * message_hash collisions without overwriting an existing unrelated message.
 * Attempt 0 matches {@link hashMessageIdInt32}.
 */
export function hashMessageIdInt32Probe(
    sequence: number,
    sessionId: number,
    eventName: string,
    attempt: number,
): number {
    const step = Number.isFinite(attempt) ? Math.trunc(attempt) : 0;

    if (step <= 0) {
        return hashMessageIdInt32(sequence, sessionId, eventName);
    }

    const seq = Number.isFinite(sequence) ? Math.trunc(sequence) : 0;
    const session = Number.isFinite(sessionId) ? Math.trunc(sessionId) : 0;
    const key = `${seq}:${session}:${eventName}#${step}`;
    const digest = createHash('sha1').update(key).digest();

    let id = digest.readInt32BE(0);

    if (id === 0) {
        id = 1;
    }

    return id;
}

/**
 * Deterministic 32-bit signed non-zero probe step from an opaque message id
 * (e.g. OIDB-only sends without an authoritative sequence). Uses an odd Weyl
 * stride coprime to 2^32 so consecutive attempts never cycle early.
 */
export function probeOpaqueMessageIdInt32(baseId: number, attempt: number): number {
    const base = Number.isFinite(baseId) ? Math.trunc(baseId) | 0 : 0;
    const step = Number.isFinite(attempt) ? Math.trunc(attempt) : 0;

    if (step <= 0) {
        return base === 0 ? 1 : base;
    }

    let next = (base + Math.imul(step, 0x9e3779b9 | 0)) | 0;

    if (next === 0) {
        next = 1;
    }

    return next;
}
