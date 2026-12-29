import type { SqliteRow } from '@snowluma/sqlite';
import { PRIVATE_NT_MESSAGE_EVENT } from './message-id';
import { PRIVATE_QUOTE_MAX_DRIFT_SECONDS } from './private-quote';
import type { JsonObject, MessageMeta } from './types';

export interface MessageIdLookupKey {
    isGroup: boolean;
    sessionId: number;
    sequence: number;
    eventName: string;
    sequenceAuthoritative?: boolean;
    clientSequence?: number;
    privateDirection?: MessageMeta['privateDirection'];
    random?: number;
    timestamp?: number;
    /** Optional pre-hashed/opaque id (e.g. OIDB-only sends without an authoritative sequence). */
    baseMessageId?: number;
}

export type MessageIdLookupMode = 'read' | 'event_write' | 'meta_write';

export interface MessageIdentityRow {
    is_group: number;
    session_id: number;
    sequence: number;
    event_name: string;
    client_sequence: number;
    private_direction: number;
    media_data: string | null;
}

export interface MessageFullIdentityRow extends MessageIdentityRow {
    sequence_authoritative: number;
    random: number;
    timestamp: number;
    has_data: number;
}

export interface PrivateIdentityCandidateRow extends SqliteRow {
    message_hash: number;
    sequence: number;
    sequence_authoritative: number;
    event_name: string;
    client_sequence: number;
    private_direction: number;
    timestamp: number;
}

export interface EventLookupKeyInput {
    messageId: number;
    isGroup: boolean;
    sessionId: number;
    sequence: number;
    eventName: string;
    event: JsonObject;
    sequenceAuthoritative?: boolean;
    random?: number;
    existing?: MessageFullIdentityRow;
}

export function isValidMessageId(messageId: number): boolean {
    return Number.isInteger(messageId) && messageId !== 0;
}

export function toMessageInt(value: unknown): number {
    if (typeof value === 'number' && Number.isFinite(value)) {
        return Math.trunc(value);
    }

    if (typeof value === 'string' && value.trim()) {
        const parsed = Number(value);

        if (Number.isFinite(parsed)) {
            return Math.trunc(parsed);
        }
    }

    return 0;
}

export function encodePrivateDirection(direction: MessageMeta['privateDirection']): number {
    if (direction === 'incoming') {
        return 0;
    }

    if (direction === 'outgoing') {
        return 1;
    }

    return -1;
}

export function eventPrivateDirection(isGroup: boolean, event: JsonObject): number {
    if (isGroup || event.message_type !== 'private' || event.sub_type !== 'friend') {
        return -1;
    }

    if (event.post_type === 'message') {
        return 0;
    }

    if (event.post_type === 'message_sent') {
        return 1;
    }

    return -1;
}

export function eventPrivateDirectionName(
    isGroup: boolean,
    event: JsonObject,
): MessageMeta['privateDirection'] {
    const encoded = eventPrivateDirection(isGroup, event);

    if (encoded === 0) {
        return 'incoming';
    }

    if (encoded === 1) {
        return 'outgoing';
    }

    return undefined;
}

export function storedEventClientSequence(
    isGroup: boolean,
    sequence: number,
    eventName: string,
    eventClientSequence: number,
): number {
    return !isGroup &&
        eventClientSequence > 0 &&
        (sequence === 0 || eventName === PRIVATE_NT_MESSAGE_EVENT)
        ? eventClientSequence
        : 0;
}

/** Build a normalized lookup key for any `MessageMeta` write/recall check path. */
export function buildMetaLookupKey(messageId: number, meta: MessageMeta): MessageIdLookupKey {
    return {
        isGroup: meta.isGroup,
        sessionId: meta.targetId,
        sequence: meta.sequence,
        eventName: meta.eventName,
        sequenceAuthoritative: meta.sequenceAuthoritative !== false,
        clientSequence: meta.clientSequence,
        privateDirection: meta.privateDirection,
        random: meta.random,
        timestamp: meta.timestamp,
        baseMessageId: messageId,
    };
}

/**
 * Build a normalized lookup key for `storeEvent` and `storeEventResolved`.
 *
 * When checking against an existing occupant in the same slot, preserves a
 * matching non-NT positive `sequence` and passes through any positive
 * `event.message_seq` (`clientSequence`) verbatim. Pre-migration directionless
 * meta-only rows (`private_direction = -1, has_data = 0`) with `client_sequence = 0`
 * enrich identically across both paths; direct `storeEvent` additionally enables
 * `allowLegacySeqOnlyClientSeq` for legacy events echoing `sequence` in `message_seq`,
 * whereas `storeEventResolved` keeps it disabled so colliding friend events cannot
 * clobber `temp_message` meta-only rows that carry a distinct `client_sequence`.
 */
export function buildEventLookupKey(input: EventLookupKeyInput): MessageIdLookupKey {
    const {
        messageId,
        isGroup,
        sessionId,
        sequence,
        eventName,
        event,
        sequenceAuthoritative,
        random,
        existing,
    } = input;
    const timestamp = toMessageInt(event.time);
    const eventClientSequence = toMessageInt(event.message_seq);
    const storedClientSeq = storedEventClientSequence(
        isGroup,
        sequence,
        eventName,
        eventClientSequence,
    );
    const preservesExistingNonNtPositiveSeq =
        existing !== undefined &&
        !isGroup &&
        eventName !== PRIVATE_NT_MESSAGE_EVENT &&
        existing.event_name === eventName &&
        existing.sequence > 0 &&
        existing.sequence === sequence;
    const normalizeNonNtPrivate =
        !isGroup && eventName !== PRIVATE_NT_MESSAGE_EVENT && !preservesExistingNonNtPositiveSeq;

    return {
        isGroup,
        sessionId,
        sequence: normalizeNonNtPrivate ? 0 : sequence,
        eventName,
        sequenceAuthoritative: sequenceAuthoritative !== false,
        clientSequence: isGroup
            ? 0
            : normalizeNonNtPrivate
              ? eventClientSequence > 0
                  ? eventClientSequence
                  : sequence
              : preservesExistingNonNtPositiveSeq && eventClientSequence > 0
                ? eventClientSequence
                : storedClientSeq,
        privateDirection: eventPrivateDirectionName(isGroup, event),
        ...(random !== undefined ? { random } : {}),
        timestamp,
        baseMessageId: messageId,
    };
}

export function isGroupSlotCollision(
    existing: MessageFullIdentityRow,
    key: MessageIdLookupKey,
): boolean {
    if (existing.is_group !== 1 || existing.session_id !== key.sessionId) {
        return true;
    }

    if (key.sequence > 0) {
        return existing.sequence !== key.sequence;
    }

    // Opaque sequence=0 group entries (e.g. OIDB-only file sends) never
    // share a slot with a sequenced message or a differently seeded entry.
    if (existing.sequence > 0) {
        return true;
    }

    if (key.random !== undefined && existing.random !== key.random) {
        return true;
    }

    if (
        key.timestamp !== undefined &&
        key.timestamp > 0 &&
        existing.timestamp > 0 &&
        existing.timestamp !== key.timestamp
    ) {
        return true;
    }

    return false;
}

export function isPrivateMetaHashCollision(
    existing: MessageFullIdentityRow,
    meta: MessageMeta,
    incomingDirection: number,
    allowLegacySeqOnlyClientSeq = false,
): boolean {
    if (existing.is_group !== 0 || existing.session_id !== meta.targetId) {
        return true;
    }

    const timestampsDrift =
        existing.timestamp > 0 &&
        meta.timestamp > 0 &&
        Math.abs(existing.timestamp - meta.timestamp) > PRIVATE_QUOTE_MAX_DRIFT_SECONDS;
    const existingIsNt = existing.event_name === PRIVATE_NT_MESSAGE_EVENT;
    const incomingIsNt = meta.eventName === PRIVATE_NT_MESSAGE_EVENT;

    if (
        existing.private_direction >= 0 &&
        incomingDirection >= 0 &&
        existing.private_direction !== incomingDirection
    ) {
        return true;
    }

    // Isolate directionless rows (e.g. temp_message with private_direction=-1) from
    // directed friend rows. Allow crossing only for:
    //  1) same conversation-wide NT sequence in PRIVATE_NT_MESSAGE_EVENT, or
    //  2) one-way direction enrichment (-1 -> 0/1) onto an authoritative meta-only
    //     row (`has_data === 0`) with matching positive sequence, compatible
    //     `client_sequence`, and event namespace within the quote drift window.
    if (existing.private_direction < 0 !== incomingDirection < 0) {
        const sameNtSeq =
            existingIsNt &&
            incomingIsNt &&
            existing.sequence > 0 &&
            existing.sequence === meta.sequence;
        const legacySeqEchoMatch =
            allowLegacySeqOnlyClientSeq &&
            existing.client_sequence > 0 &&
            meta.clientSequence === meta.sequence;
        const clientSeqCompatible =
            existing.client_sequence === 0 ||
            meta.clientSequence === existing.client_sequence ||
            legacySeqEchoMatch;
        const legacyMetaDirectionEnrichment =
            existing.private_direction < 0 &&
            incomingDirection >= 0 &&
            existing.has_data === 0 &&
            existing.sequence_authoritative === 1 &&
            meta.sequenceAuthoritative !== false &&
            existing.sequence > 0 &&
            existing.sequence === meta.sequence &&
            existing.event_name === meta.eventName &&
            clientSeqCompatible &&
            !timestampsDrift;

        if (!sameNtSeq && !legacyMetaDirectionEnrichment) {
            return true;
        }
    }

    if (existing.sequence > 0 && meta.sequence > 0) {
        // Conversation-wide NT sequence uniquely identifies a private message in a session.
        if (existingIsNt && incomingIsNt) {
            return existing.sequence !== meta.sequence;
        }

        // Allow upgrading an existing non-NT friend row to an NT metadata row when:
        //  1) `storeEvent`-first row (`client_sequence === 0`, `sequence === clientSeq`), or
        //  2) non-authoritative friend row (`sequence_authoritative === 0`, `sequence === client_sequence`).
        // Both require valid positive timestamps, matching known directions, equal
        // clientSequence, and stay within the quote drift window.
        if (!existingIsNt && incomingIsNt) {
            const upgradeableShape =
                (existing.client_sequence === 0 && existing.sequence === meta.clientSequence) ||
                (existing.sequence_authoritative === 0 &&
                    existing.client_sequence > 0 &&
                    existing.sequence === existing.client_sequence &&
                    existing.client_sequence === meta.clientSequence);

            return !(
                upgradeableShape &&
                existing.private_direction >= 0 &&
                incomingDirection >= 0 &&
                existing.private_direction === incomingDirection &&
                meta.clientSequence > 0 &&
                existing.timestamp > 0 &&
                meta.timestamp > 0 &&
                !timestampsDrift
            );
        }

        // Never cross-match a non-NT positive sequence against an existing NT row.
        if (existingIsNt) {
            return true;
        }

        // Both sides are non-NT with positive `sequence`: require identical namespace,
        // sequence, drift window, and compatible `clientSequence`.
        if (
            existing.event_name !== meta.eventName ||
            existing.sequence !== meta.sequence ||
            timestampsDrift
        ) {
            return true;
        }

        if (existing.client_sequence > 0 && meta.clientSequence > 0) {
            if (existing.client_sequence === meta.clientSequence) {
                return false;
            }

            return !(
                allowLegacySeqOnlyClientSeq &&
                existing.has_data === 0 &&
                existing.sequence_authoritative === 1 &&
                meta.sequenceAuthoritative !== false &&
                existing.private_direction < 0 &&
                incomingDirection >= 0 &&
                meta.clientSequence === meta.sequence
            );
        }

        if (existing.client_sequence === 0 && meta.clientSequence > 0) {
            // Existing `storeEvent`-first row carries `clientSeq` in `sequence`; do not
            // let a `temp_message` whose `ntMsgSeq` happens to equal that value clobber it.
            return existing.sequence !== meta.clientSequence;
        }

        if (existing.client_sequence > 0 && meta.clientSequence === 0) {
            if (
                existing.has_data === 0 &&
                existing.sequence_authoritative === 1 &&
                meta.sequenceAuthoritative !== false
            ) {
                return false;
            }

            return existing.client_sequence !== meta.sequence;
        }

        return false;
    }

    if (existing.sequence > 0 && meta.sequence === 0) {
        if (existingIsNt) {
            // Live `storeMeta(ntMsgSeq, clientSeq)` followed by `storeEventResolved(clientSeq)`
            // or a non-NT receipt matches only when `client_sequence` is present, equal, and
            // timestamps symmetrically guard against matching stale NT rows with `time = 0`.
            const timestampsCompatible =
                existing.timestamp > 0 || meta.timestamp > 0
                    ? existing.timestamp > 0 && meta.timestamp > 0 && !timestampsDrift
                    : true;
            return !(
                existing.client_sequence > 0 &&
                meta.clientSequence > 0 &&
                existing.client_sequence === meta.clientSequence &&
                timestampsCompatible
            );
        }

        return !(
            existing.event_name === meta.eventName &&
            meta.clientSequence > 0 &&
            (existing.client_sequence > 0
                ? existing.client_sequence === meta.clientSequence
                : existing.sequence === meta.clientSequence) &&
            !timestampsDrift
        );
    }

    if (existing.sequence === 0 && meta.sequence > 0) {
        if (existing.client_sequence <= 0) {
            return true;
        }

        if (meta.clientSequence > 0) {
            if (incomingIsNt && !existingIsNt) {
                return !(
                    existing.private_direction >= 0 &&
                    incomingDirection >= 0 &&
                    existing.private_direction === incomingDirection &&
                    existing.client_sequence === meta.clientSequence &&
                    existing.timestamp > 0 &&
                    meta.timestamp > 0 &&
                    !timestampsDrift
                );
            }

            return (
                existing.event_name !== meta.eventName ||
                existing.client_sequence !== meta.clientSequence ||
                timestampsDrift
            );
        }

        // Only compare `existing.client_sequence` against `meta.sequence` within the
        // same non-NT namespace; never match a conversation-wide NT sequence against
        // a non-NT sender-local `client_sequence`.
        if (
            incomingIsNt ||
            existing.event_name !== meta.eventName ||
            existing.client_sequence !== meta.sequence
        ) {
            return true;
        }

        return timestampsDrift;
    }

    // Both rows have sequence === 0 (non-NT clientSequence or opaque 0/0 rows).
    if (existing.client_sequence > 0 !== meta.clientSequence > 0) {
        return true;
    }

    if (existing.client_sequence > 0 && meta.clientSequence > 0) {
        if (existing.client_sequence !== meta.clientSequence) {
            return true;
        }

        if (existing.event_name !== meta.eventName) {
            return true;
        }

        return timestampsDrift;
    }

    return false;
}

export function resolveLegacySelfKeyedCanonicalPeer(
    existing: MessageFullIdentityRow,
    meta: MessageMeta,
    incomingDirection: number,
    existingData: string | null,
    allowReverse = false,
): number | null {
    if (
        existing.is_group !== 0 ||
        meta.isGroup ||
        existing.private_direction !== 1 ||
        incomingDirection !== 1 ||
        existing.event_name !== meta.eventName ||
        existing.sequence !== meta.sequence ||
        existing.client_sequence !== meta.clientSequence ||
        (existing.sequence <= 0 && existing.client_sequence <= 0) ||
        !existingData
    ) {
        return null;
    }

    if (
        (existing.event_name !== PRIVATE_NT_MESSAGE_EVENT || existing.sequence === 0) &&
        existing.timestamp > 0 &&
        meta.timestamp > 0 &&
        Math.abs(existing.timestamp - meta.timestamp) > PRIVATE_QUOTE_MAX_DRIFT_SECONDS
    ) {
        return null;
    }

    try {
        const parsed = JSON.parse(existingData) as JsonObject;

        if (parsed.post_type !== 'message_sent' || parsed.message_type !== 'private') {
            return null;
        }

        const userId = toMessageInt(parsed.user_id);
        const targetId = toMessageInt(parsed.target_id);

        if (userId <= 0 || targetId <= 0) {
            return null;
        }

        // Collision-resolved writes converge strictly one-way from a legacy self-keyed row
        // (`session_id = selfId`) to the canonical peer-keyed target (`meta.targetId = peerId`).
        // Direct `storeMeta` preserves `#659` bidirectional compatibility (`allowReverse = true`)
        // for explicit legacy self-keyed updates without wiping stored body/media.
        const matches =
            (existing.session_id === userId && meta.targetId === targetId) ||
            (allowReverse && existing.session_id === targetId && meta.targetId === userId);
        return matches ? targetId : null;
    } catch {
        return null;
    }
}

export function isLegacySelfKeyedOutgoingEquivalence(
    existing: MessageFullIdentityRow,
    meta: MessageMeta,
    incomingDirection: number,
    existingData: string | null,
    allowReverse = false,
): boolean {
    return (
        resolveLegacySelfKeyedCanonicalPeer(
            existing,
            meta,
            incomingDirection,
            existingData,
            allowReverse,
        ) !== null
    );
}
