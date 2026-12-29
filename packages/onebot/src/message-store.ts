import { SqliteDatabase, type SqliteRow, type SqliteStatement } from '@snowluma/sqlite';
import { createLogger } from '@snowluma/common/logger';
import type { JsonObject, MessageMeta } from './types';
import type { MessageElement } from '@snowluma/protocol/events';
import {
    cachedQuotePreview,
    isUsableQuoteTime,
    PRIVATE_QUOTE_MAX_DRIFT_SECONDS,
    selectPrivateQuote,
    type PrivateQuoteSource,
} from './private-quote';
import { openSqliteDb } from './sqlite-open';
import {
    mergeMessageMediaWithStatus,
    parseMessageMedia,
    serializeMessageMedia,
    snapshotMessageEvent,
    type MessageMedia,
} from './message-media';
import {
    PRIVATE_NT_MESSAGE_EVENT,
    hashMessageIdInt32,
    hashMessageIdInt32Probe,
    probeOpaqueMessageIdInt32,
} from './message-id';
import { createMessageStoreIndexes, prepareMessageStoreSchema } from './message-store-migration';

const log = createLogger('OneBot.MessageStore');
const MAX_MESSAGE_ID_PROBE_ATTEMPTS = 64;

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

export interface ReadSessionTargets {
    groupIds: number[];
    privateUserIds: number[];
}

export interface StoreEventOptions {
    /** False for locally reconstructed events whose sequence QQ never confirmed. */
    sequenceAuthoritative?: boolean;
    /** Optional QQ message random used to distinguish same-second opaque (seq=0) entries. */
    random?: number;
}

export interface StoreHistoryEventOptions extends StoreEventOptions {
    /**
     * Private history metadata that must become visible atomically with the
     * event body. Group history does not require a separate metadata write.
     */
    meta?: MessageMeta;
}

export class MessageStore {
    private readonly db: SqliteDatabase;
    private stmtStoreEvent!: SqliteStatement;
    private stmtReplaceEvent!: SqliteStatement;
    private stmtStoreMeta!: SqliteStatement;
    private stmtReplaceMeta!: SqliteStatement;
    private stmtFindEvent!: SqliteStatement;
    private stmtFindMedia!: SqliteStatement;
    private stmtFindIdentity!: SqliteStatement;
    private stmtFindGroupBySequence!: SqliteStatement;
    private stmtFindPrivateBySequence!: SqliteStatement;
    private stmtFindPrivateByClientSequence!: SqliteStatement;
    private stmtUpdateMedia!: SqliteStatement;
    private stmtFindMeta!: SqliteStatement;
    private stmtResolveReplyGroup!: SqliteStatement;
    private stmtResolveReplyPrivate!: SqliteStatement;
    private stmtListEventsAnchored!: SqliteStatement;
    private stmtListEventsAnchoredForward!: SqliteStatement;
    private stmtListEventsLatest!: SqliteStatement;
    private stmtFindLatestAuthoritativeSequence!: SqliteStatement;
    private stmtFindLatestPersistedAuthoritativeSequence!: SqliteStatement;
    private stmtListIncomingC2CSessions!: SqliteStatement;
    private stmtFindPrivateRecall!: SqliteStatement;
    private stmtFindPrivateReplyBySequence!: SqliteStatement;
    private stmtFindPrivateReplyByTime!: SqliteStatement;
    private stmtFindPrivateRecallTombstone!: SqliteStatement;
    private stmtUpsertPrivateRecallTombstone!: SqliteStatement;
    private stmtDeleteMessage!: SqliteStatement;

    readonly initialization: Promise<void>;

    constructor(dbPath: string) {
        // Replace .json extension with .db if present
        const finalPath = dbPath.replace(/\.json$/, '.db');
        this.db = openSqliteDb(finalPath);
        this.initialization = this.db.serial(async () => {
            await this.initSchema();

            // Prepare once. Statements survive for the lifetime of the
            // Database instance — `close()` finalizes them automatically.
            this.stmtStoreEvent = this.db.prepare(
                `INSERT INTO messages
         (message_hash, is_group, session_id, sequence, sequence_authoritative, event_name, client_sequence, private_direction, random, timestamp, data, media_data, classification_version)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
         ON CONFLICT(message_hash) DO UPDATE SET
           is_group = excluded.is_group,
           session_id = excluded.session_id,
           sequence = CASE WHEN excluded.is_group = 1 THEN excluded.sequence ELSE messages.sequence END,
           sequence_authoritative = CASE WHEN excluded.is_group = 1 THEN excluded.sequence_authoritative ELSE messages.sequence_authoritative END,
           event_name = CASE
             WHEN excluded.is_group = 1 THEN excluded.event_name
             ELSE messages.event_name
           END,
           client_sequence = CASE
             WHEN messages.client_sequence > 0 THEN messages.client_sequence
             WHEN excluded.client_sequence > 0 THEN excluded.client_sequence
             ELSE messages.client_sequence
           END,
           private_direction = CASE
             WHEN excluded.private_direction >= 0 THEN excluded.private_direction
             ELSE messages.private_direction
           END,
           random = CASE
             WHEN messages.random != 0 THEN messages.random
             WHEN excluded.random != 0 THEN excluded.random
             ELSE messages.random
           END,
           timestamp = excluded.timestamp,
           data = excluded.data,
           media_data = excluded.media_data,
           classification_version = CASE
             WHEN excluded.is_group = 1 THEN excluded.classification_version
             ELSE messages.classification_version
           END`,
            );

            this.stmtReplaceEvent = this.db.prepare(
                `INSERT INTO messages
         (message_hash, is_group, session_id, sequence, sequence_authoritative, event_name, client_sequence, private_direction, random, timestamp, data, media_data, classification_version)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
         ON CONFLICT(message_hash) DO UPDATE SET
           is_group = excluded.is_group,
           session_id = excluded.session_id,
           sequence = excluded.sequence,
           sequence_authoritative = excluded.sequence_authoritative,
           event_name = excluded.event_name,
           client_sequence = excluded.client_sequence,
           private_direction = excluded.private_direction,
           random = excluded.random,
           timestamp = excluded.timestamp,
           data = excluded.data,
           media_data = excluded.media_data,
           classification_version = excluded.classification_version`,
            );

            this.stmtStoreMeta = this.db.prepare(
                `INSERT INTO messages
         (message_hash, is_group, session_id, sequence, sequence_authoritative, event_name, client_sequence, private_direction, random, timestamp, classification_version)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
         ON CONFLICT(message_hash) DO UPDATE SET
           is_group = excluded.is_group,
           session_id = excluded.session_id,
           sequence = excluded.sequence,
           sequence_authoritative = excluded.sequence_authoritative,
           event_name = excluded.event_name,
           client_sequence = excluded.client_sequence,
           private_direction = excluded.private_direction,
           random = CASE
             WHEN excluded.random != 0 THEN excluded.random
             ELSE messages.random
           END,
           timestamp = CASE
             WHEN excluded.timestamp > 0 THEN excluded.timestamp
             ELSE messages.timestamp
           END,
           classification_version = excluded.classification_version`,
            );

            this.stmtReplaceMeta = this.db.prepare(
                `INSERT INTO messages
         (message_hash, is_group, session_id, sequence, sequence_authoritative, event_name, client_sequence, private_direction, random, timestamp, data, media_data, classification_version)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, 1)
         ON CONFLICT(message_hash) DO UPDATE SET
           is_group = excluded.is_group,
           session_id = excluded.session_id,
           sequence = excluded.sequence,
           sequence_authoritative = excluded.sequence_authoritative,
           event_name = excluded.event_name,
           client_sequence = excluded.client_sequence,
           private_direction = excluded.private_direction,
           random = excluded.random,
           timestamp = excluded.timestamp,
           data = NULL,
           media_data = NULL,
           classification_version = excluded.classification_version`,
            );

            this.stmtFindEvent = this.db.prepare(
                'SELECT data FROM messages WHERE message_hash = ? AND data IS NOT NULL',
            );

            this.stmtFindMedia = this.db.prepare(
                'SELECT is_group, session_id, sequence, event_name, client_sequence, private_direction, media_data FROM messages WHERE message_hash = ?',
            );
            this.stmtFindIdentity = this.db.prepare(
                'SELECT is_group, session_id, sequence, sequence_authoritative, event_name, client_sequence, private_direction, random, timestamp, media_data, (data IS NOT NULL) AS has_data FROM messages WHERE message_hash = ?',
            );
            this.stmtFindGroupBySequence = this.db.prepare(
                `SELECT message_hash
                 FROM messages
                 WHERE is_group = 1 AND session_id = ? AND sequence = ?
                 ORDER BY sequence_authoritative DESC, (data IS NOT NULL) DESC
                 LIMIT 1`,
            );
            this.stmtFindPrivateBySequence = this.db.prepare(
                `SELECT message_hash, sequence, sequence_authoritative, event_name, client_sequence, private_direction, timestamp
                 FROM messages
                 WHERE is_group = 0 AND session_id = ? AND sequence = ?
                 ORDER BY sequence_authoritative DESC, (data IS NOT NULL) DESC`,
            );
            this.stmtFindPrivateByClientSequence = this.db.prepare(
                `SELECT message_hash, sequence, sequence_authoritative, event_name, client_sequence, private_direction, timestamp
                 FROM messages
                 WHERE is_group = 0 AND session_id = ? AND client_sequence = ?
                 ORDER BY timestamp DESC, sequence DESC`,
            );
            this.stmtUpdateMedia = this.db.prepare(
                `UPDATE messages SET data = ?, media_data = ?
                 WHERE message_hash = ? AND data = ? AND media_data IS ?`,
            );

            this.stmtFindMeta = this.db.prepare(
                'SELECT is_group, session_id, sequence, sequence_authoritative, event_name, client_sequence, private_direction, random, timestamp FROM messages WHERE message_hash = ?',
            );

            this.stmtResolveReplyGroup = this.db.prepare(
                `SELECT sequence
           FROM messages
           WHERE is_group = 1 AND session_id = ? AND message_hash = ? AND sequence_authoritative = 1
           LIMIT 1`,
            );

            this.stmtResolveReplyPrivate = this.db.prepare(
                `SELECT CASE
             WHEN client_sequence > 0 THEN client_sequence
             ELSE sequence
           END AS sequence
           FROM messages
           WHERE is_group = 0 AND message_hash = ?
             AND (client_sequence > 0 OR sequence_authoritative = 1)
           LIMIT 1`,
            );

            this.stmtListEventsAnchored = this.db.prepare(
                `SELECT data
         FROM messages
         WHERE is_group = ? AND session_id = ? AND data IS NOT NULL
           AND sequence_authoritative = 1 AND sequence > 0 AND sequence <= ?
         ORDER BY sequence DESC
         LIMIT ?`,
            );

            this.stmtListEventsAnchoredForward = this.db.prepare(
                `SELECT data
         FROM messages
         WHERE is_group = ? AND session_id = ? AND data IS NOT NULL
           AND sequence_authoritative = 1 AND sequence > 0 AND sequence >= ?
         ORDER BY sequence ASC
         LIMIT ?`,
            );

            this.stmtListEventsLatest = this.db.prepare(
                `SELECT data
         FROM messages
         WHERE is_group = ? AND session_id = ? AND data IS NOT NULL
           AND sequence_authoritative = 1 AND sequence > 0
         ORDER BY sequence DESC
         LIMIT ?`,
            );

            this.stmtFindLatestAuthoritativeSequence = this.db.prepare(
                `SELECT sequence
         FROM messages
         WHERE is_group = ? AND session_id = ? AND sequence_authoritative = 1 AND sequence > 0
         ORDER BY sequence DESC
         LIMIT 1`,
            );

            this.stmtFindLatestPersistedAuthoritativeSequence = this.db.prepare(
                `SELECT sequence
         FROM messages
         WHERE is_group = ? AND session_id = ? AND data IS NOT NULL
           AND sequence_authoritative = 1 AND sequence > 0
         ORDER BY sequence DESC
         LIMIT 1`,
            );

            this.stmtListIncomingC2CSessions = this.db.prepare(
                `SELECT session_id
         FROM messages
         WHERE is_group = 0
           AND data IS NOT NULL
           AND json_extract(data, '$.post_type') = 'message'
           AND json_extract(data, '$.message_type') = 'private'
           AND json_extract(data, '$.sub_type') = 'friend'
         GROUP BY session_id
         ORDER BY session_id ASC`,
            );

            this.stmtFindPrivateRecall = this.db.prepare(
                `SELECT message_hash
         FROM messages
         WHERE is_group = 0 AND session_id = ? AND client_sequence = ?
           AND private_direction = ? AND timestamp <= ?
         ORDER BY timestamp DESC, sequence DESC
         LIMIT 1`,
            );

            this.stmtFindPrivateReplyBySequence = this.db.prepare(
                `SELECT message_hash, sequence, sequence_authoritative, client_sequence, timestamp, data
                 FROM messages
                 WHERE is_group = 0 AND session_id = ? AND private_direction = ?
                   AND client_sequence = ? AND timestamp BETWEEN ? AND ?
                 UNION
                 SELECT message_hash, sequence, sequence_authoritative, client_sequence, timestamp, data
                 FROM messages
                 WHERE is_group = 0 AND session_id = ? AND private_direction = ?
                   AND sequence = ? AND sequence_authoritative = 1 AND timestamp BETWEEN ? AND ?`,
            );
            this.stmtFindPrivateReplyByTime = this.db.prepare(
                `SELECT message_hash, sequence, sequence_authoritative, client_sequence, timestamp, data
                 FROM messages
                 WHERE is_group = 0 AND session_id = ? AND private_direction = ?
                   AND timestamp BETWEEN ? AND ?`,
            );

            this.stmtFindPrivateRecallTombstone = this.db.prepare(
                `SELECT recalled_at
         FROM private_recall_tombstones
         WHERE session_id = ? AND client_sequence = ? AND private_direction = ?`,
            );

            this.stmtUpsertPrivateRecallTombstone = this.db.prepare(
                `INSERT INTO private_recall_tombstones
           (session_id, client_sequence, private_direction, recalled_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(session_id, client_sequence, private_direction) DO UPDATE SET
           recalled_at = MAX(private_recall_tombstones.recalled_at, excluded.recalled_at)`,
            );

            this.stmtDeleteMessage = this.db.prepare('DELETE FROM messages WHERE message_hash = ?');
        });
        void this.initialization.catch(() => undefined);
    }

    async close(): Promise<void> {
        await this.initialization.catch(() => undefined);
        await this.db.close();
    }

    async storeEvent(
        messageId: number,
        isGroup: boolean,
        sessionId: number,
        sequence: number,
        eventName: string,
        event: JsonObject,
        options: StoreEventOptions = {},
    ): Promise<boolean> {
        event = snapshotMessageEvent(event);
        options = { ...options };
        return this.db.serial(async () => {
            await this.initialization;
            return this.storeEventLocked(
                messageId,
                isGroup,
                sessionId,
                sequence,
                eventName,
                event,
                options,
            );
        });
    }

    /**
     * Atomically resolve any 32-bit `message_hash` collision and persist the
     * event inside one `BEGIN IMMEDIATE` transaction, preserving unrelated
     * occupants and returning the effective stored `messageId`.
     */
    async storeEventResolved(
        baseMessageId: number,
        isGroup: boolean,
        sessionId: number,
        sequence: number,
        eventName: string,
        event: JsonObject,
        options: StoreEventOptions = {},
    ): Promise<{ stored: boolean; messageId: number }> {
        const snapshot = snapshotMessageEvent(event);
        const opts = { ...options };
        const result = await this.db.serial(async () => {
            await this.initialization;
            return this.runInImmediateTransaction(() =>
                this.storeEventResolvedLocked(
                    baseMessageId,
                    isGroup,
                    sessionId,
                    sequence,
                    eventName,
                    snapshot,
                    opts,
                ),
            );
        });

        if (result.stored && result.messageId !== baseMessageId) {
            event.message_id = result.messageId;
        }

        return result;
    }

    private async storeEventLocked(
        messageId: number,
        isGroup: boolean,
        sessionId: number,
        sequence: number,
        eventName: string,
        event: JsonObject,
        options: StoreEventOptions = {},
        writeMode: 'check' | 'merge' | 'replace' = 'check',
    ): Promise<boolean> {
        if (!isValidMessageId(messageId)) {
            return false;
        }

        const json = JSON.stringify(event);
        const timestamp = toInt(event.time);
        const privateDirection = eventPrivateDirection(isGroup, event);
        const privateDirectionName = eventPrivateDirectionName(isGroup, event);
        const eventClientSequence = toInt(event.message_seq);
        const storedClientSequence =
            !isGroup &&
            eventClientSequence > 0 &&
            (sequence === 0 || eventName === PRIVATE_NT_MESSAGE_EVENT)
                ? eventClientSequence
                : 0;
        const storedRandom = options.random ?? 0;
        const previous = (await this.stmtFindIdentity.get(messageId)) as
            MessageFullIdentityRow | undefined;

        let isHashCollision = false;

        if (writeMode === 'replace') {
            isHashCollision = previous !== undefined;
        } else if (writeMode === 'check' && previous !== undefined) {
            const preservesExistingNonNtPositiveSeq =
                !isGroup &&
                eventName !== PRIVATE_NT_MESSAGE_EVENT &&
                previous.event_name === eventName &&
                previous.sequence > 0 &&
                previous.sequence === sequence;
            const normalizeNonNtPrivate =
                !isGroup &&
                eventName !== PRIVATE_NT_MESSAGE_EVENT &&
                !preservesExistingNonNtPositiveSeq;
            const lookupKey: MessageIdLookupKey = {
                isGroup,
                sessionId,
                sequence: normalizeNonNtPrivate ? 0 : sequence,
                eventName,
                sequenceAuthoritative: options.sequenceAuthoritative !== false,
                clientSequence: isGroup
                    ? 0
                    : normalizeNonNtPrivate
                      ? eventClientSequence > 0
                          ? eventClientSequence
                          : sequence
                      : preservesExistingNonNtPositiveSeq &&
                          previous.client_sequence > 0 &&
                          eventClientSequence === previous.client_sequence
                        ? eventClientSequence
                        : storedClientSequence,
                privateDirection: privateDirectionName,
                ...(options.random !== undefined ? { random: options.random } : {}),
                timestamp,
                baseMessageId: messageId,
            };
            isHashCollision = await this.isKeySlotCollisionLocked(
                messageId,
                previous,
                lookupKey,
                privateDirection,
            );
        }

        if (privateDirection >= 0) {
            const matchedExistingClientSequence =
                !isHashCollision &&
                previous !== undefined &&
                previous.is_group === 0 &&
                previous.session_id === sessionId &&
                previous.client_sequence > 0
                    ? previous.client_sequence
                    : 0;
            const clientSequence =
                matchedExistingClientSequence > 0
                    ? matchedExistingClientSequence
                    : eventClientSequence;

            if (
                clientSequence > 0 &&
                (await this.isPrivateMessageRecalled(
                    sessionId,
                    clientSequence,
                    privateDirection === 1,
                    timestamp,
                ))
            ) {
                if (!isHashCollision) {
                    await this.stmtDeleteMessage.run(messageId);
                }

                log.debug(
                    'suppressed recalled private event: peer=%d clientSeq=%d self=%s messageId=%d',
                    sessionId,
                    clientSequence,
                    String(privateDirection === 1),
                    messageId,
                );
                return false;
            }
        }

        const nextMedia = serializeMessageMedia(event);

        if (isHashCollision && previous !== undefined) {
            log.warn(
                'message_hash collision on storeEvent: messageId=%d prev=(group=%d session=%d seq=%d clientSeq=%d) next=(group=%d session=%d seq=%d clientSeq=%d); replacing stored row',
                messageId,
                previous.is_group,
                previous.session_id,
                previous.sequence,
                previous.client_sequence,
                isGroup ? 1 : 0,
                sessionId,
                sequence,
                eventClientSequence,
            );
            await this.stmtReplaceEvent.run(
                messageId,
                isGroup ? 1 : 0,
                sessionId,
                sequence,
                options.sequenceAuthoritative === false ? 0 : 1,
                eventName,
                storedClientSequence,
                privateDirection,
                storedRandom,
                timestamp,
                json,
                nextMedia,
            );
        } else {
            const { media, conflicted } = mergeMessageMediaWithStatus(
                previous?.media_data ?? null,
                nextMedia,
            );

            if (conflicted) {
                log.warn(
                    'preserving existing event and media due to media metadata conflict on storeEvent: messageId=%d',
                    messageId,
                );
            } else {
                await this.stmtStoreEvent.run(
                    messageId,
                    isGroup ? 1 : 0,
                    sessionId,
                    sequence,
                    options.sequenceAuthoritative === false ? 0 : 1,
                    eventName,
                    storedClientSequence,
                    privateDirection,
                    storedRandom,
                    timestamp,
                    json,
                    media,
                );
            }
        }

        return true;
    }

    private async storeEventResolvedLocked(
        baseMessageId: number,
        isGroup: boolean,
        sessionId: number,
        sequence: number,
        eventName: string,
        event: JsonObject,
        options: StoreEventOptions = {},
    ): Promise<{ stored: boolean; messageId: number }> {
        if (!isValidMessageId(baseMessageId)) {
            return { stored: false, messageId: baseMessageId };
        }

        const timestamp = toInt(event.time);
        const privateDirection = eventPrivateDirection(isGroup, event);
        const privateDirectionName = eventPrivateDirectionName(isGroup, event);
        const eventClientSequence = toInt(event.message_seq);
        const lookupKey: MessageIdLookupKey = {
            isGroup,
            sessionId,
            sequence: !isGroup && eventName !== PRIVATE_NT_MESSAGE_EVENT ? 0 : sequence,
            eventName,
            sequenceAuthoritative: options.sequenceAuthoritative !== false,
            clientSequence: isGroup
                ? 0
                : eventClientSequence > 0
                  ? eventClientSequence
                  : eventName !== PRIVATE_NT_MESSAGE_EVENT
                    ? sequence
                    : 0,
            privateDirection: privateDirectionName,
            ...(options.random !== undefined ? { random: options.random } : {}),
            timestamp,
            baseMessageId,
        };
        const occupant = (await this.stmtFindIdentity.get(baseMessageId)) as
            MessageFullIdentityRow | undefined;

        if (
            occupant !== undefined &&
            !(await this.isKeySlotCollisionLocked(
                baseMessageId,
                occupant,
                lookupKey,
                privateDirection,
            ))
        ) {
            const stored = await this.storeEventLocked(
                baseMessageId,
                isGroup,
                sessionId,
                sequence,
                eventName,
                event,
                options,
                'merge',
            );
            return { stored, messageId: baseMessageId };
        }

        if (privateDirection >= 0 && (lookupKey.clientSequence ?? 0) > 0) {
            const clientSeq = lookupKey.clientSequence as number;

            if (
                await this.isPrivateMessageRecalled(
                    sessionId,
                    clientSeq,
                    privateDirection === 1,
                    timestamp,
                )
            ) {
                const existingId = await this.findExistingMessageIdLocked(lookupKey, true);

                if (existingId !== null) {
                    await this.stmtDeleteMessage.run(existingId);
                }

                log.debug(
                    'suppressed recalled private event: peer=%d clientSeq=%d self=%s messageId=%d',
                    sessionId,
                    clientSeq,
                    String(privateDirection === 1),
                    existingId ?? baseMessageId,
                );
                return { stored: false, messageId: existingId ?? baseMessageId };
            }
        }

        const resolved = await this.resolveMessageIdLocked(lookupKey, true);
        const targetId = resolved.messageId;

        if (resolved.attempt > 0 && resolved.collidedWith && !resolved.exhausted) {
            log.warn(
                'message_hash collision resolved on storeEvent: baseId=%d resolvedId=%d attempt=%d prev=(group=%d session=%d seq=%d clientSeq=%d) next=(group=%d session=%d seq=%d clientSeq=%d); preserving existing row',
                resolved.baseId,
                targetId,
                resolved.attempt,
                resolved.collidedWith.is_group,
                resolved.collidedWith.session_id,
                resolved.collidedWith.sequence,
                resolved.collidedWith.client_sequence,
                isGroup ? 1 : 0,
                sessionId,
                sequence,
                eventClientSequence,
            );
        }

        const eventToStore =
            targetId === baseMessageId ? event : { ...event, message_id: targetId };
        const stored = await this.storeEventLocked(
            targetId,
            isGroup,
            sessionId,
            sequence,
            eventName,
            eventToStore,
            options,
            resolved.exhausted ? 'replace' : 'merge',
        );
        return { stored, messageId: targetId };
    }

    /** Enrich a read record without changing its identity or restoring a removed row. */
    async updateMedia(
        messageId: number,
        expected: JsonObject,
        updated: JsonObject,
    ): Promise<boolean> {
        const before = JSON.stringify(expected);
        updated = snapshotMessageEvent(updated);
        return this.db.serial(async () => {
            await this.initialization;
            const previous = (await this.stmtFindMedia.get(messageId)) as
                { media_data: string | null } | undefined;
            const { media, conflicted } = mergeMessageMediaWithStatus(
                previous?.media_data ?? null,
                serializeMessageMedia(updated),
            );

            if (conflicted) {
                log.warn(
                    'rejecting updateMedia due to media metadata conflict: messageId=%d',
                    messageId,
                );
                return false;
            }

            const result = await this.stmtUpdateMedia.run(
                JSON.stringify(updated),
                media,
                messageId,
                before,
                previous?.media_data ?? null,
            );
            return result.changes === 1;
        });
    }

    async findMedia(messageId: number): Promise<MessageMedia[] | null> {
        return this.db.serial(async () => {
            await this.initialization;

            if (!isValidMessageId(messageId)) {
                return null;
            }

            const row = (await this.stmtFindMedia.get(messageId)) as
                { media_data: string | null } | undefined;
            return row?.media_data != null ? parseMessageMedia(row.media_data) : null;
        });
    }

    /**
     * Resolve a collision-free 32-bit OneBot message id for a logical message
     * identity. Reuses an already stored row's id when present; otherwise starts
     * at the canonical hash and probes deterministically past occupied slots so
     * distinct messages from other groups/chats never overwrite each other.
     */
    async resolveMessageId(key: MessageIdLookupKey): Promise<number> {
        const snapshot: MessageIdLookupKey = { ...key };
        return this.db.serial(async () => {
            await this.initialization;
            return (await this.resolveMessageIdLocked(snapshot)).messageId;
        });
    }

    /**
     * Store message metadata at a collision-free 32-bit message id derived from
     * `baseMessageId` and `meta`. Existing rows belonging to other chats or
     * sequences are preserved untouched while the incoming message settles on a
     * deterministic probed id.
     */
    async storeMetaResolved(baseMessageId: number, meta: MessageMeta): Promise<number> {
        meta = { ...meta };
        return this.db.serial(async () => {
            await this.initialization;
            return this.runInImmediateTransaction(() =>
                this.storeMetaResolvedLocked(baseMessageId, meta),
            );
        });
    }

    /** Atomically store a batch of metadata entries with collision-free ids. */
    async storeMetasResolved(
        entries: ReadonlyArray<{ messageId: number; meta: MessageMeta }>,
    ): Promise<number[]> {
        entries = structuredClone(entries);
        return this.db.serial(async () => {
            await this.initialization;

            if (entries.length === 0) {
                return [];
            }

            return this.runInImmediateTransaction(async () => {
                const resolvedIds: number[] = [];

                for (const { messageId, meta } of entries) {
                    resolvedIds.push(await this.storeMetaResolvedLocked(messageId, meta));
                }

                return resolvedIds;
            });
        });
    }

    private async storeMetaResolvedLocked(
        baseMessageId: number,
        meta: MessageMeta,
    ): Promise<number> {
        if (!isValidMessageId(baseMessageId)) {
            return baseMessageId;
        }

        const privateDirection = encodePrivateDirection(meta.privateDirection);
        const lookupKey: MessageIdLookupKey = {
            isGroup: meta.isGroup,
            sessionId: meta.targetId,
            sequence: meta.sequence,
            eventName: meta.eventName,
            sequenceAuthoritative: meta.sequenceAuthoritative !== false,
            clientSequence: meta.clientSequence,
            privateDirection: meta.privateDirection,
            random: meta.random,
            timestamp: meta.timestamp,
            baseMessageId,
        };

        if (
            !meta.isGroup &&
            privateDirection >= 0 &&
            meta.clientSequence > 0 &&
            (await this.isPrivateMessageRecalled(
                meta.targetId,
                meta.clientSequence,
                privateDirection === 1,
                meta.timestamp,
            ))
        ) {
            const existingId = await this.findExistingMessageIdLocked(lookupKey, true);

            if (existingId !== null) {
                await this.stmtDeleteMessage.run(existingId);
            } else {
                const occupant = (await this.stmtFindIdentity.get(baseMessageId)) as
                    MessageFullIdentityRow | undefined;

                if (
                    occupant !== undefined &&
                    !(await this.isKeySlotCollisionLocked(
                        baseMessageId,
                        occupant,
                        lookupKey,
                        privateDirection,
                    ))
                ) {
                    await this.stmtDeleteMessage.run(baseMessageId);
                }
            }

            log.debug(
                'suppressed recalled private meta: peer=%d clientSeq=%d self=%s messageId=%d',
                meta.targetId,
                meta.clientSequence,
                String(privateDirection === 1),
                existingId ?? baseMessageId,
            );
            return existingId ?? baseMessageId;
        }

        const resolved = await this.resolveMessageIdLocked(lookupKey, true);

        if (resolved.exhausted && resolved.collidedWith) {
            log.warn(
                'message_hash collision probe exhausted on storeMeta: messageId=%d prev=(group=%d session=%d seq=%d clientSeq=%d) next=(group=%d session=%d seq=%d clientSeq=%d); clearing stale event and media',
                resolved.messageId,
                resolved.collidedWith.is_group,
                resolved.collidedWith.session_id,
                resolved.collidedWith.sequence,
                resolved.collidedWith.client_sequence,
                meta.isGroup ? 1 : 0,
                meta.targetId,
                meta.sequence,
                meta.clientSequence,
            );
            await this.stmtReplaceMeta.run(
                resolved.messageId,
                meta.isGroup ? 1 : 0,
                meta.targetId,
                meta.sequence,
                meta.sequenceAuthoritative === false ? 0 : 1,
                meta.eventName,
                meta.clientSequence,
                privateDirection,
                meta.random,
                meta.timestamp,
            );
            return resolved.messageId;
        }

        if (resolved.attempt > 0 && resolved.collidedWith) {
            log.warn(
                'message_hash collision resolved on storeMeta: baseId=%d resolvedId=%d attempt=%d prev=(group=%d session=%d seq=%d clientSeq=%d) next=(group=%d session=%d seq=%d clientSeq=%d); preserving existing row',
                resolved.baseId,
                resolved.messageId,
                resolved.attempt,
                resolved.collidedWith.is_group,
                resolved.collidedWith.session_id,
                resolved.collidedWith.sequence,
                resolved.collidedWith.client_sequence,
                meta.isGroup ? 1 : 0,
                meta.targetId,
                meta.sequence,
                meta.clientSequence,
            );
        }

        await this.stmtStoreMeta.run(
            resolved.messageId,
            meta.isGroup ? 1 : 0,
            meta.targetId,
            meta.sequence,
            meta.sequenceAuthoritative === false ? 0 : 1,
            meta.eventName,
            meta.clientSequence,
            privateDirection,
            meta.random,
            meta.timestamp,
        );
        return resolved.messageId;
    }

    private async findExistingMessageIdLocked(
        key: MessageIdLookupKey,
        forWrite = false,
    ): Promise<number | null> {
        if (!Number.isInteger(key.sessionId) || key.sessionId <= 0) {
            return null;
        }

        if (key.isGroup) {
            if (!Number.isInteger(key.sequence) || key.sequence <= 0) {
                return null;
            }

            const row = (await this.stmtFindGroupBySequence.get(key.sessionId, key.sequence)) as
                { message_hash: number } | undefined;
            return row && isValidMessageId(row.message_hash) ? row.message_hash : null;
        }

        const incomingDirection = encodePrivateDirection(key.privateDirection);

        if (key.eventName === PRIVATE_NT_MESSAGE_EVENT) {
            if (Number.isInteger(key.sequence) && key.sequence > 0) {
                const rows = (await this.stmtFindPrivateBySequence.all(
                    key.sessionId,
                    key.sequence,
                )) as PrivateIdentityCandidateRow[];

                for (const row of rows) {
                    if (
                        !isValidMessageId(row.message_hash) ||
                        row.event_name !== PRIVATE_NT_MESSAGE_EVENT
                    ) {
                        continue;
                    }

                    if (
                        incomingDirection >= 0 &&
                        row.private_direction >= 0 &&
                        row.private_direction !== incomingDirection
                    ) {
                        continue;
                    }

                    if (forWrite) {
                        const fullRow = (await this.stmtFindIdentity.get(row.message_hash)) as
                            MessageFullIdentityRow | undefined;

                        if (
                            fullRow !== undefined &&
                            (await this.isKeySlotCollisionLocked(
                                row.message_hash,
                                fullRow,
                                key,
                                incomingDirection,
                            ))
                        ) {
                            continue;
                        }
                    }

                    return row.message_hash;
                }
            }

            // A live storeEvent-first row can temporarily hold clientSeq in `sequence`
            // with `client_sequence = 0` before storeMeta supplies ntMsgSeq.
            // Never match against rows that already carry an authoritative NT sequence
            // (`PRIVATE_NT_MESSAGE_EVENT`), lack valid timestamps, or disagree on direction.
            if (Number.isInteger(key.clientSequence) && (key.clientSequence as number) > 0) {
                const rows = (await this.stmtFindPrivateBySequence.all(
                    key.sessionId,
                    key.clientSequence,
                )) as PrivateIdentityCandidateRow[];

                for (const row of rows) {
                    if (
                        !isValidMessageId(row.message_hash) ||
                        row.client_sequence !== 0 ||
                        row.event_name === PRIVATE_NT_MESSAGE_EVENT
                    ) {
                        continue;
                    }

                    if (incomingDirection >= 0 && row.private_direction !== incomingDirection) {
                        continue;
                    }

                    if (
                        key.timestamp === undefined ||
                        key.timestamp <= 0 ||
                        row.timestamp <= 0 ||
                        Math.abs(row.timestamp - key.timestamp) > PRIVATE_QUOTE_MAX_DRIFT_SECONDS
                    ) {
                        continue;
                    }

                    if (forWrite) {
                        const fullRow = (await this.stmtFindIdentity.get(row.message_hash)) as
                            MessageFullIdentityRow | undefined;

                        if (
                            fullRow !== undefined &&
                            (await this.isKeySlotCollisionLocked(
                                row.message_hash,
                                fullRow,
                                key,
                                incomingDirection,
                            ))
                        ) {
                            continue;
                        }
                    }

                    return row.message_hash;
                }
            }

            return null;
        }

        const lookupClientSeq =
            Number.isInteger(key.clientSequence) && (key.clientSequence as number) > 0
                ? (key.clientSequence as number)
                : Number.isInteger(key.sequence) && key.sequence > 0
                  ? key.sequence
                  : 0;

        if (lookupClientSeq <= 0) {
            return null;
        }

        const byClientSeq = (await this.stmtFindPrivateByClientSequence.all(
            key.sessionId,
            lookupClientSeq,
        )) as PrivateIdentityCandidateRow[];
        const bySeq = (await this.stmtFindPrivateBySequence.all(
            key.sessionId,
            lookupClientSeq,
        )) as PrivateIdentityCandidateRow[];

        // Deduplicate candidates by `message_hash` and restrict the `bySeq` fallback
        // exclusively to `storeEvent`-first rows (`client_sequence === 0`) so a stored
        // `temp_message` or non-NT history row's `ntMsgSeq` (`sequence`) is never
        // cross-matched against another message's `clientSequence`.
        const candidates: Array<{ row: PrivateIdentityCandidateRow; fromSeqFallback: boolean }> =
            [];
        const seenMessageIds = new Set<number>();

        for (const row of byClientSeq) {
            if (!isValidMessageId(row.message_hash) || seenMessageIds.has(row.message_hash)) {
                continue;
            }

            seenMessageIds.add(row.message_hash);
            candidates.push({ row, fromSeqFallback: false });
        }

        for (const row of bySeq) {
            if (
                !isValidMessageId(row.message_hash) ||
                seenMessageIds.has(row.message_hash) ||
                row.client_sequence !== 0
            ) {
                continue;
            }

            seenMessageIds.add(row.message_hash);
            candidates.push({ row, fromSeqFallback: true });
        }

        // Write-path non-NT event lookups (e.g. `storeEventResolved` fallback/recall
        // cleanup) can match a probed `PRIVATE_NT_MESSAGE_EVENT` metadata row by
        // `client_sequence`, mirroring `isPrivateMetaHashCollision`'s fast path.
        const allowNtClientSeqMatch =
            forWrite &&
            incomingDirection >= 0 &&
            key.sequence === 0 &&
            Number.isInteger(key.clientSequence) &&
            (key.clientSequence as number) > 0;

        for (const { row, fromSeqFallback } of candidates) {
            const eventNameMatches =
                row.event_name === key.eventName ||
                (!fromSeqFallback &&
                    allowNtClientSeqMatch &&
                    row.event_name === PRIVATE_NT_MESSAGE_EVENT);

            if (!eventNameMatches) {
                continue;
            }

            if (forWrite) {
                if (row.private_direction !== incomingDirection) {
                    continue;
                }
            } else if (
                incomingDirection >= 0 &&
                row.private_direction >= 0 &&
                row.private_direction !== incomingDirection
            ) {
                continue;
            }

            if (
                key.timestamp !== undefined &&
                key.timestamp > 0 &&
                row.timestamp > 0 &&
                Math.abs(row.timestamp - key.timestamp) > PRIVATE_QUOTE_MAX_DRIFT_SECONDS
            ) {
                continue;
            }

            if (forWrite) {
                const fullRow = (await this.stmtFindIdentity.get(row.message_hash)) as
                    MessageFullIdentityRow | undefined;

                if (
                    fullRow !== undefined &&
                    (await this.isKeySlotCollisionLocked(
                        row.message_hash,
                        fullRow,
                        key,
                        incomingDirection,
                    ))
                ) {
                    continue;
                }
            }

            return row.message_hash;
        }

        return null;
    }

    private async isKeySlotCollisionLocked(
        candidateId: number,
        existing: MessageFullIdentityRow,
        key: MessageIdLookupKey,
        incomingDirection: number,
    ): Promise<boolean> {
        if (key.isGroup) {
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

        const syntheticMeta: MessageMeta = {
            isGroup: false,
            targetId: key.sessionId,
            sequence: key.sequence,
            sequenceAuthoritative:
                key.sequenceAuthoritative ??
                (key.eventName === PRIVATE_NT_MESSAGE_EVENT && key.sequence > 0),
            eventName: key.eventName,
            clientSequence: key.clientSequence ?? 0,
            ...(key.privateDirection ? { privateDirection: key.privateDirection } : {}),
            random: key.random ?? 0,
            timestamp: key.timestamp ?? 0,
        };
        let collided = isPrivateMetaHashCollision(existing, syntheticMeta, incomingDirection);

        if (
            !collided &&
            existing.sequence === 0 &&
            existing.client_sequence === 0 &&
            syntheticMeta.sequence === 0 &&
            syntheticMeta.clientSequence === 0
        ) {
            const opaqueRandomDiffers = key.random !== undefined && existing.random !== key.random;
            const opaqueZeroRandomTimeDiffers =
                existing.random === 0 &&
                (key.random ?? 0) === 0 &&
                key.timestamp !== undefined &&
                key.timestamp > 0 &&
                existing.timestamp > 0 &&
                existing.timestamp !== key.timestamp;

            if (
                existing.event_name !== key.eventName ||
                opaqueRandomDiffers ||
                opaqueZeroRandomTimeDiffers ||
                (key.timestamp !== undefined &&
                    key.timestamp > 0 &&
                    existing.timestamp > 0 &&
                    Math.abs(existing.timestamp - key.timestamp) > PRIVATE_QUOTE_MAX_DRIFT_SECONDS)
            ) {
                collided = true;
            }
        }

        if (
            collided &&
            existing.is_group === 0 &&
            existing.private_direction === 1 &&
            incomingDirection === 1 &&
            existing.event_name === syntheticMeta.eventName &&
            existing.session_id !== syntheticMeta.targetId &&
            existing.sequence === syntheticMeta.sequence &&
            existing.client_sequence === syntheticMeta.clientSequence &&
            (existing.sequence > 0 || existing.client_sequence > 0)
        ) {
            const row = (await this.stmtFindEvent.get(candidateId)) as { data: string } | undefined;

            if (
                isLegacySelfKeyedOutgoingEquivalence(
                    existing,
                    syntheticMeta,
                    incomingDirection,
                    row?.data ?? null,
                )
            ) {
                collided = false;
            }
        }

        return collided;
    }

    private async resolveMessageIdLocked(
        key: MessageIdLookupKey,
        forWrite = false,
    ): Promise<ResolveMessageIdResult> {
        const keySeq = key.isGroup
            ? key.sequence
            : key.eventName === PRIVATE_NT_MESSAGE_EVENT
              ? key.sequence
              : key.clientSequence && key.clientSequence > 0
                ? key.clientSequence
                : key.sequence;
        const canonicalBase = hashMessageIdInt32(keySeq, key.sessionId, key.eventName);
        const baseId =
            key.baseMessageId !== undefined && isValidMessageId(key.baseMessageId)
                ? key.baseMessageId
                : canonicalBase;

        if (!Number.isInteger(key.sessionId) || key.sessionId <= 0) {
            return { messageId: baseId, baseId, attempt: 0, exhausted: false };
        }

        const existingId = await this.findExistingMessageIdLocked(key, forWrite);

        if (existingId !== null) {
            return { messageId: existingId, baseId, attempt: 0, exhausted: false };
        }

        const incomingDirection = encodePrivateDirection(key.privateDirection);
        const useKeyProbe = Number.isInteger(keySeq) && keySeq > 0 && baseId === canonicalBase;
        let firstCollidedWith: MessageFullIdentityRow | undefined;

        for (let attempt = 0; attempt <= MAX_MESSAGE_ID_PROBE_ATTEMPTS; attempt++) {
            const candidate =
                attempt === 0
                    ? baseId
                    : useKeyProbe
                      ? hashMessageIdInt32Probe(keySeq, key.sessionId, key.eventName, attempt)
                      : probeOpaqueMessageIdInt32(baseId, attempt);
            const occupant = (await this.stmtFindIdentity.get(candidate)) as
                MessageFullIdentityRow | undefined;

            if (occupant === undefined) {
                return {
                    messageId: candidate,
                    baseId,
                    attempt,
                    collidedWith: firstCollidedWith,
                    exhausted: false,
                };
            }

            const collided = await this.isKeySlotCollisionLocked(
                candidate,
                occupant,
                key,
                incomingDirection,
            );

            if (!collided) {
                return {
                    messageId: candidate,
                    baseId,
                    attempt,
                    collidedWith: firstCollidedWith,
                    exhausted: false,
                };
            }

            firstCollidedWith ??= occupant;
        }

        return {
            messageId: baseId,
            baseId,
            attempt: MAX_MESSAGE_ID_PROBE_ATTEMPTS,
            collidedWith: firstCollidedWith,
            exhausted: true,
        };
    }

    async storeMeta(messageId: number, meta: MessageMeta): Promise<void> {
        meta = { ...meta };
        return this.db.serial(async () => {
            await this.initialization;

            if (!isValidMessageId(messageId)) {
                return;
            }

            const privateDirection = encodePrivateDirection(meta.privateDirection);
            const existing = (await this.stmtFindIdentity.get(messageId)) as
                MessageFullIdentityRow | undefined;
            const lookupKey: MessageIdLookupKey = {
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
            const isHashCollision =
                existing !== undefined &&
                (await this.isKeySlotCollisionLocked(
                    messageId,
                    existing,
                    lookupKey,
                    privateDirection,
                ));

            if (
                !meta.isGroup &&
                privateDirection >= 0 &&
                meta.clientSequence > 0 &&
                (await this.isPrivateMessageRecalled(
                    meta.targetId,
                    meta.clientSequence,
                    privateDirection === 1,
                    meta.timestamp,
                ))
            ) {
                if (!isHashCollision) {
                    await this.stmtDeleteMessage.run(messageId);
                }

                log.debug(
                    'suppressed recalled private meta: peer=%d clientSeq=%d self=%s messageId=%d',
                    meta.targetId,
                    meta.clientSequence,
                    String(privateDirection === 1),
                    messageId,
                );
                return;
            }

            if (isHashCollision && existing) {
                log.warn(
                    'message_hash collision on storeMeta: messageId=%d prev=(group=%d session=%d seq=%d clientSeq=%d) next=(group=%d session=%d seq=%d clientSeq=%d); clearing stale event and media',
                    messageId,
                    existing.is_group,
                    existing.session_id,
                    existing.sequence,
                    existing.client_sequence,
                    meta.isGroup ? 1 : 0,
                    meta.targetId,
                    meta.sequence,
                    meta.clientSequence,
                );
                await this.stmtReplaceMeta.run(
                    messageId,
                    meta.isGroup ? 1 : 0,
                    meta.targetId,
                    meta.sequence,
                    meta.sequenceAuthoritative === false ? 0 : 1,
                    meta.eventName,
                    meta.clientSequence,
                    privateDirection,
                    meta.random,
                    meta.timestamp,
                );
            } else {
                await this.stmtStoreMeta.run(
                    messageId,
                    meta.isGroup ? 1 : 0,
                    meta.targetId,
                    meta.sequence,
                    meta.sequenceAuthoritative === false ? 0 : 1,
                    meta.eventName,
                    meta.clientSequence,
                    privateDirection,
                    meta.random,
                    meta.timestamp,
                );
            }
        });
    }

    async storeMetas(
        entries: ReadonlyArray<{ messageId: number; meta: MessageMeta }>,
    ): Promise<void> {
        entries = structuredClone(entries);
        return this.db.serial(async () => {
            await this.initialization;

            if (entries.length === 0) {
                return;
            }

            await this.runInImmediateTransaction(async () => {
                for (const { messageId, meta } of entries) {
                    await this.storeMeta(messageId, meta);
                }
            });
        });
    }

    private async runInImmediateTransaction<T>(work: () => T | Promise<T>): Promise<T> {
        await this.db.exec('BEGIN IMMEDIATE');

        try {
            const result = await work();
            await this.db.exec('COMMIT');
            return result;
        } catch (error) {
            try {
                await this.db.exec('ROLLBACK');
            } catch (rollbackError) {
                const originalMessage = error instanceof Error ? error.message : String(error);
                const rollbackMessage =
                    rollbackError instanceof Error ? rollbackError.message : String(rollbackError);
                throw new AggregateError(
                    [error, rollbackError],
                    `${originalMessage}; rollback also failed: ${rollbackMessage}`,
                    { cause: error },
                );
            }

            throw error;
        }
    }

    /**
     * Store one fetched history event atomically with collision resolution.
     *
     * Resolves 32-bit `message_hash` collisions inside the same `BEGIN IMMEDIATE`
     * transaction as the write so async fetch/conversion windows cannot TOCTOU-overwrite
     * an unrelated occupant, updating `event.message_id` when a probed slot is chosen.
     */
    async storeHistoryEvent(
        messageId: number,
        isGroup: boolean,
        sessionId: number,
        sequence: number,
        eventName: string,
        event: JsonObject,
        options: StoreHistoryEventOptions = {},
    ): Promise<boolean> {
        const snapshot = snapshotMessageEvent(event);
        const { meta, ...eventOptions } = options;
        const inferredDirection = eventPrivateDirectionName(isGroup, snapshot);
        const metaCopy = meta
            ? {
                  ...meta,
                  ...(meta.privateDirection === undefined && inferredDirection !== undefined
                      ? { privateDirection: inferredDirection }
                      : {}),
              }
            : undefined;
        const result = await this.db.serial(async () => {
            await this.initialization;
            return this.runInImmediateTransaction(async () => {
                if (!metaCopy) {
                    return this.storeEventResolvedLocked(
                        messageId,
                        isGroup,
                        sessionId,
                        sequence,
                        eventName,
                        snapshot,
                        eventOptions,
                    );
                }

                const privateDirection = encodePrivateDirection(metaCopy.privateDirection);

                if (
                    !metaCopy.isGroup &&
                    privateDirection >= 0 &&
                    metaCopy.clientSequence > 0 &&
                    (await this.isPrivateMessageRecalled(
                        metaCopy.targetId,
                        metaCopy.clientSequence,
                        privateDirection === 1,
                        metaCopy.timestamp,
                    ))
                ) {
                    const lookupKey: MessageIdLookupKey = {
                        isGroup: metaCopy.isGroup,
                        sessionId: metaCopy.targetId,
                        sequence: metaCopy.sequence,
                        eventName: metaCopy.eventName,
                        clientSequence: metaCopy.clientSequence,
                        privateDirection: metaCopy.privateDirection,
                        random: metaCopy.random,
                        timestamp: metaCopy.timestamp,
                        baseMessageId: messageId,
                    };
                    const existingId = await this.findExistingMessageIdLocked(lookupKey, true);

                    if (existingId !== null) {
                        await this.stmtDeleteMessage.run(existingId);
                    } else {
                        const occupant = (await this.stmtFindIdentity.get(messageId)) as
                            MessageFullIdentityRow | undefined;

                        if (
                            occupant !== undefined &&
                            !(await this.isKeySlotCollisionLocked(
                                messageId,
                                occupant,
                                lookupKey,
                                privateDirection,
                            ))
                        ) {
                            await this.stmtDeleteMessage.run(messageId);
                        }
                    }

                    log.debug(
                        'suppressed recalled private history event: peer=%d clientSeq=%d self=%s messageId=%d',
                        metaCopy.targetId,
                        metaCopy.clientSequence,
                        String(privateDirection === 1),
                        existingId ?? messageId,
                    );
                    return { stored: false, messageId: existingId ?? messageId };
                }

                const resolvedId = await this.storeMetaResolvedLocked(messageId, metaCopy);
                const eventToStore =
                    resolvedId === messageId ? snapshot : { ...snapshot, message_id: resolvedId };
                const stored = await this.storeEventLocked(
                    resolvedId,
                    isGroup,
                    sessionId,
                    sequence,
                    eventName,
                    eventToStore,
                    eventOptions,
                    'merge',
                );
                return { stored, messageId: resolvedId };
            });
        });

        if (result.stored && result.messageId !== messageId) {
            event.message_id = result.messageId;
        }

        return result.stored;
    }

    async findEvent(messageId: number): Promise<JsonObject | null> {
        return this.db.serial(async () => {
            await this.initialization;

            if (!isValidMessageId(messageId)) {
                return null;
            }

            const row = (await this.stmtFindEvent.get(messageId)) as { data: string } | undefined;

            if (!row?.data) {
                return null;
            }

            try {
                return JSON.parse(row.data) as JsonObject;
            } catch {
                return null;
            }
        });
    }

    async findMeta(messageId: number): Promise<MessageMeta | null> {
        return this.db.serial(async () => {
            await this.initialization;

            if (!isValidMessageId(messageId)) {
                return null;
            }

            const row = (await this.stmtFindMeta.get(messageId)) as
                | {
                      is_group: number;
                      session_id: number;
                      sequence: number;
                      sequence_authoritative: number;
                      event_name: string;
                      client_sequence: number;
                      private_direction: number;
                      random: number;
                      timestamp: number;
                  }
                | undefined;

            if (!row) {
                return null;
            }

            return {
                isGroup: row.is_group === 1,
                targetId: row.session_id,
                sequence: row.sequence,
                sequenceAuthoritative: row.sequence_authoritative === 1,
                eventName: row.event_name,
                clientSequence: row.client_sequence,
                ...(row.private_direction === 0
                    ? { privateDirection: 'incoming' as const }
                    : row.private_direction === 1
                      ? { privateDirection: 'outgoing' as const }
                      : {}),
                random: row.random,
                timestamp: row.timestamp,
            };
        });
    }

    async resolveReplySequence(
        isGroup: boolean,
        sessionId: number,
        messageId: number,
    ): Promise<number | null> {
        return this.db.serial(async () => {
            await this.initialization;

            if (!Number.isInteger(sessionId) || sessionId <= 0 || !isValidMessageId(messageId)) {
                return null;
            }

            // For private messages, we cannot rely on session_id matching because:
            // - When receiving: session_id is the sender's UIN
            // - When sending reply: sessionId parameter is the recipient's UIN (who we're sending to)
            // So for private messages, we only match by message_hash and is_group flag.
            // Replies use ContentHead field 5 (sender-local client sequence), while
            // `sequence` stores field 11 for bidirectional history pagination.
            const row = isGroup
                ? ((await this.stmtResolveReplyGroup.get(sessionId, messageId)) as
                      { sequence: number } | undefined)
                : ((await this.stmtResolveReplyPrivate.get(messageId)) as
                      { sequence: number } | undefined);

            if (!row || !Number.isInteger(row.sequence) || row.sequence <= 0) {
                return null;
            }

            return row.sequence;
        });
    }

    /**
     * Resolve a sender-local C2C sequence to the stored OneBot id. Direction and
     * timestamp are part of the key because QQ can reuse the same client sequence
     * in the opposite direction and after a client restart.
     */
    async findPrivateMessageId(
        sessionId: number,
        clientSequence: number,
        sentBySelf: boolean,
        atOrBefore?: number,
    ): Promise<number | null> {
        return this.db.serial(async () => {
            await this.initialization;
            const upperTimestamp = atOrBefore === undefined ? Number.MAX_SAFE_INTEGER : atOrBefore;
            validatePrivateRecallKey(
                sessionId,
                clientSequence,
                upperTimestamp,
                'message lookup time',
            );
            const row = (await this.stmtFindPrivateRecall.get(
                sessionId,
                clientSequence,
                sentBySelf ? 1 : 0,
                upperTimestamp,
            )) as { message_hash: number } | undefined;

            if (!row) {
                return null;
            }

            if (!isValidMessageId(row.message_hash)) {
                throw new Error(
                    `private message lookup matched invalid message id ${String(row.message_hash)}`,
                );
            }

            return row.message_hash;
        });
    }

    /** Resolve quotes independently of recall lookup: a reused sequence is not an identity. */
    async resolvePrivateReplyMessageId(
        sessionId: number,
        replySequence: number,
        sentBySelf: boolean,
        timestamp?: number,
        replyElements?: readonly MessageElement[],
        excludedMessage?: PrivateQuoteSource,
    ): Promise<number | null> {
        return this.db.serial(async () => {
            await this.initialization;
            const hasTime = isUsableQuoteTime(timestamp);
            const lower = hasTime ? timestamp - PRIVATE_QUOTE_MAX_DRIFT_SECONDS : 0;
            const upper = hasTime
                ? timestamp + PRIVATE_QUOTE_MAX_DRIFT_SECONDS
                : Number.MAX_SAFE_INTEGER;
            const key = {
                sequence: replySequence,
                sentBySelf,
                timestamp,
                elements: replyElements,
                exclude: excludedMessage,
            };
            const rows =
                Number.isSafeInteger(replySequence) && replySequence > 0
                    ? ((await this.stmtFindPrivateReplyBySequence.all(
                          sessionId,
                          sentBySelf ? 1 : 0,
                          replySequence,
                          lower,
                          upper,
                          sessionId,
                          sentBySelf ? 1 : 0,
                          replySequence,
                          lower,
                          upper,
                      )) as PrivateReplyRow[])
                    : [];
            let selected = selectPrivateQuote(rows.map(privateReplyCandidate), key);

            if (!selected.candidate && selected.reason !== 'ambiguous' && sentBySelf && hasTime) {
                const nearby = (await this.stmtFindPrivateReplyByTime.all(
                    sessionId,
                    1,
                    lower,
                    upper,
                )) as PrivateReplyRow[];
                selected = selectPrivateQuote(nearby.map(privateReplyCandidate), key);
            }

            log.trace(
                'private quote lookup: peer=%d seq=%d outgoing=%s time=%s result=%s messageId=%s',
                sessionId,
                replySequence,
                sentBySelf,
                timestamp,
                selected.reason,
                selected.candidate?.id ?? 'unknown',
            );
            return selected.candidate?.id ?? null;
        });
    }

    async listSessionEvents(
        isGroup: boolean,
        sessionId: number,
        count = 20,
        anchorSequence?: number,
        reverseOrder = true,
    ): Promise<JsonObject[]> {
        return this.db.serial(async () => {
            await this.initialization;

            if (!Number.isInteger(sessionId) || sessionId <= 0) {
                return [];
            }

            const limit = normalizePositiveInt(count, 20, 200);
            const hasAnchor = Number.isInteger(anchorSequence) && (anchorSequence as number) > 0;
            const anchor = hasAnchor ? (anchorSequence as number) : 0;

            const rows = hasAnchor
                ? reverseOrder
                    ? await this.stmtListEventsAnchored.all(
                          isGroup ? 1 : 0,
                          sessionId,
                          anchor,
                          limit,
                      )
                    : await this.stmtListEventsAnchoredForward.all(
                          isGroup ? 1 : 0,
                          sessionId,
                          anchor,
                          limit,
                      )
                : await this.stmtListEventsLatest.all(isGroup ? 1 : 0, sessionId, limit);

            const result: JsonObject[] = [];

            for (const row of rows as Array<{ data: string }>) {
                if (!row?.data) {
                    continue;
                }

                try {
                    const parsed = JSON.parse(row.data) as JsonObject;
                    result.push(parsed);
                } catch {
                    // Ignore malformed rows to avoid breaking history APIs.
                }
            }

            // Backward/latest queries are selected DESC, while forward queries already
            // arrive ASC. Always expose chronological order to API consumers.
            if (!hasAnchor || reverseOrder) {
                result.reverse();
            }

            return result;
        });
    }

    async findLatestAuthoritativeSequence(
        isGroup: boolean,
        sessionId: number,
    ): Promise<number | null> {
        return this.db.serial(async () => {
            await this.initialization;

            if (!Number.isInteger(sessionId) || sessionId <= 0) {
                return null;
            }

            const row = (await this.stmtFindLatestAuthoritativeSequence.get(
                isGroup ? 1 : 0,
                sessionId,
            )) as { sequence: number } | undefined;

            if (!row || !Number.isInteger(row.sequence) || row.sequence <= 0) {
                return null;
            }

            return row.sequence;
        });
    }

    /**
     * Return the latest server-confirmed sequence whose OneBot event body is
     * actually present. Automatic history backfill must use this cursor so a
     * metadata-only live row cannot hide a missing event body.
     */
    async findLatestPersistedAuthoritativeSequence(
        isGroup: boolean,
        sessionId: number,
    ): Promise<number | null> {
        return this.db.serial(async () => {
            await this.initialization;

            if (!Number.isInteger(sessionId) || sessionId <= 0) {
                return null;
            }

            const row = (await this.stmtFindLatestPersistedAuthoritativeSequence.get(
                isGroup ? 1 : 0,
                sessionId,
            )) as { sequence: number } | undefined;

            if (!row || !Number.isInteger(row.sequence) || row.sequence <= 0) {
                return null;
            }

            return row.sequence;
        });
    }

    /**
     * Resolve a private recall's sender-local client sequence to the OneBot
     * message id and remove the cached row. The protocol recall notice does not
     * carry the bidirectional NT sequence, so this lookup must happen before the
     * notice is converted.
     */
    async recordPrivateRecall(
        sessionId: number,
        clientSequence: number,
        recalledBySelf: boolean,
        recalledAt: number,
    ): Promise<number | null> {
        return this.db.serial(async () => {
            await this.initialization;
            validatePrivateRecallKey(sessionId, clientSequence, recalledAt);
            const direction = recalledBySelf ? 1 : 0;

            const removedMessageId = await this.runInImmediateTransaction(async () => {
                await this.stmtUpsertPrivateRecallTombstone.run(
                    sessionId,
                    clientSequence,
                    direction,
                    recalledAt,
                );
                const row = (await this.stmtFindPrivateRecall.get(
                    sessionId,
                    clientSequence,
                    direction,
                    recalledAt,
                )) as { message_hash: number } | undefined;

                if (!row) {
                    return null;
                }

                if (!isValidMessageId(row.message_hash)) {
                    throw new Error(
                        `private recall matched invalid message id ${String(row.message_hash)}`,
                    );
                }

                const deleted = await this.stmtDeleteMessage.run(row.message_hash);

                if (Number(deleted.changes) !== 1) {
                    throw new Error(
                        `private recall cache deletion lost row message=${row.message_hash} peer=${sessionId} clientSeq=${clientSequence}`,
                    );
                }

                return row.message_hash;
            });

            if (removedMessageId !== null) {
                log.debug(
                    'private recall removed cached message: peer=%d clientSeq=%d self=%s messageId=%d',
                    sessionId,
                    clientSequence,
                    String(recalledBySelf),
                    removedMessageId,
                );
            }

            return removedMessageId;
        });
    }

    async isPrivateMessageRecalled(
        sessionId: number,
        clientSequence: number,
        sentBySelf: boolean,
        messageTime: number,
    ): Promise<boolean> {
        return this.db.serial(async () => {
            await this.initialization;
            validatePrivateRecallKey(sessionId, clientSequence, messageTime, 'message time');
            const row = (await this.stmtFindPrivateRecallTombstone.get(
                sessionId,
                clientSequence,
                sentBySelf ? 1 : 0,
            )) as { recalled_at: number } | undefined;
            return row !== undefined && row.recalled_at >= messageTime;
        });
    }

    /**
     * Build read-report targets from current groups plus genuine incoming C2C
     * sessions. `is_group = 0` alone is insufficient: group temp sessions use
     * the same storage lane, and sent-message echoes may be keyed by self UIN.
     * Only an incoming `sub_type=friend` event can represent unread C2C state.
     */
    async listReadSessions(currentGroupIds: readonly number[]): Promise<ReadSessionTargets> {
        return this.db.serial(async () => {
            await this.initialization;
            const groupIds: number[] = [];
            const seenGroups = new Set<number>();

            for (const groupId of currentGroupIds) {
                if (!Number.isSafeInteger(groupId) || groupId <= 0) {
                    throw new Error(
                        `current group list contains invalid group id ${String(groupId)}`,
                    );
                }

                if (!seenGroups.has(groupId)) {
                    seenGroups.add(groupId);
                    groupIds.push(groupId);
                }
            }

            const rows = (await this.stmtListIncomingC2CSessions.all()) as Array<{
                session_id: number;
            }>;
            const privateUserIds: number[] = [];

            for (const row of rows) {
                if (!Number.isSafeInteger(row.session_id) || row.session_id <= 0) {
                    throw new Error(
                        `messages database contains invalid session id ${String(row.session_id)}`,
                    );
                }

                privateUserIds.push(row.session_id);
            }

            return { groupIds, privateUserIds };
        });
    }

    private async initSchema(): Promise<void> {
        const messagesTableExists =
            (await this.db
                .prepare(
                    `
      SELECT 1 AS present
      FROM sqlite_schema
      WHERE type = 'table' AND name = 'messages'
    `,
                )
                .get()) !== undefined;
        await this.db.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        message_hash    INTEGER PRIMARY KEY,
        is_group        INTEGER NOT NULL,
        session_id      INTEGER NOT NULL,
        sequence        INTEGER NOT NULL,
        sequence_authoritative INTEGER NOT NULL DEFAULT 1,
        event_name      TEXT NOT NULL,
        client_sequence INTEGER NOT NULL DEFAULT 0,
        private_direction INTEGER NOT NULL DEFAULT -1,
        random          INTEGER NOT NULL DEFAULT 0,
        timestamp       INTEGER NOT NULL DEFAULT 0,
        data            TEXT,
        classification_version INTEGER NOT NULL DEFAULT 1
      )
    `);
        await prepareMessageStoreSchema(this.db);
        await this.db.exec(`
      CREATE TABLE IF NOT EXISTS private_recall_tombstones (
        session_id       INTEGER NOT NULL,
        client_sequence  INTEGER NOT NULL,
        private_direction INTEGER NOT NULL CHECK(private_direction IN (0, 1)),
        recalled_at      INTEGER NOT NULL,
        PRIMARY KEY (session_id, client_sequence, private_direction)
      )
    `);

        if (!messagesTableExists) {
            await createMessageStoreIndexes(this.db);
        }
    }
}

interface MessageIdentityRow {
    is_group: number;
    session_id: number;
    sequence: number;
    event_name: string;
    client_sequence: number;
    private_direction: number;
    media_data: string | null;
}

interface MessageFullIdentityRow extends MessageIdentityRow {
    sequence_authoritative: number;
    random: number;
    timestamp: number;
    has_data: number;
}

interface PrivateIdentityCandidateRow extends SqliteRow {
    message_hash: number;
    sequence: number;
    sequence_authoritative: number;
    event_name: string;
    client_sequence: number;
    private_direction: number;
    timestamp: number;
}

interface ResolveMessageIdResult {
    messageId: number;
    baseId: number;
    attempt: number;
    collidedWith?: MessageFullIdentityRow;
    exhausted: boolean;
}

function isPrivateMetaHashCollision(
    existing: MessageFullIdentityRow,
    meta: MessageMeta,
    incomingDirection: number,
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
    //     row (`has_data === 0`) with matching positive sequence and event namespace
    //     within the quote drift window.
    if (existing.private_direction < 0 !== incomingDirection < 0) {
        const sameNtSeq =
            existingIsNt &&
            incomingIsNt &&
            existing.sequence > 0 &&
            existing.sequence === meta.sequence;
        const legacyMetaDirectionEnrichment =
            existing.private_direction < 0 &&
            incomingDirection >= 0 &&
            existing.has_data === 0 &&
            existing.sequence_authoritative === 1 &&
            meta.sequenceAuthoritative !== false &&
            existing.sequence > 0 &&
            existing.sequence === meta.sequence &&
            existing.event_name === meta.eventName &&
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

        // An existing `storeEvent`-first non-NT row holds `clientSeq` in `sequence` with
        // `client_sequence = 0`; allow upgrading it to an NT metadata row only when
        // direction, clientSequence, and drift all match.
        if (!existingIsNt && incomingIsNt) {
            return !(
                existing.client_sequence === 0 &&
                (incomingDirection < 0 || existing.private_direction === incomingDirection) &&
                meta.clientSequence > 0 &&
                existing.sequence === meta.clientSequence &&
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
            return existing.client_sequence !== meta.clientSequence;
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
            // matches only when `client_sequence` is present, equal, and within drift.
            return !(
                existing.client_sequence > 0 &&
                meta.clientSequence > 0 &&
                existing.client_sequence === meta.clientSequence &&
                !timestampsDrift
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
            return (
                (!incomingIsNt && existing.event_name !== meta.eventName) ||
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

function isLegacySelfKeyedOutgoingEquivalence(
    existing: MessageFullIdentityRow,
    meta: MessageMeta,
    incomingDirection: number,
    existingData: string | null,
): boolean {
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
        return false;
    }

    if (
        (existing.event_name !== PRIVATE_NT_MESSAGE_EVENT || existing.sequence === 0) &&
        existing.timestamp > 0 &&
        meta.timestamp > 0 &&
        Math.abs(existing.timestamp - meta.timestamp) > PRIVATE_QUOTE_MAX_DRIFT_SECONDS
    ) {
        return false;
    }

    try {
        const parsed = JSON.parse(existingData) as JsonObject;

        if (parsed.post_type !== 'message_sent' || parsed.message_type !== 'private') {
            return false;
        }

        const userId = toInt(parsed.user_id);
        const targetId = toInt(parsed.target_id);

        if (userId <= 0 || targetId <= 0) {
            return false;
        }

        return (
            (existing.session_id === userId && meta.targetId === targetId) ||
            (existing.session_id === targetId && meta.targetId === userId)
        );
    } catch {
        return false;
    }
}

function isValidMessageId(messageId: number): boolean {
    return Number.isInteger(messageId) && messageId !== 0;
}

function encodePrivateDirection(direction: MessageMeta['privateDirection']): number {
    if (direction === 'incoming') {
        return 0;
    }

    if (direction === 'outgoing') {
        return 1;
    }

    return -1;
}

function eventPrivateDirection(isGroup: boolean, event: JsonObject): number {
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

function eventPrivateDirectionName(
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

interface PrivateReplyRow extends SqliteRow {
    message_hash: number;
    sequence: number;
    sequence_authoritative: number;
    client_sequence: number;
    timestamp: number;
    data: string | null;
}

function privateReplyCandidate(row: PrivateReplyRow) {
    if (!isValidMessageId(row.message_hash)) {
        throw new Error(`private quote matched invalid message id ${String(row.message_hash)}`);
    }

    return {
        id: row.message_hash,
        sequence: row.sequence_authoritative === 1 ? row.sequence : 0,
        clientSequence: row.client_sequence,
        timestamp: row.timestamp,
        preview: cachedQuotePreview(row.data),
    };
}

function validatePrivateRecallKey(
    sessionId: number,
    clientSequence: number,
    timestamp: number,
    timestampLabel = 'recall time',
): void {
    if (!Number.isSafeInteger(sessionId) || sessionId <= 0) {
        throw new Error(`invalid private recall peer ${String(sessionId)}`);
    }

    if (!Number.isSafeInteger(clientSequence) || clientSequence <= 0) {
        throw new Error(`invalid private recall client sequence ${String(clientSequence)}`);
    }

    if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new Error(`invalid private recall ${timestampLabel} ${String(timestamp)}`);
    }
}

function toInt(value: unknown): number {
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

function normalizePositiveInt(value: number, fallback: number, max: number): number {
    if (!Number.isFinite(value)) {
        return fallback;
    }

    const n = Math.trunc(value);

    if (n <= 0) {
        return fallback;
    }

    if (n > max) {
        return max;
    }

    return n;
}
