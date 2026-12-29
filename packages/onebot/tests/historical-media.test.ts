import { afterEach, describe, expect, it, vi } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { subscribeLogs, type LogEntry } from '@snowluma/common/logger';
import { BridgeEventBus } from '@snowluma/protocol/event-bus';
import type {
    FriendMessage,
    GroupMessage,
    MessageElement,
    TempMessage,
} from '@snowluma/protocol/events';
import {
    convertEvent,
    elementsToOneBotSegments,
    type ConverterContext,
} from '../src/event-converter';
import { registerEventPipeline } from '../src/event-pipeline';
import { MediaIndexer } from '../src/media-indexer';
import { MediaStore, MEDIA_DATA_MAX_CHARS } from '../src/media-store';
import { migrateLegacyMedia } from '../src/media-store-migration';
import {
    GROUP_MESSAGE_EVENT,
    PRIVATE_MESSAGE_EVENT,
    PRIVATE_NT_MESSAGE_EVENT,
    PRIVATE_SENT_MESSAGE_EVENT,
    hashMessageIdInt32,
} from '../src/message-id';
import { createMessageIdResolver } from '../src/message-id-resolver';
import { MessageStore } from '../src/message-store';
import type { OneBotInstanceContext } from '../src/instance-context';
import {
    backfillReplyTarget,
    forwardSingleMessage,
    sendGroupForwardMessage,
} from '../src/modules/message-actions';
import { TempSessionStore } from '../src/temp-session-store';
import type { JsonObject } from '../src/types';

const directories: string[] = [];
afterEach(() => {
    for (const dir of directories.splice(0)) {
        fs.rmSync(dir, { recursive: true, force: true });
    }
});

function location() {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'historical-media-'));
    directories.push(directory);
    return {
        directory,
        dbPath: path.join(directory, 'messages.db'),
        legacyPath: path.join(directory, 'media.db'),
    };
}

const image = {
    file: 'same.png',
    fileName: 'same.png',
    url: '',
    imageUrl: '',
    fileSize: 120,
    md5Hex: 'aa'.repeat(16),
    sha1Hex: 'bb'.repeat(20),
    width: 32,
    height: 24,
    picFormat: 1001,
    subType: 0,
    summary: '',
    isGroup: true,
    sessionId: 123,
};

function converter(media: MediaStore): ConverterContext {
    const indexer = new MediaIndexer(media);
    return {
        selfId: 10001,
        imageUrlResolver: null,
        mediaUrlResolver: null,
        messageIdResolver: null,
        mediaSegmentSink: async (...args) => await indexer.remember(...args),
    };
}

function context(messages: MessageStore, media: MediaStore) {
    const sendGroup = vi.fn(async () => ({
        sequence: 234,
        clientSequence: 0,
        random: 1,
        timestamp: 1700000001,
    }));
    const upload = vi.fn(async (_nodes: unknown) => 'forward-id');
    const ref = {
        selfId: 10001,
        messageStore: messages,
        mediaStore: media,
        converterCtx: converter(media),
        cacheMessageMeta: vi.fn(),
        bridge: {
            identity: { nickname: 'self' },
            apis: { message: { sendGroup }, forward: { upload } },
        },
    } as unknown as OneBotInstanceContext;
    return { ref, sendGroup, upload };
}

describe('durable historical media', () => {
    it.each(['image', 'record', 'video'] as const)(
        'forwards %s after cache churn, alias replacement and reopen',
        async (type) => {
            const { dbPath } = location();
            let messages = new MessageStore(dbPath);
            await messages.initialization;
            let media = new MediaStore(dbPath, 2);
            await media.initialization;
            const element = {
                type,
                fileId: 'same.png',
                fileName: 'same.png',
                fileSize: 120,
                md5Hex: image.md5Hex,
                sha1Hex: image.sha1Hex,
                width: 32,
                height: 24,
                picFormat: 1001,
                duration: 3,
                voiceFormat: 1,
                videoFormat: 0,
            } as MessageElement;
            const event = await convertEvent(converter(media), {
                kind: 'group_message',
                groupName: '',
                time: 1700000000,
                selfUin: 10001,
                groupId: 123,
                senderUin: 456,
                senderNick: 'peer',
                senderCard: '',
                senderRole: 'member',
                msgSeq: 10,
                msgId: 10,
                elements: [element],
            });
            event!.message_id = 42;
            await messages.storeHistoryEvent(42, true, 123, 10, 'GroupMessage', event!);
            expect(JSON.stringify(event)).not.toContain('md5Hex');
            expect(JSON.stringify(await messages.findEvent(42))).not.toContain('sha1Hex');

            // Repeated names and many new resources must not change the old message.
            for (let i = 0; i < 80; i++) {
                await elementsToOneBotSegments(
                    converter(media),
                    [{ ...element, md5Hex: 'cc'.repeat(16) }],
                    true,
                    123,
                );
                await media.rememberImage({ ...image, file: `other-${i}`, fileName: `other-${i}` });
                await media.findImage(`other-${i}`);
            }

            await media.close();
            await messages.close();
            messages = new MessageStore(dbPath);
            await messages.initialization;
            media = new MediaStore(dbPath, 2);
            await media.initialization;

            try {
                const { ref, sendGroup, upload } = context(messages, media);
                await forwardSingleMessage(ref, 42, { groupId: 999 });
                expect(sendGroup).toHaveBeenCalledWith(999, [
                    expect.objectContaining({
                        type,
                        md5Hex: image.md5Hex,
                        sha1Hex: image.sha1Hex,
                        noByteFallback: true,
                    }),
                ]);
                await sendGroupForwardMessage(ref, 999, [{ type: 'node', data: { id: 42 } }]);
                expect(upload.mock.calls[0]?.[0]).toEqual([
                    expect.objectContaining({
                        elements: [
                            expect.objectContaining({
                                type,
                                md5Hex: image.md5Hex,
                                noByteFallback: true,
                            }),
                        ],
                    }),
                ]);
                expect((await messages.findEvent(42))?.message_id).toBe(42);
            } finally {
                await media.close();
                await messages.close();
            }
        },
    );

    it('stores the body and media snapshot atomically and strips inline bytes', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;
        const db = new DatabaseSync(dbPath);

        try {
            const segments = await elementsToOneBotSegments(
                converter(media),
                [
                    {
                        type: 'image',
                        ...image,
                        url: `base64://${'A'.repeat(100000)}`,
                        imageUrl: '',
                        fileId: 'same.png',
                    },
                ],
                true,
                123,
            );
            const event = { time: 1, message: segments };
            db.exec(
                "CREATE TRIGGER fail_media BEFORE INSERT ON messages WHEN NEW.media_data IS NOT NULL BEGIN SELECT RAISE(ABORT, 'test media write failure'); END",
            );
            await expect(
                async () => await messages.storeEvent(1, true, 123, 1, 'GroupMessage', event),
            ).rejects.toThrow('test media write failure');
            expect(await messages.findEvent(1)).toBeNull();
            db.exec('DROP TRIGGER fail_media');
            await messages.storeEvent(1, true, 123, 1, 'GroupMessage', event);
            expect((await messages.findMedia(1))?.[0].md5Hex).toBe(image.md5Hex);
            expect(JSON.stringify(await messages.findMedia(1))).not.toContain('base64://');
        } finally {
            db.close();
            await media.close();
            await messages.close();
        }
    });

    it('propagates media persistence failures instead of silently skipping segments', async () => {
        const { dbPath } = location();
        const media = new MediaStore(dbPath);
        await media.initialization;
        await media.close();
        await expect(
            elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', fileId: 'test' }],
                true,
                123,
            ),
        ).rejects.toThrow();
    });

    it('does not substitute another same-named resource for an incomplete snapshot', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            const segments = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', fileId: image.file }],
                true,
                123,
            );
            await messages.storeEvent(42, true, 123, 1, 'GroupMessage', { message: segments });
            await media.rememberImage(image);
            const { ref, sendGroup } = context(messages, media);
            await expect(forwardSingleMessage(ref, 42, { groupId: 999 })).rejects.toThrow(
                'metadata is incomplete',
            );
            expect(sendGroup).not.toHaveBeenCalled();
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('preserves complete metadata across an incomplete repeat and preserves verified metadata on conflicting resources', async () => {
        const { dbPath } = location();
        let messages = new MessageStore(dbPath);
        await messages.initialization;
        let media = new MediaStore(dbPath);
        await media.initialization;
        const complete: MessageElement = { type: 'image', ...image, fileId: image.file };

        const save = async (element: MessageElement) => {
            const segments = await elementsToOneBotSegments(converter(media), [element], true, 123);
            await messages.storeEvent(42, true, 123, 1, 'GroupMessage', { message: segments });
        };

        await save(complete);
        await save({
            type: 'image',
            fileId: image.file,
            md5Hex: image.md5Hex,
            width: 0,
            height: 0,
        });
        // Conflicting fingerprint on the same message must not throw or corrupt stored media
        await expect(save({ ...complete, md5Hex: 'cc'.repeat(16) })).resolves.toBeUndefined();
        // Omitted media metadata on a repeated update (no mediaSnapshot attached) must preserve stored media
        await expect(
            messages.storeEvent(42, true, 123, 1, 'GroupMessage', {
                message: [{ type: 'image', data: { file: image.file } }],
            }),
        ).resolves.toBe(true);
        await media.close();
        await messages.close();
        messages = new MessageStore(dbPath);
        await messages.initialization;
        media = new MediaStore(dbPath);
        await media.initialization;

        try {
            const { ref, sendGroup } = context(messages, media);
            await forwardSingleMessage(ref, 42, { groupId: 999 });
            expect(sendGroup).toHaveBeenCalledWith(999, [
                expect.objectContaining({
                    md5Hex: image.md5Hex,
                    sha1Hex: image.sha1Hex,
                    width: image.width,
                    height: image.height,
                }),
            ]);
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('replaces media cleanly on 32-bit message_hash collision across distinct messages', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            const imgSegs = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: image.file }],
                true,
                123,
            );
            await messages.storeEvent(42, true, 123, 10, GROUP_MESSAGE_EVENT, { message: imgSegs });

            // Different group/sequence colliding on messageId=42 with a plain text message
            await expect(
                messages.storeEvent(42, true, 456, 99, GROUP_MESSAGE_EVENT, {
                    message: [{ type: 'text', data: { text: 'plain colliding text' } }],
                }),
            ).resolves.toBe(true);
            expect(await messages.findMedia(42)).toBeNull();

            // Another collision with a different image replaces stored media cleanly without throwing
            const otherImgSegs = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, md5Hex: 'cc'.repeat(16), fileId: 'other.png' }],
                true,
                789,
            );
            await expect(
                messages.storeEvent(42, true, 789, 200, GROUP_MESSAGE_EVENT, {
                    message: otherImgSegs,
                }),
            ).resolves.toBe(true);
            expect((await messages.findMedia(42))?.[0]?.md5Hex).toBe('cc'.repeat(16));
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('matches private client_sequence without false collision warnings when ntMsgSeq differs from clientSeq', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;
        const logs: LogEntry[] = [];
        const unsubscribe = subscribeLogs((entry) => logs.push(entry));

        try {
            // Live incoming friend message: storeMeta saves ntMsgSeq=63214 & clientSeq=32743,
            // then cacheMessageEvent calls storeEvent with sequence=clientSeq (32743).
            const incomingImg = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, isGroup: false, sessionId: 20002, fileId: image.file }],
                false,
                20002,
            );
            await messages.storeMeta(42, {
                isGroup: false,
                targetId: 20002,
                sequence: 63214,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 32743,
                privateDirection: 'incoming',
                random: 77,
                timestamp: 1700000100,
            });
            await expect(
                messages.storeEvent(42, false, 20002, 32743, PRIVATE_MESSAGE_EVENT, {
                    time: 1700000100,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    message_id: 42,
                    message_seq: 32743,
                    user_id: 20002,
                    message: incomingImg,
                }),
            ).resolves.toBe(true);
            expect(await messages.findMeta(42)).toMatchObject({
                isGroup: false,
                targetId: 20002,
                sequence: 63214,
                clientSequence: 32743,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                privateDirection: 'incoming',
                random: 77,
            });
            expect((await messages.findMedia(42))?.[0]).toMatchObject({
                md5Hex: image.md5Hex,
                sha1Hex: image.sha1Hex,
                width: image.width,
                height: image.height,
            });

            // Self-sent private media echo: finalizeSend stores rich upload metadata with ntMsgSeq=682,
            // then server echo arrives through cacheMessageEvent with sequence=clientSeq and omits dimensions/sha1.
            const uploadImg = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, isGroup: false, sessionId: 20002, fileId: image.file }],
                false,
                20002,
            );
            const incompleteEchoImg = await elementsToOneBotSegments(
                converter(media),
                [
                    {
                        type: 'image',
                        fileId: image.file,
                        md5Hex: image.md5Hex,
                        width: 0,
                        height: 0,
                    },
                ],
                false,
                20002,
            );
            await messages.storeMeta(43, {
                isGroup: false,
                targetId: 20002,
                sequence: 682,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 201616628,
                privateDirection: 'outgoing',
                random: 88,
                timestamp: 1700000200,
            });
            await messages.storeEvent(43, false, 20002, 682, PRIVATE_NT_MESSAGE_EVENT, {
                time: 1700000200,
                post_type: 'message_sent',
                message_type: 'private',
                sub_type: 'friend',
                message_id: 43,
                message_seq: 201616628,
                user_id: 10001,
                target_id: 20002,
                message: uploadImg,
            });

            // Echo 1: storeEvent passes matching clientSeq directly without overwriting upload metadata
            await messages.storeEvent(43, false, 20002, 201616628, PRIVATE_SENT_MESSAGE_EVENT, {
                time: 1700000200,
                post_type: 'message_sent',
                message_type: 'private',
                sub_type: 'friend',
                message_id: 43,
                message_seq: 201616628,
                user_id: 10001,
                target_id: 20002,
                message: incompleteEchoImg,
            });
            expect((await messages.findMedia(43))?.[0]).toMatchObject({
                md5Hex: image.md5Hex,
                sha1Hex: image.sha1Hex,
                width: image.width,
                height: image.height,
            });

            // Echo 2: QQ echo reassigns clientSeq=27892 while keeping matching ntMsgSeq=682
            await messages.storeMeta(43, {
                isGroup: false,
                targetId: 20002,
                sequence: 682,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 27892,
                privateDirection: 'outgoing',
                random: 88,
                timestamp: 1700000200,
            });
            await messages.storeEvent(43, false, 20002, 27892, PRIVATE_SENT_MESSAGE_EVENT, {
                time: 1700000200,
                post_type: 'message_sent',
                message_type: 'private',
                sub_type: 'friend',
                message_id: 43,
                message_seq: 27892,
                user_id: 10001,
                target_id: 20002,
                message: incompleteEchoImg,
            });
            expect((await messages.findMedia(43))?.[0]).toMatchObject({
                md5Hex: image.md5Hex,
                sha1Hex: image.sha1Hex,
                width: image.width,
                height: image.height,
            });
            expect(await messages.findMeta(43)).toMatchObject({
                sequence: 682,
                clientSequence: 27892,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
            });

            const collisionWarns = logs.filter(
                (entry) =>
                    entry.level === 'warn' && entry.message.includes('message_hash collision'),
            );
            expect(collisionWarns).toEqual([]);
        } finally {
            unsubscribe();
            await media.close();
            await messages.close();
        }
    });

    it('clears stale event and media when storeMeta encounters a cross-chat message_hash collision before storeEvent', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;
        const logs: LogEntry[] = [];
        const unsubscribe = subscribeLogs((entry) => logs.push(entry));

        try {
            // Message A in Group 123 with an image
            const groupAImg = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: 'group-a.png', md5Hex: 'aa'.repeat(16) }],
                true,
                123,
            );
            await messages.storeMeta(42, {
                isGroup: true,
                targetId: 123,
                sequence: 10,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 11,
                timestamp: 1700000100,
            });
            await messages.storeEvent(42, true, 123, 10, GROUP_MESSAGE_EVENT, {
                time: 1700000100,
                post_type: 'message',
                message_type: 'group',
                group_id: 123,
                message_id: 42,
                message_seq: 10,
                message: groupAImg,
            });
            expect((await messages.findMedia(42))?.[0]?.md5Hex).toBe('aa'.repeat(16));

            // Message B in Group 456 (plain text) collides on messageId=42 via production storeMeta -> storeEvent
            await messages.storeMeta(42, {
                isGroup: true,
                targetId: 456,
                sequence: 99,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 22,
                timestamp: 1700000200,
            });
            // Stale Group 123 event & media must already be cleared by storeMeta
            expect(await messages.findEvent(42)).toBeNull();
            expect(await messages.findMedia(42)).toBeNull();

            await messages.storeEvent(42, true, 456, 99, GROUP_MESSAGE_EVENT, {
                time: 1700000200,
                post_type: 'message',
                message_type: 'group',
                group_id: 456,
                message_id: 42,
                message_seq: 99,
                message: [{ type: 'text', data: { text: 'plain colliding group text' } }],
            });
            expect(await messages.findMedia(42)).toBeNull();

            // Message C in Group 456 (with image cc...) followed by colliding private Peer 789 image (dd...)
            const groupBImg = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: 'group-b.png', md5Hex: 'cc'.repeat(16) }],
                true,
                456,
            );
            await messages.storeMeta(42, {
                isGroup: true,
                targetId: 456,
                sequence: 100,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 33,
                timestamp: 1700000300,
            });
            await messages.storeEvent(42, true, 456, 100, GROUP_MESSAGE_EVENT, {
                time: 1700000300,
                post_type: 'message',
                message_type: 'group',
                group_id: 456,
                message_id: 42,
                message_seq: 100,
                message: groupBImg,
            });
            expect((await messages.findMedia(42))?.[0]?.md5Hex).toBe('cc'.repeat(16));

            const privateImg = await elementsToOneBotSegments(
                converter(media),
                [
                    {
                        type: 'image',
                        ...image,
                        isGroup: false,
                        sessionId: 789,
                        fileId: 'peer-c.png',
                        md5Hex: 'dd'.repeat(16),
                    },
                ],
                false,
                789,
            );
            await messages.storeMeta(42, {
                isGroup: false,
                targetId: 789,
                sequence: 5000,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 77,
                privateDirection: 'incoming',
                random: 44,
                timestamp: 1700000400,
            });
            await messages.storeEvent(42, false, 789, 77, PRIVATE_MESSAGE_EVENT, {
                time: 1700000400,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 789,
                message_id: 42,
                message_seq: 77,
                message: privateImg,
            });
            expect((await messages.findMedia(42))?.[0]?.md5Hex).toBe('dd'.repeat(16));
            expect(await messages.findMeta(42)).toMatchObject({
                isGroup: false,
                targetId: 789,
                sequence: 5000,
                clientSequence: 77,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                privateDirection: 'incoming',
                random: 44,
            });

            const metaCollisionWarns = logs.filter(
                (entry) =>
                    entry.level === 'warn' &&
                    entry.message.includes('message_hash collision on storeMeta'),
            );
            expect(metaCollisionWarns).toHaveLength(3);
        } finally {
            unsubscribe();
            await media.close();
            await messages.close();
        }
    });

    it('replaces collided rows cleanly on direct private storeEvent without hybrid metadata or cross-peer recall bleed', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            // 1. Direct private storeEvent colliding on a prior group row must not leave a hybrid row
            const groupImg = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: 'old-group.png' }],
                true,
                123,
            );
            await messages.storeMeta(42, {
                isGroup: true,
                targetId: 123,
                sequence: 10,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 55,
                random: 777,
                timestamp: 1700000100,
            });
            await messages.storeEvent(42, true, 123, 10, GROUP_MESSAGE_EVENT, {
                time: 1700000100,
                post_type: 'message',
                message_type: 'group',
                group_id: 123,
                message_id: 42,
                message_seq: 10,
                message: groupImg,
            });

            await expect(
                messages.storeEvent(42, false, 456, 500, PRIVATE_MESSAGE_EVENT, {
                    time: 1700000300,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 456,
                    message_id: 42,
                    message_seq: 500,
                    message: [{ type: 'text', data: { text: 'colliding private text' } }],
                }),
            ).resolves.toBe(true);
            expect(await messages.findMeta(42)).toEqual({
                isGroup: false,
                targetId: 456,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 0,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700000300,
            });
            expect(await messages.findMedia(42)).toBeNull();

            // 2. Colliding private storeEvent must not read another peer's client_sequence for recall checks
            await messages.storeMeta(44, {
                isGroup: false,
                targetId: 111,
                sequence: 1000,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 999,
                privateDirection: 'incoming',
                random: 1111,
                timestamp: 1700000100,
            });
            // Peer 222 recalled clientSequence=999 (matching Peer 111's row), NOT 500
            await messages.recordPrivateRecall(222, 999, false, 1700000500);

            await expect(
                messages.storeEvent(44, false, 222, 500, PRIVATE_MESSAGE_EVENT, {
                    time: 1700000400,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 222,
                    message_id: 44,
                    message_seq: 500,
                    message: [{ type: 'text', data: { text: 'peer 222 valid message' } }],
                }),
            ).resolves.toBe(true);
            expect(await messages.findMeta(44)).toEqual({
                isGroup: false,
                targetId: 222,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 0,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700000400,
            });

            // 3. Suppressing a recalled colliding private message must NOT delete an unrelated occupant's row
            await messages.storeMeta(45, {
                isGroup: true,
                targetId: 123,
                sequence: 88,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 888,
                timestamp: 1700000100,
            });
            await messages.storeEvent(45, true, 123, 88, GROUP_MESSAGE_EVENT, {
                time: 1700000100,
                post_type: 'message',
                message_type: 'group',
                group_id: 123,
                message_id: 45,
                message_seq: 88,
                message: groupImg,
            });
            await messages.recordPrivateRecall(222, 500, false, 1700000500);

            await messages.storeMeta(45, {
                isGroup: false,
                targetId: 222,
                sequence: 2000,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 500,
                privateDirection: 'incoming',
                random: 2222,
                timestamp: 1700000400,
            });
            await expect(
                messages.storeEvent(45, false, 222, 500, PRIVATE_MESSAGE_EVENT, {
                    time: 1700000400,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 222,
                    message_id: 45,
                    message_seq: 500,
                    message: [{ type: 'text', data: { text: 'recalled colliding private' } }],
                }),
            ).resolves.toBe(false);
            // Group 123's innocent message at messageId=45 must survive untouched
            expect(await messages.findMeta(45)).toMatchObject({
                isGroup: true,
                targetId: 123,
                sequence: 88,
                eventName: GROUP_MESSAGE_EVENT,
            });
            expect((await messages.findMedia(45))?.[0]?.md5Hex).toBe(image.md5Hex);
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('rejects updateMedia when updated event conflicts with or strips stored media metadata', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            const imgSegs = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: image.file }],
                true,
                123,
            );
            const originalEvent = {
                time: 1700000100,
                post_type: 'message',
                message_type: 'group',
                group_id: 123,
                message_id: 46,
                message_seq: 12,
                message: imgSegs,
            };
            await messages.storeEvent(46, true, 123, 12, GROUP_MESSAGE_EVENT, originalEvent);
            const expected = (await messages.findEvent(46))!;

            // Conflicting fingerprint must be rejected without drifting data vs media_data
            const conflictingSegs = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, md5Hex: 'cc'.repeat(16), fileId: image.file }],
                true,
                123,
            );
            await expect(
                messages.updateMedia(46, expected, { ...expected, message: conflictingSegs }),
            ).resolves.toBe(false);
            expect(await messages.findEvent(46)).toEqual(expected);
            expect((await messages.findMedia(46))?.[0]?.md5Hex).toBe(image.md5Hex);

            // Stripping media metadata must also be rejected cleanly
            await expect(
                messages.updateMedia(46, expected, {
                    ...expected,
                    message: [{ type: 'text', data: { text: 'stripped media' } }],
                }),
            ).resolves.toBe(false);
            expect(await messages.findEvent(46)).toEqual(expected);
            expect((await messages.findMedia(46))?.[0]?.md5Hex).toBe(image.md5Hex);
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('detects opposite-direction private storeMeta collisions even when sequence matches', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;
        const logs: LogEntry[] = [];
        const unsubscribe = subscribeLogs((entry) => logs.push(entry));

        try {
            const incomingImg = await elementsToOneBotSegments(
                converter(media),
                [
                    {
                        type: 'image',
                        ...image,
                        isGroup: false,
                        sessionId: 20002,
                        fileId: 'incoming-peer.png',
                        md5Hex: 'aa'.repeat(16),
                    },
                ],
                false,
                20002,
            );

            // 1. Normal replacement: existing incoming row (sequence=500, client_sequence=0)
            // collides with outgoing storeMeta sharing sequence=500 for the same peer.
            await messages.storeEvent(47, false, 20002, 500, PRIVATE_MESSAGE_EVENT, {
                time: 1700000100,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20002,
                message_id: 47,
                message_seq: 500,
                message: incomingImg,
            });
            expect((await messages.findMedia(47))?.[0]?.md5Hex).toBe('aa'.repeat(16));

            await messages.storeMeta(47, {
                isGroup: false,
                targetId: 20002,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 777,
                privateDirection: 'outgoing',
                random: 99,
                timestamp: 1700000200,
            });

            // Stale incoming data & media must be cleared by stmtReplaceMeta
            expect(await messages.findEvent(47)).toBeNull();
            expect(await messages.findMedia(47)).toBeNull();
            expect(await messages.findMeta(47)).toMatchObject({
                isGroup: false,
                targetId: 20002,
                sequence: 500,
                clientSequence: 777,
                privateDirection: 'outgoing',
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                random: 99,
            });

            await expect(
                messages.storeEvent(47, false, 20002, 777, PRIVATE_SENT_MESSAGE_EVENT, {
                    time: 1700000200,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: 20002,
                    message_id: 47,
                    message_seq: 777,
                    message: [{ type: 'text', data: { text: 'colliding outgoing text' } }],
                }),
            ).resolves.toBe(true);
            expect(await messages.findMedia(47)).toBeNull();
            expect((await messages.findEvent(47))?.post_type).toBe('message_sent');

            // 2. Recalled-meta occupant survival: recalled colliding outgoing storeMeta with
            // same sequence=500 must NOT delete peer 20002's innocent incoming row.
            const incomingEvent48 = {
                time: 1700000100,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20002,
                message_id: 48,
                message_seq: 500,
                message: incomingImg,
            };
            await messages.storeEvent(
                48,
                false,
                20002,
                500,
                PRIVATE_MESSAGE_EVENT,
                incomingEvent48,
            );
            const savedIncomingEvent48 = (await messages.findEvent(48))!;
            await messages.recordPrivateRecall(20002, 777, true, 1700000500);

            await messages.storeMeta(48, {
                isGroup: false,
                targetId: 20002,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 777,
                privateDirection: 'outgoing',
                random: 101,
                timestamp: 1700000400,
            });
            await expect(
                messages.storeEvent(48, false, 20002, 777, PRIVATE_SENT_MESSAGE_EVENT, {
                    time: 1700000400,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: 20002,
                    message_id: 48,
                    message_seq: 777,
                    message: [{ type: 'text', data: { text: 'recalled outgoing collision' } }],
                }),
            ).resolves.toBe(false);

            expect(await messages.findMeta(48)).toMatchObject({
                isGroup: false,
                targetId: 20002,
                sequence: 500,
                privateDirection: 'incoming',
                eventName: PRIVATE_MESSAGE_EVENT,
            });
            expect(await messages.findEvent(48)).toEqual(savedIncomingEvent48);
            expect((await messages.findMedia(48))?.[0]?.md5Hex).toBe('aa'.repeat(16));

            const metaCollisionWarns = logs.filter(
                (entry) =>
                    entry.level === 'warn' &&
                    entry.message.includes('message_hash collision on storeMeta'),
            );
            expect(metaCollisionWarns).toHaveLength(1);
        } finally {
            unsubscribe();
            await media.close();
            await messages.close();
        }
    });

    it('keeps stored event data and media_data aligned on conflicting or media-stripped storeEvent repeats', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            const imgSegs = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: image.file }],
                true,
                123,
            );
            const originalInput = {
                time: 1700000100,
                post_type: 'message',
                message_type: 'group',
                group_id: 123,
                user_id: 456,
                message_id: 49,
                message_seq: 15,
                message: imgSegs,
            };
            await expect(
                messages.storeEvent(49, true, 123, 15, GROUP_MESSAGE_EVENT, originalInput),
            ).resolves.toBe(true);
            const expectedEvent = (await messages.findEvent(49))!;
            const expectedMedia = (await messages.findMedia(49))!;

            // 1. Conflicting fingerprint on the same message preserves existing data + media_data and returns true
            const conflictingImgSegs = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, md5Hex: 'cc'.repeat(16), fileId: 'conflict.png' }],
                true,
                123,
            );
            await expect(
                messages.storeEvent(49, true, 123, 15, GROUP_MESSAGE_EVENT, {
                    ...originalInput,
                    time: 1700000101,
                    message: conflictingImgSegs,
                }),
            ).resolves.toBe(true);
            expect(await messages.findEvent(49)).toEqual(expectedEvent);
            expect(await messages.findMedia(49)).toEqual(expectedMedia);

            // 2. Media-stripped plain-text repeat must not overwrite data while preserving media_data
            await expect(
                messages.storeEvent(49, true, 123, 15, GROUP_MESSAGE_EVENT, {
                    ...originalInput,
                    time: 1700000102,
                    message: [{ type: 'text', data: { text: 'stripped to plain text' } }],
                }),
            ).resolves.toBe(true);
            expect(await messages.findEvent(49)).toEqual(expectedEvent);
            expect(await messages.findMedia(49)).toEqual(expectedMedia);

            // 3. Media type change (image -> video) must preserve verified image event + media_data
            const videoSegs = await elementsToOneBotSegments(
                converter(media),
                [
                    {
                        type: 'video',
                        fileId: 'clip.mp4',
                        fileName: 'clip.mp4',
                        fileSize: 120,
                        md5Hex: image.md5Hex,
                        sha1Hex: image.sha1Hex,
                        duration: 3,
                        videoFormat: 0,
                    },
                ],
                true,
                123,
            );
            await expect(
                messages.storeEvent(49, true, 123, 15, GROUP_MESSAGE_EVENT, {
                    ...originalInput,
                    time: 1700000103,
                    message: videoSegs,
                }),
            ).resolves.toBe(true);
            expect(await messages.findEvent(49)).toEqual(expectedEvent);
            expect(await messages.findMedia(49)).toEqual(expectedMedia);

            // Forwarding succeeds because messages.data and messages.media_data remain aligned
            const { ref, sendGroup } = context(messages, media);
            await forwardSingleMessage(ref, 49, { groupId: 999 });
            expect(sendGroup).toHaveBeenCalledWith(999, [
                expect.objectContaining({
                    type: 'image',
                    md5Hex: image.md5Hex,
                    sha1Hex: image.sha1Hex,
                    width: image.width,
                    height: image.height,
                }),
            ]);
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('does not combine disjoint image fingerprints merely because fileId is the same filename', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            const original = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', fileId: 'photo.jpg', md5Hex: image.md5Hex, width: 32 }],
                true,
                123,
            );
            await messages.storeEvent(42, true, 123, 1, 'GroupMessage', { message: original });
            const different = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', fileId: 'photo.jpg', sha1Hex: image.sha1Hex, width: 64 }],
                true,
                123,
            );
            await expect(
                messages.storeEvent(42, true, 123, 1, 'GroupMessage', {
                    message: different,
                }),
            ).resolves.toBe(true);
            expect(await messages.findMedia(42)).toEqual([
                { type: 'image', fileId: 'photo.jpg', md5Hex: image.md5Hex, width: 32 },
            ]);
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('rejects corrupt and oversized metadata without deleting history', async () => {
        const { dbPath } = location();
        const media = new MediaStore(dbPath);
        await media.initialization;
        const db = new DatabaseSync(dbPath);

        try {
            await expect(
                async () =>
                    await media.rememberImage({
                        ...image,
                        summary: 'x'.repeat(MEDIA_DATA_MAX_CHARS),
                    }),
            ).rejects.toThrow('storage limit');
            await media.rememberImage(image);
            db.exec("UPDATE media_entries SET data = '{broken'");
            await expect(async () => await media.findImage(image.file)).rejects.toThrow();
            db.exec("UPDATE media_entries SET data = 'null'");
            await expect(async () => await media.findImage(image.file)).rejects.toThrow(
                'invalid persisted',
            );
            expect((await media.size()).images).toBe(1);
        } finally {
            db.close();
            await media.close();
        }
    });

    it.each(['image', 'record', 'video'] as const)(
        'keeps migrated %s history independent of new same-named resources',
        async (type) => {
            const { dbPath, legacyPath } = location();
            const old = new MediaStore(legacyPath);
            await old.initialization;
            const element = {
                type,
                fileId: 'same.png',
                fileName: 'same.png',
                fileSize: 120,
                md5Hex: image.md5Hex,
                sha1Hex: image.sha1Hex,
                width: 32,
                height: 24,
                picFormat: 1001,
                duration: 3,
                voiceFormat: 1,
                videoFormat: 0,
            } as MessageElement;
            await elementsToOneBotSegments(converter(old), [element], true, 123);
            await old.close();
            const source = fs.readFileSync(legacyPath);
            const messages = new MessageStore(dbPath);
            await messages.initialization;
            await messages.storeEvent(42, true, 123, 1, 'GroupMessage', {
                user_id: 456,
                message_id: 42,
                message_type: 'group',
                message: [{ type, data: { file: image.file } }],
            });
            await migrateLegacyMedia(dbPath);
            expect(fs.readFileSync(legacyPath)).toEqual(source);
            fs.rmSync(legacyPath);
            await migrateLegacyMedia(dbPath);
            const media = new MediaStore(dbPath);
            await media.initialization;

            try {
                await elementsToOneBotSegments(
                    converter(media),
                    [{ ...element, md5Hex: 'cc'.repeat(16) }],
                    true,
                    123,
                );
                const { ref, sendGroup } = context(messages, media);
                await forwardSingleMessage(ref, 42, { groupId: 999 });
                expect(sendGroup).toHaveBeenCalledWith(999, [
                    expect.objectContaining({ md5Hex: image.md5Hex }),
                ]);
            } finally {
                await media.close();
                await messages.close();
            }
        },
    );

    it('rolls back a failed legacy batch and resumes after the source is repaired', async () => {
        const { dbPath, legacyPath } = location();
        const old = new MediaStore(legacyPath);
        await old.initialization;
        await old.rememberImage(image);
        await old.close();
        const source = new DatabaseSync(legacyPath);
        source.prepare("INSERT INTO media_entries VALUES ('image', 'broken', ?, 1)").run('{broken');
        source.close();
        await expect(migrateLegacyMedia(dbPath)).rejects.toThrow();
        const destination = new MediaStore(dbPath);
        await destination.initialization;
        expect((await destination.size()).images).toBe(0);
        await destination.close();
        const repaired = new DatabaseSync(legacyPath);
        repaired
            .prepare("UPDATE media_entries SET data = ? WHERE primary_key = 'broken'")
            .run(JSON.stringify({ ...image, file: 'broken' }));
        repaired.close();
        await migrateLegacyMedia(dbPath);
        const reopened = new MediaStore(dbPath);
        await reopened.initialization;
        expect((await reopened.size()).images).toBe(2);
        await reopened.close();
    });

    it('normalizes legacy inline payloads without discarding their metadata', async () => {
        const { dbPath, legacyPath } = location();
        const old = new MediaStore(legacyPath);
        await old.initialization;
        await old.close();
        const inline = `base64://${'Z'.repeat(100000)}`;
        const source = new DatabaseSync(legacyPath);
        source
            .prepare("INSERT INTO media_entries VALUES ('image', ?, ?, 1)")
            .run(inline, JSON.stringify({ ...image, file: inline, url: inline, imageUrl: inline }));
        source.prepare("INSERT INTO media_keys VALUES ('image', ?, ?)").run(inline, inline);
        source.close();
        await migrateLegacyMedia(dbPath);
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            expect(await media.findImage(inline)).toMatchObject({
                md5Hex: image.md5Hex,
                url: '',
                imageUrl: '',
            });
            expect(JSON.stringify(await media.findImage(inline))).not.toContain('base64://');
        } finally {
            await media.close();
        }
    });

    it('resumes a cancelled migration from its committed batch cursor', async () => {
        const { dbPath, legacyPath } = location();
        const old = new MediaStore(legacyPath);
        await old.initialization;

        for (let i = 0; i < 205; i++) {
            await old.rememberImage({ ...image, file: `entry-${i}` });
        }

        await old.close();
        let checks = 0;
        await migrateLegacyMedia(dbPath, () => ++checks > 1);
        const partial = new MediaStore(dbPath);
        await partial.initialization;
        expect((await partial.size()).images).toBe(200);
        await partial.close();
        await migrateLegacyMedia(dbPath);
        const complete = new MediaStore(dbPath);
        await complete.initialization;
        expect((await complete.size()).images).toBe(205);
        expect((await complete.findImage('entry-204'))?.md5Hex).toBe(image.md5Hex);
        await complete.close();
    });

    it('preserves old group media metadata across 32-bit message_hash collisions via probed slots', async () => {
        const { dbPath } = location();
        let messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;
        const logs: LogEntry[] = [];
        const unsubscribe = subscribeLogs((entry) => logs.push(entry));

        try {
            // Seed Group A (123, seq=85496) with an image at the exact base hash
            // that Group B (456, seq=99) will compute.
            const collidingBaseId = hashMessageIdInt32(99, 456, GROUP_MESSAGE_EVENT);
            const groupAImg = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: 'kazusa-old.png', md5Hex: 'aa'.repeat(16) }],
                true,
                123,
            );
            await messages.storeMeta(collidingBaseId, {
                isGroup: true,
                targetId: 123,
                sequence: 85496,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 11,
                timestamp: 1700000100,
            });
            await messages.storeEvent(collidingBaseId, true, 123, 85496, GROUP_MESSAGE_EVENT, {
                time: 1700000100,
                post_type: 'message',
                message_type: 'group',
                group_id: 123,
                user_id: 9001,
                message_id: collidingBaseId,
                message_seq: 85496,
                message: groupAImg,
            });

            // Now run Group B (456, seq=99) through the real event pipeline wired
            // with storeMetaResolved + createMessageIdResolver + storeEvent.
            const bus = new BridgeEventBus();
            const dispatched: JsonObject[] = [];
            const convCtx: ConverterContext = {
                ...converter(media),
                messageIdResolver: createMessageIdResolver(messages),
            };
            const pipelineCtx = {
                uin: '10001',
                selfId: 10001,
                bridge: { events: bus } as never,
                messageStore: messages,
                mediaStore: media,
                reactionStore: {} as never,
                tempSessions: new TempSessionStore(),
                converterCtx: convCtx,
                config: {
                    networks: { httpServers: [], httpClients: [], wsServers: [], wsClients: [] },
                } as never,
                getUptimeMs: () => 0,
                cacheMessageMeta: (id: number, meta: Parameters<MessageStore['storeMeta']>[1]) =>
                    messages.storeMetaResolved(id, meta),
                dispatchEvent: async (event: JsonObject) => {
                    const id = Number(event.message_id);

                    if (event.post_type === 'message' && Number.isInteger(id) && id !== 0) {
                        await messages.storeEvent(
                            id,
                            true,
                            Number(event.group_id),
                            Number(event.message_seq),
                            GROUP_MESSAGE_EVENT,
                            event,
                        );
                    }

                    dispatched.push(event);
                },
            } satisfies OneBotInstanceContext;
            const handle = registerEventPipeline(pipelineCtx);

            try {
                const groupBEvent: GroupMessage = {
                    kind: 'group_message',
                    groupName: 'Game Group',
                    time: 1700000200,
                    selfUin: 10001,
                    groupId: 456,
                    senderUin: 9002,
                    senderNick: 'player',
                    senderCard: '',
                    senderRole: 'member',
                    msgSeq: 99,
                    msgId: 22,
                    elements: [
                        {
                            type: 'image',
                            ...image,
                            sessionId: 456,
                            fileId: 'game-new.png',
                            md5Hex: 'cc'.repeat(16),
                        },
                    ],
                };
                await bus.emit(groupBEvent);
                handle.stop();
                await handle.drain();
            } finally {
                handle.stop();
            }

            expect(dispatched).toHaveLength(1);
            const groupBId = Number(dispatched[0]!.message_id);
            expect(groupBId).not.toBe(0);
            expect(groupBId).not.toBe(collidingBaseId);
            expect(groupBId).toBeGreaterThanOrEqual(-2147483648);
            expect(groupBId).toBeLessThanOrEqual(2147483647);

            // Group A's old message and media metadata at collidingBaseId must survive 100% intact!
            expect(await messages.findMeta(collidingBaseId)).toMatchObject({
                isGroup: true,
                targetId: 123,
                sequence: 85496,
            });
            expect((await messages.findEvent(collidingBaseId))?.group_id).toBe(123);
            expect((await messages.findMedia(collidingBaseId))?.[0]?.md5Hex).toBe('aa'.repeat(16));

            // Group B's message and media metadata live cleanly at its probed id!
            expect(await messages.findMeta(groupBId)).toMatchObject({
                isGroup: true,
                targetId: 456,
                sequence: 99,
            });
            expect((await messages.findEvent(groupBId))?.group_id).toBe(456);
            expect((await messages.findMedia(groupBId))?.[0]?.md5Hex).toBe('cc'.repeat(16));

            // Forwarding Group A still delivers Group A's original image metadata.
            const { ref, sendGroup } = context(messages, media);
            await forwardSingleMessage(ref, collidingBaseId, { groupId: 999 });
            expect(sendGroup).toHaveBeenCalledWith(999, [
                expect.objectContaining({ type: 'image', md5Hex: 'aa'.repeat(16) }),
            ]);

            // Group recall & quote resolution for Group B resolve to Group B's probed id,
            // while Group A resolves to collidingBaseId — even after closing/reopening SQLite!
            await messages.close();
            messages = new MessageStore(dbPath);
            await messages.initialization;
            const reopenedConvCtx: ConverterContext = {
                ...converter(media),
                messageIdResolver: createMessageIdResolver(messages),
            };

            const recallB = await convertEvent(reopenedConvCtx, {
                kind: 'group_recall',
                time: 1700000300,
                selfUin: 10001,
                groupId: 456,
                operatorUin: 9002,
                authorUin: 9002,
                msgSeq: 99,
            });
            expect(recallB?.message_id).toBe(groupBId);

            const quoteA = await backfillReplyTarget(
                {
                    selfId: 10001,
                    converterCtx: reopenedConvCtx,
                    messageStore: messages,
                    bridge: {
                        apis: { message: { getGroupMessageBySeq: vi.fn() } },
                        resolveUserUid: vi.fn(),
                    } as never,
                },
                {
                    kind: 'group_message',
                    groupName: 'Kazusa',
                    time: 1700000310,
                    selfUin: 10001,
                    groupId: 123,
                    senderUin: 9003,
                    senderNick: 'fan',
                    senderCard: '',
                    senderRole: 'member',
                    msgSeq: 85500,
                    msgId: 33,
                    elements: [{ type: 'reply', replySeq: 85496 }],
                },
            );
            expect((quoteA as GroupMessage).elements[0]).toMatchObject({
                type: 'reply',
                replyMessageId: collidingBaseId,
            });

            // Batch storeMetasResolved and recalled private messages also preserve occupants.
            const batchIds = await messages.storeMetasResolved([
                {
                    messageId: collidingBaseId,
                    meta: {
                        isGroup: true,
                        targetId: 789,
                        sequence: 55,
                        sequenceAuthoritative: true,
                        eventName: GROUP_MESSAGE_EVENT,
                        clientSequence: 0,
                        random: 44,
                        timestamp: 1700000400,
                    },
                },
            ]);
            expect(batchIds).toHaveLength(1);
            expect(batchIds[0]).not.toBe(collidingBaseId);
            expect(batchIds[0]).not.toBe(groupBId);
            expect((await messages.findMedia(collidingBaseId))?.[0]?.md5Hex).toBe('aa'.repeat(16));

            await messages.recordPrivateRecall(222, 500, false, 1700000500);
            await messages.storeMetaResolved(collidingBaseId, {
                isGroup: false,
                targetId: 222,
                sequence: 2000,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 500,
                privateDirection: 'incoming',
                random: 55,
                timestamp: 1700000450,
            });
            expect((await messages.findMedia(collidingBaseId))?.[0]?.md5Hex).toBe('aa'.repeat(16));
            expect(
                logs.some(
                    (entry) =>
                        entry.level === 'warn' &&
                        entry.message.includes('message_hash collision resolved on storeMeta'),
                ),
            ).toBe(true);
        } finally {
            unsubscribe();
            await media.close();
            await messages.close();
        }
    });

    it('isolates private NT and non-NT sequence namespaces across collision probes and read lookups', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            // An authoritative NT row with clientSequence=0 must not match or be overwritten by
            // another NT row whose clientSequence happens to equal the first row's ntMsgSeq.
            const m1Id = hashMessageIdInt32(500, 20002, PRIVATE_NT_MESSAGE_EVENT);
            const m2BaseId = hashMessageIdInt32(9999, 20002, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(m1Id, {
                isGroup: false,
                targetId: 20002,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 0,
                random: 101,
                timestamp: 0,
            });
            const m2StoredId = await messages.storeMetaResolved(m2BaseId, {
                isGroup: false,
                targetId: 20002,
                sequence: 9999,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 500,
                privateDirection: 'incoming',
                random: 202,
                timestamp: 1700000100,
            });
            expect(m2StoredId).toBe(m2BaseId);
            expect(m2StoredId).not.toBe(m1Id);
            expect((await messages.findMeta(m1Id))?.sequence).toBe(500);
            expect((await messages.findMeta(m2StoredId))?.sequence).toBe(9999);

            // Direct collision on m1Id from another NT message must also probe without clobbering.
            const m3StoredId = await messages.storeMetaResolved(m1Id, {
                isGroup: false,
                targetId: 20002,
                sequence: 8888,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 500,
                privateDirection: 'incoming',
                random: 303,
                timestamp: 1700000105,
            });
            expect(m3StoredId).not.toBe(m1Id);
            expect((await messages.findMeta(m1Id))?.sequence).toBe(500);

            // Non-NT clientSequence=500 must never cross-match against NT sequence=500 when
            // the incoming NT row carries clientSequence=0.
            const crossNsBase = 678901;
            const nonNtM1Id = await messages.storeMetaResolved(crossNsBase, {
                isGroup: false,
                targetId: 20008,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 500,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700002500,
            });
            expect(nonNtM1Id).toBe(crossNsBase);
            const ntM2Id = await messages.storeMetaResolved(crossNsBase, {
                isGroup: false,
                targetId: 20008,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 0,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700002505,
            });
            expect(ntM2Id).not.toBe(nonNtM1Id);
            expect(await messages.findMeta(nonNtM1Id)).toMatchObject({
                sequence: 0,
                clientSequence: 500,
                eventName: PRIVATE_MESSAGE_EVENT,
            });
            expect(await messages.findMeta(ntM2Id)).toMatchObject({
                sequence: 500,
                clientSequence: 0,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
            });

            // Direct storeEvent on a non-NT private message reusing clientSeq after >30s drift
            // must detect collision (matching storeEventResolved) and replace stale media.
            const driftSlot = 678902;
            const imgA = await elementsToOneBotSegments(
                converter(media),
                [
                    {
                        type: 'image',
                        ...image,
                        isGroup: false,
                        sessionId: 20011,
                        fileId: 'drift-a.png',
                        md5Hex: 'aa'.repeat(16),
                    },
                ],
                false,
                20011,
            );
            const imgB = await elementsToOneBotSegments(
                converter(media),
                [
                    {
                        type: 'image',
                        ...image,
                        isGroup: false,
                        sessionId: 20011,
                        fileId: 'drift-b.png',
                        md5Hex: 'bb'.repeat(16),
                    },
                ],
                false,
                20011,
            );
            await messages.storeEvent(driftSlot, false, 20011, 42, PRIVATE_MESSAGE_EVENT, {
                time: 1700000000,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20011,
                message_id: driftSlot,
                message_seq: 42,
                message: imgA,
            });
            await messages.storeEvent(driftSlot, false, 20011, 42, PRIVATE_MESSAGE_EVENT, {
                time: 1700007200,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20011,
                message_id: driftSlot,
                message_seq: 42,
                message: imgB,
            });
            expect((await messages.findEvent(driftSlot))?.time).toBe(1700007200);
            expect((await messages.findMedia(driftSlot))?.[0]?.md5Hex).toBe('bb'.repeat(16));

            // A temp_message whose ntMsgSeq coincides with an older storeEvent-first temp row's
            // msgSeq must probe cleanly instead of overwriting the storeEvent-first row.
            const tempFirstSlot = 678903;
            await messages.storeEvent(tempFirstSlot, false, 20012, 42, PRIVATE_MESSAGE_EVENT, {
                time: 1700003000,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'group',
                user_id: 20012,
                message_id: tempFirstSlot,
                message_seq: 42,
                message: [{ type: 'text', data: { text: 'storeEvent-first temp' } }],
            });
            const tempNtCollidingId = await messages.storeMetaResolved(tempFirstSlot, {
                isGroup: false,
                targetId: 20012,
                sequence: 42,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 99,
                random: 0,
                timestamp: 1700003005,
            });
            expect(tempNtCollidingId).not.toBe(tempFirstSlot);
            expect((await messages.findEvent(tempFirstSlot))?.message).toEqual([
                { type: 'text', data: { text: 'storeEvent-first temp' } },
            ]);
            expect(await messages.findMeta(tempNtCollidingId)).toMatchObject({
                sequence: 42,
                clientSequence: 99,
            });

            // Read-only resolveMessageId for non-NT clientSequence=500 must not cross-match a
            // stored temp_message whose ntMsgSeq (sequence) happens to equal 500 with clientSeq=812.
            const tempNtReadId = hashMessageIdInt32(812, 20013, PRIVATE_MESSAGE_EVENT);
            await messages.storeMetaResolved(tempNtReadId, {
                isGroup: false,
                targetId: 20013,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 812,
                random: 0,
                timestamp: 1700003100,
            });
            const resolvedFreshId = await messages.resolveMessageId({
                isGroup: false,
                sessionId: 20013,
                sequence: 0,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 500,
            });
            expect(resolvedFreshId).toBe(hashMessageIdInt32(500, 20013, PRIVATE_MESSAGE_EVENT));
            expect(resolvedFreshId).not.toBe(tempNtReadId);
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('probes colliding slots atomically during storeHistoryEvent and backfillGroupReply', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            const groupOldImg = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: 'toctou-old.png', md5Hex: 'ee'.repeat(16) }],
                true,
                321,
            );
            const privHistBase = hashMessageIdInt32(7777, 20009, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(privHistBase, {
                isGroup: true,
                targetId: 321,
                sequence: 111,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 1,
                timestamp: 1700000200,
            });
            await messages.storeEvent(privHistBase, true, 321, 111, GROUP_MESSAGE_EVENT, {
                time: 1700000200,
                post_type: 'message',
                message_type: 'group',
                group_id: 321,
                message_id: privHistBase,
                message_seq: 111,
                message: groupOldImg,
            });

            // Private history with meta colliding on an occupied slot probes cleanly.
            const privHistEvent: JsonObject = {
                time: 1700000210,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20009,
                message_id: privHistBase,
                message_seq: 901,
                message: [{ type: 'text', data: { text: 'history private msg' } }],
            };
            await expect(
                messages.storeHistoryEvent(
                    privHistBase,
                    false,
                    20009,
                    7777,
                    PRIVATE_NT_MESSAGE_EVENT,
                    privHistEvent,
                    {
                        sequenceAuthoritative: true,
                        meta: {
                            isGroup: false,
                            targetId: 20009,
                            sequence: 7777,
                            sequenceAuthoritative: true,
                            eventName: PRIVATE_NT_MESSAGE_EVENT,
                            clientSequence: 901,
                            privateDirection: 'incoming',
                            random: 2,
                            timestamp: 1700000210,
                        },
                    },
                ),
            ).resolves.toBe(true);
            expect(privHistEvent.message_id).not.toBe(privHistBase);
            expect((await messages.findMedia(privHistBase))?.[0]?.md5Hex).toBe('ee'.repeat(16));
            expect((await messages.findEvent(Number(privHistEvent.message_id)))?.user_id).toBe(
                20009,
            );

            // Group history without meta colliding on privHistBase also probes cleanly.
            const groupHistEvent: JsonObject = {
                time: 1700000220,
                post_type: 'message',
                message_type: 'group',
                group_id: 654,
                message_id: privHistBase,
                message_seq: 222,
                message: [{ type: 'text', data: { text: 'history group msg' } }],
            };
            await expect(
                messages.storeHistoryEvent(
                    privHistBase,
                    true,
                    654,
                    222,
                    GROUP_MESSAGE_EVENT,
                    groupHistEvent,
                ),
            ).resolves.toBe(true);
            expect(groupHistEvent.message_id).not.toBe(privHistBase);
            expect((await messages.findMedia(privHistBase))?.[0]?.md5Hex).toBe('ee'.repeat(16));

            // backfillGroupReply racing against a concurrent write preserves the occupant and
            // binds the reply target to the probed message id.
            const backfillBase = hashMessageIdInt32(888, 700, GROUP_MESSAGE_EVENT);
            const convCtx: ConverterContext = {
                ...converter(media),
                messageIdResolver: createMessageIdResolver(messages),
            };
            const backfilled = await backfillReplyTarget(
                {
                    selfId: 10001,
                    converterCtx: convCtx,
                    messageStore: messages,
                    bridge: {
                        apis: {
                            message: {
                                getGroupMessageBySeq: vi.fn(async () => {
                                    await messages.storeMetaResolved(backfillBase, {
                                        isGroup: true,
                                        targetId: 999,
                                        sequence: 12345,
                                        sequenceAuthoritative: true,
                                        eventName: GROUP_MESSAGE_EVENT,
                                        clientSequence: 0,
                                        random: 9,
                                        timestamp: 1700000250,
                                    });
                                    await messages.storeEvent(
                                        backfillBase,
                                        true,
                                        999,
                                        12345,
                                        GROUP_MESSAGE_EVENT,
                                        {
                                            time: 1700000250,
                                            post_type: 'message',
                                            message_type: 'group',
                                            group_id: 999,
                                            message_id: backfillBase,
                                            message_seq: 12345,
                                            message: groupOldImg,
                                        },
                                    );
                                    return {
                                        kind: 'group_message',
                                        groupName: 'G700',
                                        time: 1700000260,
                                        selfUin: 10001,
                                        groupId: 700,
                                        senderUin: 800,
                                        senderNick: 'orig',
                                        senderCard: '',
                                        senderRole: 'member',
                                        msgSeq: 888,
                                        msgId: 10,
                                        elements: [{ type: 'text', text: 'quoted' }],
                                    } satisfies GroupMessage;
                                }),
                            },
                        },
                        resolveUserUid: vi.fn(),
                    } as never,
                },
                {
                    kind: 'group_message',
                    groupName: 'G700',
                    time: 1700000270,
                    selfUin: 10001,
                    groupId: 700,
                    senderUin: 801,
                    senderNick: 'replier',
                    senderCard: '',
                    senderRole: 'member',
                    msgSeq: 889,
                    msgId: 11,
                    elements: [{ type: 'reply', replySeq: 888 }],
                },
            );
            const probedBackfillId = (
                (backfilled as GroupMessage).elements[0] as { replyMessageId?: number }
            ).replyMessageId;
            expect(probedBackfillId).toBeTruthy();
            expect(probedBackfillId).not.toBe(backfillBase);
            expect((await messages.findMedia(backfillBase))?.[0]?.md5Hex).toBe('ee'.repeat(16));
            expect((await messages.findEvent(probedBackfillId!))?.group_id).toBe(700);

            // storeHistoryEvent infers missing privateDirection from the friend event payload,
            // preserving clientSequence/random, staying idempotent on retry, and suppressing
            // recalled messages before touching an unrelated colliding slot.
            const legacyHistId = 456789;
            const legacyMeta = {
                isGroup: false,
                targetId: 20005,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 808,
                random: 909,
                timestamp: 1700002200,
            };
            const legacyEvent: JsonObject = {
                time: 1700002200,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20005,
                message_id: legacyHistId,
                message_seq: 808,
                message: [{ type: 'text', data: { text: 'legacy backfill' } }],
            };
            await expect(
                messages.storeHistoryEvent(
                    legacyHistId,
                    false,
                    20005,
                    0,
                    PRIVATE_MESSAGE_EVENT,
                    legacyEvent,
                    { sequenceAuthoritative: false, meta: legacyMeta },
                ),
            ).resolves.toBe(true);
            expect(await messages.findMeta(legacyHistId)).toMatchObject({
                clientSequence: 808,
                random: 909,
                privateDirection: 'incoming',
            });

            const legacyEventRetry: JsonObject = { ...legacyEvent };
            await expect(
                messages.storeHistoryEvent(
                    legacyHistId,
                    false,
                    20005,
                    0,
                    PRIVATE_MESSAGE_EVENT,
                    legacyEventRetry,
                    { sequenceAuthoritative: false, meta: legacyMeta },
                ),
            ).resolves.toBe(true);
            expect(legacyEventRetry.message_id).toBe(legacyHistId);

            await messages.recordPrivateRecall(20009, 616, false, 1700002605);
            const innocentSlot = 789012;
            await messages.storeMeta(innocentSlot, {
                isGroup: true,
                targetId: 88888,
                sequence: 1,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 1,
                timestamp: 1700002600,
            });
            await expect(
                messages.storeHistoryEvent(
                    innocentSlot,
                    false,
                    20009,
                    0,
                    PRIVATE_MESSAGE_EVENT,
                    {
                        time: 1700002600,
                        post_type: 'message',
                        message_type: 'private',
                        sub_type: 'friend',
                        user_id: 20009,
                        message_id: innocentSlot,
                        message_seq: 616,
                        message: [{ type: 'text', data: { text: 'recalled' } }],
                    },
                    {
                        sequenceAuthoritative: false,
                        meta: {
                            isGroup: false,
                            targetId: 20009,
                            sequence: 0,
                            sequenceAuthoritative: false,
                            eventName: PRIVATE_MESSAGE_EVENT,
                            clientSequence: 616,
                            random: 0,
                            timestamp: 1700002600,
                        },
                    },
                ),
            ).resolves.toBe(false);
            expect(await messages.findMeta(innocentSlot)).toMatchObject({
                isGroup: true,
                targetId: 88888,
                sequence: 1,
            });
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('separates directionless temp_message and directed friend rows across live pipeline and metadata writes', async () => {
        const { dbPath } = location();
        let messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            // temp_message (private_direction=-1) must stay isolated from both NT and non-NT
            // directed friend messages in either arrival order, and non-NT clientSequence reuse
            // after drift must also probe a new slot.
            const tempVsNtBase = 345678;
            await messages.storeMetaResolved(tempVsNtBase, {
                isGroup: false,
                targetId: 20002,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 500,
                random: 3,
                timestamp: 1700000700,
            });
            const friendNtId = await messages.storeMetaResolved(tempVsNtBase, {
                isGroup: false,
                targetId: 20002,
                sequence: 9999,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 500,
                privateDirection: 'incoming',
                random: 4,
                timestamp: 1700000710,
            });
            expect(friendNtId).not.toBe(tempVsNtBase);
            expect((await messages.findMeta(tempVsNtBase))?.eventName).toBe(PRIVATE_MESSAGE_EVENT);
            expect((await messages.findMeta(friendNtId))?.eventName).toBe(PRIVATE_NT_MESSAGE_EVENT);

            const driftId = await messages.storeMetaResolved(tempVsNtBase, {
                isGroup: false,
                targetId: 20002,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 500,
                random: 5,
                timestamp: 1700001500,
            });
            expect(driftId).not.toBe(tempVsNtBase);
            expect((await messages.findMeta(tempVsNtBase))?.timestamp).toBe(1700000700);
            expect((await messages.findMeta(driftId))?.timestamp).toBe(1700001500);

            // Non-NT temp_message -> friend_message and reverse order within drift window.
            const tmpToFriendBase = hashMessageIdInt32(601, 20003, PRIVATE_MESSAGE_EVENT);
            const tmpFirstId = await messages.storeMetaResolved(tmpToFriendBase, {
                isGroup: false,
                targetId: 20003,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 601,
                random: 11,
                timestamp: 1700002000,
            });
            const nonNtFriendSecondId = await messages.storeMetaResolved(tmpToFriendBase, {
                isGroup: false,
                targetId: 20003,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 601,
                privateDirection: 'incoming',
                random: 12,
                timestamp: 1700002010,
            });
            expect(tmpFirstId).toBe(tmpToFriendBase);
            expect(nonNtFriendSecondId).not.toBe(tmpFirstId);
            expect((await messages.findMeta(tmpFirstId))?.privateDirection).toBeUndefined();
            expect((await messages.findMeta(nonNtFriendSecondId))?.privateDirection).toBe(
                'incoming',
            );

            const friendToTmpBase = hashMessageIdInt32(602, 20004, PRIVATE_MESSAGE_EVENT);
            const friendFirstId = await messages.storeMetaResolved(friendToTmpBase, {
                isGroup: false,
                targetId: 20004,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 602,
                privateDirection: 'incoming',
                random: 13,
                timestamp: 1700002100,
            });
            const tmpSecondId = await messages.storeMetaResolved(friendToTmpBase, {
                isGroup: false,
                targetId: 20004,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 602,
                random: 14,
                timestamp: 1700002110,
            });
            expect(friendFirstId).toBe(friendToTmpBase);
            expect(tmpSecondId).not.toBe(friendFirstId);
            expect((await messages.findMeta(friendFirstId))?.privateDirection).toBe('incoming');
            expect((await messages.findMeta(tmpSecondId))?.privateDirection).toBeUndefined();

            // Even when both carry a positive non-NT sequence (e.g. stored temp_message vs
            // non-authoritative friend message sharing sequence=42), directionless and directed
            // rows must never overwrite each other in either order.
            const posDirBase = 678904;
            await messages.storeMetaResolved(posDirBase, {
                isGroup: false,
                targetId: 20014,
                sequence: 42,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 42,
                random: 1,
                timestamp: 1700003200,
            });
            await messages.storeEventResolved(posDirBase, false, 20014, 42, PRIVATE_MESSAGE_EVENT, {
                time: 1700003200,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'group',
                user_id: 20014,
                message_id: posDirBase,
                message_seq: 42,
                message: [{ type: 'text', data: { text: 'stored temp seq 42' } }],
            });
            const nonAuthFriendId = await messages.storeMetaResolved(posDirBase, {
                isGroup: false,
                targetId: 20014,
                sequence: 42,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 42,
                privateDirection: 'incoming',
                random: 2,
                timestamp: 1700003205,
            });
            expect(nonAuthFriendId).not.toBe(posDirBase);
            expect((await messages.findMeta(posDirBase))?.privateDirection).toBeUndefined();
            expect((await messages.findMeta(nonAuthFriendId))?.privateDirection).toBe('incoming');

            // Reverse order: directed non-authoritative friend row must not be overwritten by temp.
            const tempAfterFriendId = await messages.storeMetaResolved(nonAuthFriendId, {
                isGroup: false,
                targetId: 20014,
                sequence: 42,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 42,
                random: 3,
                timestamp: 1700003210,
            });
            expect(tempAfterFriendId).not.toBe(nonAuthFriendId);
            expect((await messages.findMeta(nonAuthFriendId))?.privateDirection).toBe('incoming');

            // Live pipeline: temp_message (omitted clientSeq) & self-sent non-NT stay consistent
            // across collisions and SQLite reopen.
            const convCtx: ConverterContext = {
                ...converter(media),
                messageIdResolver: createMessageIdResolver(messages),
            };
            const tempBase = hashMessageIdInt32(41, 40004, PRIVATE_MESSAGE_EVENT);
            await messages.storeMetaResolved(tempBase, {
                isGroup: true,
                targetId: 555,
                sequence: 1,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 1,
                timestamp: 1700000400,
            });
            const selfNoNtBase = hashMessageIdInt32(51, 40005, PRIVATE_SENT_MESSAGE_EVENT);
            const selfNoNtCollidingBase = hashMessageIdInt32(52, 40005, PRIVATE_SENT_MESSAGE_EVENT);
            await messages.storeMetaResolved(selfNoNtCollidingBase, {
                isGroup: true,
                targetId: 556,
                sequence: 2,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 2,
                timestamp: 1700000405,
            });
            const bus = new BridgeEventBus();
            const dispatched: JsonObject[] = [];
            const handle = registerEventPipeline({
                uin: '10001',
                selfId: 10001,
                bridge: { events: bus } as never,
                messageStore: messages,
                mediaStore: media,
                reactionStore: {} as never,
                tempSessions: new TempSessionStore(),
                converterCtx: convCtx,
                config: {
                    networks: { httpServers: [], httpClients: [], wsServers: [], wsClients: [] },
                } as never,
                getUptimeMs: () => 0,
                cacheMessageMeta: (id: number, meta: Parameters<MessageStore['storeMeta']>[1]) =>
                    messages.storeMetaResolved(id, meta),
                dispatchEvent: async (event: JsonObject) => {
                    dispatched.push(event);
                },
            } satisfies OneBotInstanceContext);

            try {
                const tempEv: TempMessage = {
                    kind: 'temp_message',
                    time: 1700000410,
                    selfUin: 10001,
                    senderUin: 40004,
                    groupId: 800,
                    senderNick: 'tmp',
                    msgSeq: 41,
                    elements: [{ type: 'text', text: 'hi temp' }],
                };
                const selfNoNtEv: FriendMessage = {
                    kind: 'friend_message',
                    time: 1700000420,
                    selfUin: 10001,
                    senderUin: 10001,
                    peerUin: 40005,
                    senderNick: 'self',
                    msgSeq: 51,
                    clientSeq: 51,
                    ntMsgSeq: 0,
                    sequenceAuthoritative: false,
                    msgId: 77,
                    elements: [{ type: 'text', text: 'self no nt' }],
                };
                const selfNoNtCollidingEv: FriendMessage = {
                    kind: 'friend_message',
                    time: 1700000425,
                    selfUin: 10001,
                    senderUin: 10001,
                    peerUin: 40005,
                    senderNick: 'self',
                    msgSeq: 52,
                    clientSeq: 52,
                    ntMsgSeq: 0,
                    sequenceAuthoritative: false,
                    msgId: 78,
                    elements: [{ type: 'text', text: 'self no nt colliding' }],
                };
                await bus.emit(tempEv);
                await bus.emit(selfNoNtEv);
                await bus.emit(selfNoNtCollidingEv);
                handle.stop();
                await handle.drain();
            } finally {
                handle.stop();
            }

            expect(dispatched).toHaveLength(3);
            const tempResolvedId = Number(dispatched[0]!.message_id);
            expect(tempResolvedId).not.toBe(tempBase);
            expect((await messages.findMeta(tempBase))?.targetId).toBe(555);
            expect((await messages.findMeta(tempResolvedId))?.clientSequence).toBe(41);

            const selfResolvedId = Number(dispatched[1]!.message_id);
            expect(selfResolvedId).toBe(selfNoNtBase);
            expect((await messages.findMeta(selfResolvedId))?.eventName).toBe(
                PRIVATE_SENT_MESSAGE_EVENT,
            );

            const selfCollidingResolvedId = Number(dispatched[2]!.message_id);
            expect(selfCollidingResolvedId).not.toBe(selfNoNtCollidingBase);
            expect((await messages.findMeta(selfNoNtCollidingBase))?.targetId).toBe(556);
            expect((await messages.findMeta(selfCollidingResolvedId))?.eventName).toBe(
                PRIVATE_SENT_MESSAGE_EVENT,
            );

            await messages.close();
            messages = new MessageStore(dbPath);
            await messages.initialization;
            const reopenedResolver = createMessageIdResolver(messages);
            expect(await reopenedResolver(false, 40004, 41, PRIVATE_MESSAGE_EVENT)).toBe(
                tempResolvedId,
            );
            expect(await reopenedResolver(false, 40005, 51, PRIVATE_SENT_MESSAGE_EVENT)).toBe(
                selfResolvedId,
            );
            expect(await reopenedResolver(false, 40005, 52, PRIVATE_SENT_MESSAGE_EVENT)).toBe(
                selfCollidingResolvedId,
            );

            // Live temp_message carrying ntMsgSeq > 0 through handleTempMessage +
            // storeEventResolved and direct storeEvent must preserve its meta slot.
            const reopenedConvCtx: ConverterContext = {
                ...converter(media),
                messageIdResolver: reopenedResolver,
            };
            const busTempNt = new BridgeEventBus();
            const dispatchedTempNt: JsonObject[] = [];
            const tempNtBaseId = hashMessageIdInt32(812, 20007, PRIVATE_MESSAGE_EVENT);
            const handleTempNt = registerEventPipeline({
                uin: '10001',
                selfId: 10001,
                bridge: { events: busTempNt } as never,
                messageStore: messages,
                mediaStore: media,
                reactionStore: {} as never,
                tempSessions: new TempSessionStore(),
                converterCtx: reopenedConvCtx,
                config: {
                    networks: { httpServers: [], httpClients: [], wsServers: [], wsClients: [] },
                } as never,
                getUptimeMs: () => 0,
                cacheMessageMeta: (id: number, meta: Parameters<MessageStore['storeMeta']>[1]) =>
                    messages.storeMetaResolved(id, meta),
                dispatchEvent: async (ev: JsonObject) => {
                    dispatchedTempNt.push(ev);
                    await messages.storeEventResolved(
                        Number(ev.message_id),
                        false,
                        Number(ev.user_id),
                        Number(ev.message_seq),
                        PRIVATE_MESSAGE_EVENT,
                        ev,
                    );
                },
            } satisfies OneBotInstanceContext);

            try {
                const tempNtEv: TempMessage = {
                    kind: 'temp_message',
                    time: 1700002400,
                    selfUin: 10001,
                    senderUin: 20007,
                    groupId: 90001,
                    senderNick: 'TempNtPeer',
                    msgSeq: 812,
                    clientSeq: 812,
                    ntMsgSeq: 9812,
                    sequenceAuthoritative: true,
                    elements: [{ type: 'text', text: 'temp with nt seq' }],
                };
                await busTempNt.emit(tempNtEv);
                handleTempNt.stop();
                await handleTempNt.drain();
            } finally {
                handleTempNt.stop();
            }

            expect(dispatchedTempNt).toHaveLength(1);
            expect(dispatchedTempNt[0]?.message_id).toBe(tempNtBaseId);
            expect(await messages.findMeta(tempNtBaseId)).toMatchObject({
                sequence: 9812,
                clientSequence: 812,
                eventName: PRIVATE_MESSAGE_EVENT,
            });
            expect(await messages.findEvent(tempNtBaseId)).toMatchObject({
                message_id: tempNtBaseId,
                message_seq: 812,
            });
            await expect(
                messages.storeEvent(
                    tempNtBaseId,
                    false,
                    20007,
                    812,
                    PRIVATE_MESSAGE_EVENT,
                    dispatchedTempNt[0]!,
                ),
            ).resolves.toBe(true);
            expect(await messages.findMeta(tempNtBaseId)).toMatchObject({
                sequence: 9812,
                clientSequence: 812,
            });

            // cachePrivateMessageMeta returns authoritative baseId even when storedId === baseId
            // so a newer colliding friend row does not hijack converted.message_id on redelivery.
            const tempBaseId = hashMessageIdInt32(905, 20010, PRIVATE_MESSAGE_EVENT);
            await messages.storeMetaResolved(tempBaseId, {
                isGroup: false,
                targetId: 20010,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 905,
                random: 0,
                timestamp: 1700002800,
            });
            const newerFriendId = await messages.storeMetaResolved(tempBaseId, {
                isGroup: false,
                targetId: 20010,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 905,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700002805,
            });
            expect(newerFriendId).not.toBe(tempBaseId);

            const busRedeliver = new BridgeEventBus();
            const dispatchedRedeliver: JsonObject[] = [];
            const handleRedeliver = registerEventPipeline({
                uin: '10001',
                selfId: 10001,
                bridge: { events: busRedeliver } as never,
                messageStore: messages,
                mediaStore: media,
                reactionStore: {} as never,
                tempSessions: new TempSessionStore(),
                converterCtx: reopenedConvCtx,
                config: {
                    networks: { httpServers: [], httpClients: [], wsServers: [], wsClients: [] },
                } as never,
                getUptimeMs: () => 0,
                cacheMessageMeta: (id: number, meta: Parameters<MessageStore['storeMeta']>[1]) =>
                    messages.storeMetaResolved(id, meta),
                dispatchEvent: async (ev: JsonObject) => {
                    dispatchedRedeliver.push(ev);
                },
            } satisfies OneBotInstanceContext);

            try {
                const tempBaseEv: TempMessage = {
                    kind: 'temp_message',
                    time: 1700002800,
                    selfUin: 10001,
                    senderUin: 20010,
                    groupId: 90001,
                    senderNick: 'TempBasePeer',
                    msgSeq: 905,
                    clientSeq: 905,
                    elements: [{ type: 'text', text: 'redelivered temp' }],
                };
                await busRedeliver.emit(tempBaseEv);
                handleRedeliver.stop();
                await handleRedeliver.drain();
            } finally {
                handleRedeliver.stop();
            }

            expect(dispatchedRedeliver).toHaveLength(1);
            expect(dispatchedRedeliver[0]?.message_id).toBe(tempBaseId);
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('preserves opaque seq=0 collision isolation and idempotency across storeEventResolved and storeMeta', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            // Private (0, 0) opaque collisions within drift window distinguish rows by random.
            const opaqueBase = 1234567;
            const opaque1 = await messages.storeMetaResolved(opaqueBase, {
                isGroup: false,
                targetId: 30003,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 0,
                random: 11111,
                timestamp: 1700000300,
            });
            const opaque2 = await messages.storeMetaResolved(opaqueBase, {
                isGroup: false,
                targetId: 30003,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 0,
                random: 22222,
                timestamp: 1700000310,
            });
            expect(opaque1).toBe(opaqueBase);
            expect(opaque2).not.toBe(opaqueBase);
            expect((await messages.findMeta(opaque1))?.random).toBe(11111);
            expect((await messages.findMeta(opaque2))?.random).toBe(22222);

            // Group seq>0 vs opaque seq=0 in storeEventResolved probes cleanly and persists
            // random so repeated storeEventResolved and storeMetaResolved stay idempotent.
            const groupOldImg = await elementsToOneBotSegments(
                converter(media),
                [{ type: 'image', ...image, fileId: 'opaque-old.png', md5Hex: 'ee'.repeat(16) }],
                true,
                100,
            );
            const groupOpaqueBase = 123456;
            await messages.storeMetaResolved(groupOpaqueBase, {
                isGroup: true,
                targetId: 100,
                sequence: 85496,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 1,
                timestamp: 1700000500,
            });
            await messages.storeEvent(groupOpaqueBase, true, 100, 85496, GROUP_MESSAGE_EVENT, {
                time: 1700000500,
                post_type: 'message',
                message_type: 'group',
                group_id: 100,
                message_id: groupOpaqueBase,
                message_seq: 85496,
                message: groupOldImg,
            });
            const opaqueFileEv: JsonObject = {
                time: 1700000505,
                post_type: 'message_sent',
                message_type: 'group',
                group_id: 100,
                message_id: groupOpaqueBase,
                message_seq: 0,
                message: [{ type: 'text', data: { text: 'oidb file send' } }],
            };
            const groupOpaqueRes = await messages.storeEventResolved(
                groupOpaqueBase,
                true,
                100,
                0,
                GROUP_MESSAGE_EVENT,
                opaqueFileEv,
                { sequenceAuthoritative: false, random: 777 },
            );
            expect(groupOpaqueRes.stored).toBe(true);
            expect(groupOpaqueRes.messageId).not.toBe(groupOpaqueBase);
            expect(opaqueFileEv.message_id).toBe(groupOpaqueRes.messageId);
            expect((await messages.findMeta(groupOpaqueBase))?.sequence).toBe(85496);
            expect((await messages.findMedia(groupOpaqueBase))?.[0]?.md5Hex).toBe('ee'.repeat(16));

            const idemGroupRes = await messages.storeEventResolved(
                groupOpaqueBase,
                true,
                100,
                0,
                GROUP_MESSAGE_EVENT,
                { ...opaqueFileEv, message_id: groupOpaqueBase },
                { sequenceAuthoritative: false, random: 777 },
            );
            expect(idemGroupRes.messageId).toBe(groupOpaqueRes.messageId);
            expect((await messages.findMeta(groupOpaqueRes.messageId))?.random).toBe(777);
            const idemGroupMetaId = await messages.storeMetaResolved(groupOpaqueBase, {
                isGroup: true,
                targetId: 100,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 777,
                timestamp: 1700000505,
            });
            expect(idemGroupMetaId).toBe(groupOpaqueRes.messageId);

            // PRIVATE_NT_MESSAGE_EVENT(seq=500, clientSeq=0) vs unrelated non-NT seq=0 in
            // storeEventResolved probes cleanly and persists client_sequence for idempotency.
            const ntVsNonNtBase = 234567;
            await messages.storeMetaResolved(ntVsNonNtBase, {
                isGroup: false,
                targetId: 20002,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 0,
                privateDirection: 'incoming',
                random: 2,
                timestamp: 1700000600,
            });
            await messages.storeEvent(ntVsNonNtBase, false, 20002, 500, PRIVATE_NT_MESSAGE_EVENT, {
                time: 1700000600,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20002,
                message_id: ntVsNonNtBase,
                message_seq: 0,
                message: [{ type: 'text', data: { text: 'M1 original' } }],
            });
            const m2Event: JsonObject = {
                time: 1700000610,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20002,
                message_id: ntVsNonNtBase,
                message_seq: 999,
                message: [{ type: 'text', data: { text: 'M2 unrelated' } }],
            };
            const privProbeRes = await messages.storeEventResolved(
                ntVsNonNtBase,
                false,
                20002,
                0,
                PRIVATE_MESSAGE_EVENT,
                m2Event,
            );
            expect(privProbeRes.stored).toBe(true);
            expect(privProbeRes.messageId).not.toBe(ntVsNonNtBase);
            expect((await messages.findEvent(ntVsNonNtBase))?.message).toEqual([
                { type: 'text', data: { text: 'M1 original' } },
            ]);

            const idemPrivRes = await messages.storeEventResolved(
                ntVsNonNtBase,
                false,
                20002,
                0,
                PRIVATE_MESSAGE_EVENT,
                { ...m2Event, message_id: ntVsNonNtBase },
            );
            expect(idemPrivRes.messageId).toBe(privProbeRes.messageId);
            expect((await messages.findMeta(privProbeRes.messageId))?.clientSequence).toBe(999);
            const idemPrivMetaId = await messages.storeMetaResolved(ntVsNonNtBase, {
                isGroup: false,
                targetId: 20002,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 999,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700000610,
            });
            expect(idemPrivMetaId).toBe(privProbeRes.messageId);

            // Direct storeMeta on an opaque seq=0 group slot with a differing random replaces
            // the row and clears stale event data.
            const opaqueMetaSlot = 890123;
            await messages.storeEvent(
                opaqueMetaSlot,
                true,
                77777,
                0,
                GROUP_MESSAGE_EVENT,
                {
                    time: 1700002700,
                    post_type: 'message',
                    message_type: 'group',
                    group_id: 77777,
                    user_id: 10001,
                    message_id: opaqueMetaSlot,
                    message_seq: 0,
                    message: [{ type: 'text', data: { text: 'stale opaque event' } }],
                },
                { sequenceAuthoritative: false, random: 111 },
            );
            await messages.storeMeta(opaqueMetaSlot, {
                isGroup: true,
                targetId: 77777,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 222,
                timestamp: 1700002700,
            });
            expect(await messages.findEvent(opaqueMetaSlot)).toBeNull();
            expect(await messages.findMeta(opaqueMetaSlot)).toMatchObject({ random: 222 });
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('merges probed PRIVATE_NT_MESSAGE_EVENT metadata and deletes recalled probed rows via storeEventResolved', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;

        try {
            // Occupy the canonical NT base slot with an unrelated group message so the friend NT
            // metadata probes to a distinct slot.
            const baseId = hashMessageIdInt32(9001, 20015, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(baseId, {
                isGroup: true,
                targetId: 55555,
                sequence: 10,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 1,
                timestamp: 1700004000,
            });
            const probedNtId = await messages.storeMetaResolved(baseId, {
                isGroup: false,
                targetId: 20015,
                sequence: 9001,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 505,
                privateDirection: 'incoming',
                random: 44,
                timestamp: 1700004010,
            });
            expect(probedNtId).not.toBe(baseId);

            // Live cacheMessageEvent calls storeEventResolved with non-NT PRIVATE_MESSAGE_EVENT
            // and the colliding baseId; fallback resolution must find and merge into probedNtId.
            const liveEvent: JsonObject = {
                time: 1700004010,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20015,
                message_id: baseId,
                message_seq: 505,
                message: [{ type: 'text', data: { text: 'merged onto probed NT slot' } }],
            };
            const mergedRes = await messages.storeEventResolved(
                baseId,
                false,
                20015,
                505,
                PRIVATE_MESSAGE_EVENT,
                liveEvent,
            );
            expect(mergedRes).toEqual({ stored: true, messageId: probedNtId });
            expect(await messages.findEvent(probedNtId)).toMatchObject({
                message_id: probedNtId,
                user_id: 20015,
            });
            expect(await messages.findMeta(baseId)).toMatchObject({
                isGroup: true,
                targetId: 55555,
            });

            // Recall cleanup via storeEventResolved with colliding baseId must delete the probed
            // PRIVATE_NT_MESSAGE_EVENT row while leaving the unrelated occupant intact.
            const recallBaseId = hashMessageIdInt32(9002, 20015, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(recallBaseId, {
                isGroup: true,
                targetId: 55556,
                sequence: 11,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 2,
                timestamp: 1700004100,
            });
            const probedRecalledId = await messages.storeMetaResolved(recallBaseId, {
                isGroup: false,
                targetId: 20015,
                sequence: 9002,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 506,
                privateDirection: 'incoming',
                random: 45,
                timestamp: 1700004115,
            });
            expect(probedRecalledId).not.toBe(recallBaseId);

            // Simulate slight clock skew where recall tombstone arrives at 1700004110 (leaving the
            // probed meta row at 1700004115 intact), followed by storeEventResolved at 1700004110.
            await messages.recordPrivateRecall(20015, 506, false, 1700004110);
            expect(await messages.findMeta(probedRecalledId)).not.toBeNull();

            const suppressedRes = await messages.storeEventResolved(
                recallBaseId,
                false,
                20015,
                506,
                PRIVATE_MESSAGE_EVENT,
                {
                    time: 1700004110,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 20015,
                    message_id: recallBaseId,
                    message_seq: 506,
                    message: [{ type: 'text', data: { text: 'should be suppressed' } }],
                },
            );
            expect(suppressedRes).toEqual({ stored: false, messageId: probedRecalledId });
            expect(await messages.findMeta(probedRecalledId)).toBeNull();
            expect(await messages.findMeta(recallBaseId)).toMatchObject({
                isGroup: true,
                targetId: 55556,
            });
        } finally {
            await messages.close();
        }
    });

    it('merges valid legacy self-keyed outgoing rows while rejecting mismatched namespaces or drifted non-NT repeats', async () => {
        const { dbPath } = location();
        const messages = new MessageStore(dbPath);
        await messages.initialization;
        const media = new MediaStore(dbPath);
        await media.initialization;

        try {
            // Legacy self-keyed outgoing NT row (session_id=selfId, target_id=peerId) merges
            // cleanly via storeEventResolved without wiping clientSequence, random, or media_data.
            const legacySelfKeyedId = 567890;
            const selfImg = await elementsToOneBotSegments(
                converter(media),
                [
                    {
                        type: 'image',
                        ...image,
                        isGroup: false,
                        sessionId: 20006,
                        fileId: 'self-legacy.png',
                        md5Hex: 'ff'.repeat(16),
                    },
                ],
                false,
                20006,
            );
            await messages.storeMeta(legacySelfKeyedId, {
                isGroup: false,
                targetId: 10001,
                sequence: 7000,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 701,
                privateDirection: 'outgoing',
                random: 702,
                timestamp: 1700002300,
            });
            await messages.storeEvent(
                legacySelfKeyedId,
                false,
                10001,
                7000,
                PRIVATE_NT_MESSAGE_EVENT,
                {
                    time: 1700002300,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: 20006,
                    message_id: legacySelfKeyedId,
                    message_seq: 701,
                    message: selfImg,
                },
            );
            const mergedSelfRes = await messages.storeEventResolved(
                legacySelfKeyedId,
                false,
                20006,
                7000,
                PRIVATE_NT_MESSAGE_EVENT,
                {
                    time: 1700002300,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: 20006,
                    message_id: legacySelfKeyedId,
                    message_seq: 701,
                    message: selfImg,
                },
            );
            expect(mergedSelfRes).toEqual({ stored: true, messageId: legacySelfKeyedId });
            expect(await messages.findMeta(legacySelfKeyedId)).toMatchObject({
                clientSequence: 701,
                random: 702,
            });
            expect((await messages.findMedia(legacySelfKeyedId))?.[0]?.md5Hex).toBe(
                'ff'.repeat(16),
            );

            // A non-NT legacy self-keyed outgoing row must NOT match across a different event_name
            // or after >30s timestamp drift.
            const legacyNonNtId = 567891;
            await messages.storeMeta(legacyNonNtId, {
                isGroup: false,
                targetId: 10001,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_SENT_MESSAGE_EVENT,
                clientSequence: 705,
                privateDirection: 'outgoing',
                random: 706,
                timestamp: 1700005000,
            });
            await messages.storeEvent(legacyNonNtId, false, 10001, 0, PRIVATE_SENT_MESSAGE_EVENT, {
                time: 1700005000,
                post_type: 'message_sent',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 10001,
                target_id: 20016,
                message_id: legacyNonNtId,
                message_seq: 705,
                message: [{ type: 'text', data: { text: 'old self-sent non-NT' } }],
            });
            const driftedNonNtId = await messages.storeMetaResolved(legacyNonNtId, {
                isGroup: false,
                targetId: 20016,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_SENT_MESSAGE_EVENT,
                clientSequence: 705,
                privateDirection: 'outgoing',
                random: 707,
                timestamp: 1700012200,
            });
            expect(driftedNonNtId).not.toBe(legacyNonNtId);
            expect((await messages.findEvent(legacyNonNtId))?.time).toBe(1700005000);

            const wrongNsNonNtId = await messages.storeMetaResolved(legacyNonNtId, {
                isGroup: false,
                targetId: 20016,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 705,
                privateDirection: 'outgoing',
                random: 708,
                timestamp: 1700005005,
            });
            expect(wrongNsNonNtId).not.toBe(legacyNonNtId);
        } finally {
            await media.close();
            await messages.close();
        }
    });
});
