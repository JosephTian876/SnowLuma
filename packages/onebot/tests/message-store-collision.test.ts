import { afterEach, describe, expect, it, vi } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { BridgeEventBus } from '@snowluma/protocol/event-bus';
import type { FriendMessage, GroupMessage, TempMessage } from '@snowluma/protocol/events';
import { elementsToOneBotSegments, type ConverterContext } from '../src/event-converter';
import { registerEventPipeline } from '../src/event-pipeline';
import { MediaIndexer } from '../src/media-indexer';
import { MediaStore } from '../src/media-store';
import {
    GROUP_MESSAGE_EVENT,
    PRIVATE_MESSAGE_EVENT,
    PRIVATE_NT_MESSAGE_EVENT,
    PRIVATE_SENT_MESSAGE_EVENT,
    hashMessageIdInt32,
    hashMessageIdInt32Probe,
    probeOpaqueMessageIdInt32,
} from '../src/message-id';
import { createMessageIdResolver } from '../src/message-id-resolver';
import { MessageStore } from '../src/message-store';
import type { OneBotInstanceContext } from '../src/instance-context';
import { backfillReplyTarget } from '../src/modules/message-actions';
import { TempSessionStore } from '../src/temp-session-store';
import type { JsonObject } from '../src/types';

const directories: string[] = [];
afterEach(() => {
    for (const dir of directories.splice(0)) {
        fs.rmSync(dir, { recursive: true, force: true });
    }
});

function location() {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'message-store-collision-'));
    directories.push(directory);
    return {
        directory,
        dbPath: path.join(directory, 'messages.db'),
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

describe('MessageStore collision probing and monotonic identity', () => {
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

            // One-way convergence: a canonical peer-keyed outgoing row must NOT be reverted back
            // to selfId when a legacy self-keyed write targets the same slot.
            const canonicalPeerId = 567892;
            await messages.storeMeta(canonicalPeerId, {
                isGroup: false,
                targetId: 20017,
                sequence: 7100,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 711,
                privateDirection: 'outgoing',
                random: 712,
                timestamp: 1700005100,
            });
            await messages.storeEvent(
                canonicalPeerId,
                false,
                20017,
                7100,
                PRIVATE_NT_MESSAGE_EVENT,
                {
                    time: 1700005100,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: 20017,
                    message_id: canonicalPeerId,
                    message_seq: 711,
                    message: [{ type: 'text', data: { text: 'canonical peer-keyed row' } }],
                },
            );
            const reverseLegacyId = await messages.storeMetaResolved(canonicalPeerId, {
                isGroup: false,
                targetId: 10001,
                sequence: 7100,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 711,
                privateDirection: 'outgoing',
                random: 713,
                timestamp: 1700005101,
            });
            expect(reverseLegacyId).not.toBe(canonicalPeerId);
            expect((await messages.findMeta(canonicalPeerId))?.targetId).toBe(20017);
        } finally {
            await media.close();
            await messages.close();
        }
    });

    it('monotonically preserves authoritative NT sequence, client_sequence, and private_direction across non-NT receipts and partial updates', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            // Live NT self-echo arrives before a non-authoritative send receipt (zero hash collision).
            const ntBase = hashMessageIdInt32(9001, 20015, PRIVATE_NT_MESSAGE_EVENT);
            const nonNtBase = hashMessageIdInt32(505, 20015, PRIVATE_SENT_MESSAGE_EVENT);
            expect(ntBase).not.toBe(nonNtBase);

            const storedNt = await messages.storeMetaResolved(ntBase, {
                isGroup: false,
                targetId: 20015,
                sequence: 9001,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 505,
                privateDirection: 'outgoing',
                random: 44,
                timestamp: 1700004010,
            });
            await messages.storeEventResolved(
                storedNt,
                false,
                20015,
                505,
                PRIVATE_SENT_MESSAGE_EVENT,
                {
                    time: 1700004010,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: 20015,
                    message_id: storedNt,
                    message_seq: 505,
                    message: [{ type: 'text', data: { text: 'nt self echo' } }],
                },
            );
            expect(await messages.listSessionEvents(false, 20015, 10)).toHaveLength(1);

            const afterReceiptId = await messages.storeMetaResolved(nonNtBase, {
                isGroup: false,
                targetId: 20015,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_SENT_MESSAGE_EVENT,
                clientSequence: 505,
                privateDirection: 'outgoing',
                random: 0,
                timestamp: 1700004010,
            });
            expect(afterReceiptId).toBe(storedNt);
            expect(await messages.findMeta(storedNt)).toMatchObject({
                sequence: 9001,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 505,
                privateDirection: 'outgoing',
                random: 44,
            });
            expect(await messages.listSessionEvents(false, 20015, 10)).toHaveLength(1);

            // Direct storeMeta with non-NT metadata on the NT slot also never downgrades it.
            await messages.storeMeta(storedNt, {
                isGroup: false,
                targetId: 20015,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_SENT_MESSAGE_EVENT,
                clientSequence: 505,
                privateDirection: 'outgoing',
                random: 0,
                timestamp: 1700004010,
            });
            expect(await messages.findMeta(storedNt)).toMatchObject({
                sequence: 9001,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
            });

            // Authoritative temp_message (ntMsgSeq > 0) is also protected from sequence=0 downgrade.
            const tempId = hashMessageIdInt32(812, 20018, PRIVATE_MESSAGE_EVENT);
            await messages.storeMetaResolved(tempId, {
                isGroup: false,
                targetId: 20018,
                sequence: 9812,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 812,
                random: 99,
                timestamp: 1700004015,
            });
            await messages.storeMetaResolved(tempId, {
                isGroup: false,
                targetId: 20018,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 812,
                random: 0,
                timestamp: 1700004015,
            });
            expect(await messages.findMeta(tempId)).toMatchObject({
                sequence: 9812,
                sequenceAuthoritative: true,
                clientSequence: 812,
                random: 99,
            });

            // Partial same-ntMsgSeq metadata omitting clientSequence and privateDirection must
            // preserve existing recall lookup fields.
            const ntIncomingId = hashMessageIdInt32(9002, 20015, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(ntIncomingId, {
                isGroup: false,
                targetId: 20015,
                sequence: 9002,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 506,
                privateDirection: 'incoming',
                random: 55,
                timestamp: 1700004020,
            });
            expect(await messages.findPrivateMessageId(20015, 506, false)).toBe(ntIncomingId);

            await messages.storeMetaResolved(ntIncomingId, {
                isGroup: false,
                targetId: 20015,
                sequence: 9002,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 0,
                random: 0,
                timestamp: 1700004020,
            });
            expect(await messages.findPrivateMessageId(20015, 506, false)).toBe(ntIncomingId);
            expect(await messages.findMeta(ntIncomingId)).toMatchObject({
                sequence: 9002,
                sequenceAuthoritative: true,
                clientSequence: 506,
                privateDirection: 'incoming',
                random: 55,
            });
        } finally {
            await messages.close();
        }
    });

    it('enriches legacy directionless non-NT meta-only rows in place via storeEventResolved', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            const legacyId = 444444;
            await messages.storeMeta(legacyId, {
                isGroup: false,
                targetId: 20016,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 0,
                random: 777,
                timestamp: 1700004030,
            });

            const res = await messages.storeEventResolved(
                legacyId,
                false,
                20016,
                500,
                PRIVATE_MESSAGE_EVENT,
                {
                    time: 1700004030,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 20016,
                    message_id: legacyId,
                    message_seq: 500,
                    message: [{ type: 'text', data: { text: 'enriched friend event' } }],
                },
            );
            expect(res).toEqual({ stored: true, messageId: legacyId });
            expect(await messages.findEvent(legacyId)).toMatchObject({
                message_id: legacyId,
                user_id: 20016,
            });
            expect(await messages.findMeta(legacyId)).toMatchObject({
                sequence: 500,
                sequenceAuthoritative: true,
                privateDirection: 'incoming',
                random: 777,
            });
        } finally {
            await messages.close();
        }
    });

    it('requires valid timestamps and matching known directions before upgrading non-NT rows to PRIVATE_NT_MESSAGE_EVENT', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            // Quadrant 1: old storeEvent-first non-NT row (seq=42, clientSeq=0, ts=1600000000)
            // directly collided by NT metadata missing a valid timestamp (ts=0) must probe cleanly.
            const oldSlot = 555555;
            await messages.storeEvent(oldSlot, false, 20017, 42, PRIVATE_MESSAGE_EVENT, {
                time: 1600000000,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20017,
                message_id: oldSlot,
                message_seq: 42,
                message: [{ type: 'text', data: { text: '2020 event' } }],
            });
            const probedNoTsId = await messages.storeMetaResolved(oldSlot, {
                isGroup: false,
                targetId: 20017,
                sequence: 9999,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 42,
                privateDirection: 'incoming',
                random: 88,
                timestamp: 0,
            });
            expect(probedNoTsId).not.toBe(oldSlot);
            expect(await messages.findMeta(oldSlot)).toMatchObject({
                sequence: 42,
                eventName: PRIVATE_MESSAGE_EVENT,
                timestamp: 1600000000,
            });

            // Directionless NT metadata (privateDirection=undefined) must also not upgrade a
            // directed storeEvent-first row even within the drift window.
            const probedNoDirId = await messages.storeMetaResolved(oldSlot, {
                isGroup: false,
                targetId: 20017,
                sequence: 9998,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 42,
                random: 89,
                timestamp: 1600000005,
            });
            expect(probedNoDirId).not.toBe(oldSlot);

            // Quadrant 3: non-NT row with (seq=0, clientSeq=43, ts=1600000000) directly collided
            // by NT metadata with timestamp=0 must also probe cleanly.
            const oldZeroSeqSlot = 555556;
            await messages.storeMeta(oldZeroSeqSlot, {
                isGroup: false,
                targetId: 20017,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 43,
                privateDirection: 'incoming',
                random: 90,
                timestamp: 1600000000,
            });
            const probedZeroSeqId = await messages.storeMetaResolved(oldZeroSeqSlot, {
                isGroup: false,
                targetId: 20017,
                sequence: 9997,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 43,
                privateDirection: 'incoming',
                random: 91,
                timestamp: 0,
            });
            expect(probedZeroSeqId).not.toBe(oldZeroSeqSlot);
            expect(await messages.findMeta(oldZeroSeqSlot)).toMatchObject({
                sequence: 0,
                clientSequence: 43,
                eventName: PRIVATE_MESSAGE_EVENT,
            });
        } finally {
            await messages.close();
        }
    });

    it('keeps pre-resolved probe slots on the canonical SHA-1 probe chain across TOCTOU races', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            const groupId = 700;
            const targetSeq = 888;
            const gBase = hashMessageIdInt32(targetSeq, groupId, GROUP_MESSAGE_EVENT);
            const gProbe1 = hashMessageIdInt32Probe(targetSeq, groupId, GROUP_MESSAGE_EVENT, 1);
            const gProbe2 = hashMessageIdInt32Probe(targetSeq, groupId, GROUP_MESSAGE_EVENT, 2);
            const gOpaque1 = probeOpaqueMessageIdInt32(gProbe1, 1);
            expect(gProbe2).not.toBe(gOpaque1);

            // Occupy gBase with an unrelated message so pre-resolution returns gProbe1.
            await messages.storeMeta(gBase, {
                isGroup: true,
                targetId: 901,
                sequence: 1,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 1,
                timestamp: 1700006000,
            });
            const preResolved = await messages.resolveMessageId({
                isGroup: true,
                sessionId: groupId,
                sequence: targetSeq,
                eventName: GROUP_MESSAGE_EVENT,
            });
            expect(preResolved).toBe(gProbe1);

            // Concurrent write takes gProbe1 while async fetch is in flight.
            await messages.storeMeta(gProbe1, {
                isGroup: true,
                targetId: 902,
                sequence: 2,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 2,
                timestamp: 1700006001,
            });

            // storeEventResolved with preResolved must advance to canonical gProbe2, not Weyl gOpaque1.
            const res = await messages.storeEventResolved(
                preResolved,
                true,
                groupId,
                targetSeq,
                GROUP_MESSAGE_EVENT,
                {
                    time: 1700006005,
                    post_type: 'message',
                    message_type: 'group',
                    group_id: groupId,
                    user_id: 800,
                    message_id: preResolved,
                    message_seq: targetSeq,
                    message: [{ type: 'text', data: { text: 'toctou deterministic probe' } }],
                },
            );
            expect(res).toEqual({ stored: true, messageId: gProbe2 });
            expect(await messages.findEvent(gProbe2)).toMatchObject({
                message_id: gProbe2,
                group_id: groupId,
                message_seq: targetSeq,
            });
            expect(await messages.findMeta(gBase)).toMatchObject({ targetId: 901, sequence: 1 });
            expect(await messages.findMeta(gProbe1)).toMatchObject({ targetId: 902, sequence: 2 });
        } finally {
            await messages.close();
        }
    });

    it('detects mismatched event.message_seq collisions under non-NT positive sequences instead of erasing clientSequence', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            // Scenario A: meta-only temp_message (seq=500, clientSeq=7, dir=-1) must NOT be
            // overwritten by a colliding friend or temp event carrying message_seq=500 (!== 7).
            const tempSlot = 666661;
            await messages.storeMeta(tempSlot, {
                isGroup: false,
                targetId: 20002,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 7,
                random: 11,
                timestamp: 1700007000,
            });
            const collidingFriendRes = await messages.storeEventResolved(
                tempSlot,
                false,
                20002,
                500,
                PRIVATE_MESSAGE_EVENT,
                {
                    time: 1700007005,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 20002,
                    message_id: tempSlot,
                    message_seq: 500,
                    message: [{ type: 'text', data: { text: 'colliding friend event' } }],
                },
            );
            expect(collidingFriendRes.stored).toBe(true);
            expect(collidingFriendRes.messageId).not.toBe(tempSlot);
            expect(await messages.findMeta(tempSlot)).toMatchObject({
                sequence: 500,
                clientSequence: 7,
                random: 11,
            });
            expect((await messages.findMeta(tempSlot))?.privateDirection).toBeUndefined();
            expect(await messages.findEvent(tempSlot)).toBeNull();

            // Scenario B: stored row with sequence===client_sequence===500 (has_data=1) must NOT
            // be overwritten by a colliding event carrying message_seq=999.
            const storedSlot = 666662;
            await messages.storeMeta(storedSlot, {
                isGroup: false,
                targetId: 20002,
                sequence: 500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 500,
                privateDirection: 'incoming',
                random: 12,
                timestamp: 1700007100,
            });
            await messages.storeEvent(storedSlot, false, 20002, 500, PRIVATE_MESSAGE_EVENT, {
                time: 1700007100,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: 20002,
                message_id: storedSlot,
                message_seq: 500,
                message: [{ type: 'text', data: { text: 'original seq 500' } }],
            });
            const collidingSeq999Res = await messages.storeEventResolved(
                storedSlot,
                false,
                20002,
                500,
                PRIVATE_MESSAGE_EVENT,
                {
                    time: 1700007105,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 20002,
                    message_id: storedSlot,
                    message_seq: 999,
                    message: [{ type: 'text', data: { text: 'colliding seq 999' } }],
                },
            );
            expect(collidingSeq999Res.stored).toBe(true);
            expect(collidingSeq999Res.messageId).not.toBe(storedSlot);
            expect((await messages.findEvent(storedSlot))?.message).toEqual([
                { type: 'text', data: { text: 'original seq 500' } },
            ]);
        } finally {
            await messages.close();
        }
    });

    it('monotonically preserves authoritative group sequence_authoritative and positive timestamps in stmtStoreEvent', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            // Group row seeded with authoritative metadata (e.g. essence/todo/ai-voice/live meta)
            // followed by a fallback reply backfill with sequenceAuthoritative=false and time=0.
            const groupSlot = hashMessageIdInt32(100, 77700, GROUP_MESSAGE_EVENT);
            await messages.storeMetaResolved(groupSlot, {
                isGroup: true,
                targetId: 77700,
                sequence: 100,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 888,
                timestamp: 1700008100,
            });
            const fallbackRes = await messages.storeEventResolved(
                groupSlot,
                true,
                77700,
                100,
                GROUP_MESSAGE_EVENT,
                {
                    time: 0,
                    post_type: 'message',
                    message_type: 'group',
                    group_id: 77700,
                    user_id: 10002,
                    message_id: groupSlot,
                    message_seq: 100,
                    message: [{ type: 'text', data: { text: '[引用消息]' } }],
                },
                { sequenceAuthoritative: false },
            );
            expect(fallbackRes).toEqual({ stored: true, messageId: groupSlot });
            expect(await messages.findMeta(groupSlot)).toMatchObject({
                sequence: 100,
                sequenceAuthoritative: true,
                random: 888,
                timestamp: 1700008100,
            });
            expect(await messages.resolveReplySequence(true, 77700, groupSlot)).toBe(100);

            // Private row with positive timestamp must not have its timestamp cleared by a time=0
            // event matching the same NT sequence.
            const privSlot = hashMessageIdInt32(9500, 20019, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(privSlot, {
                isGroup: false,
                targetId: 20019,
                sequence: 9500,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 550,
                privateDirection: 'incoming',
                random: 77,
                timestamp: 1700008200,
            });
            await messages.storeEventResolved(
                privSlot,
                false,
                20019,
                9500,
                PRIVATE_NT_MESSAGE_EVENT,
                {
                    time: 0,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 20019,
                    message_id: privSlot,
                    message_seq: 550,
                    message: [{ type: 'text', data: { text: 'zero time event' } }],
                },
            );
            expect((await messages.findMeta(privSlot))?.timestamp).toBe(1700008200);
        } finally {
            await messages.close();
        }
    });

    it('upgrades pre-existing non-NT (seq=0, clientSeq>0) rows in place when NT metadata arrives later without hash collision', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            const peerId = 20025;
            const nonNtId = hashMessageIdInt32(505, peerId, PRIVATE_SENT_MESSAGE_EVENT);
            const ntBase = hashMessageIdInt32(9001, peerId, PRIVATE_NT_MESSAGE_EVENT);
            expect(nonNtId).not.toBe(ntBase);

            // Non-NT send receipt lands first without ntMsgSeq.
            const storedNonNt = await messages.storeMetaResolved(nonNtId, {
                isGroup: false,
                targetId: peerId,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_SENT_MESSAGE_EVENT,
                clientSequence: 505,
                privateDirection: 'outgoing',
                random: 44,
                timestamp: 1700004010,
            });
            expect(storedNonNt).toBe(nonNtId);
            await messages.storeEventResolved(
                nonNtId,
                false,
                peerId,
                505,
                PRIVATE_SENT_MESSAGE_EVENT,
                {
                    time: 1700004010,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: peerId,
                    message_id: nonNtId,
                    message_seq: 505,
                    message: [{ type: 'text', data: { text: 'sent before nt echo' } }],
                },
                { sequenceAuthoritative: false },
            );

            // Authoritative NT echo arrives later (zero hash collision) and must upgrade nonNtId
            // in place rather than inserting a duplicate row at ntBase.
            const upgradedId = await messages.storeMetaResolved(ntBase, {
                isGroup: false,
                targetId: peerId,
                sequence: 9001,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 505,
                privateDirection: 'outgoing',
                random: 44,
                timestamp: 1700004011,
            });
            expect(upgradedId).toBe(nonNtId);
            expect(await messages.findMeta(ntBase)).toBeNull();
            expect(await messages.findMeta(nonNtId)).toMatchObject({
                sequence: 9001,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 505,
                privateDirection: 'outgoing',
            });
            expect(await messages.listSessionEvents(false, peerId, 10)).toHaveLength(1);
            expect(await messages.resolvePrivateReplyMessageId(peerId, 505, 1700004010)).toBe(
                nonNtId,
            );

            // Recall removes the single upgraded row cleanly with zero ghost rows left behind.
            expect(await messages.recordPrivateRecall(peerId, 505, true, 1700004050)).toBe(nonNtId);
            expect(await messages.findEvent(nonNtId)).toBeNull();
            expect(await messages.findMeta(nonNtId)).toBeNull();

            // Pre-tombstone recall: if a non-NT row lingered (clock skew) and NT metadata arrives
            // under a recall tombstone, findExistingMessageIdLocked deletes the non-NT row cleanly.
            const skewedNonNtId = hashMessageIdInt32(506, peerId, PRIVATE_MESSAGE_EVENT);
            const skewedNtBase = hashMessageIdInt32(9002, peerId, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(skewedNonNtId, {
                isGroup: false,
                targetId: peerId,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 506,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700004115,
            });
            await messages.recordPrivateRecall(peerId, 506, false, 1700004110);
            expect(await messages.findMeta(skewedNonNtId)).not.toBeNull();
            const suppressedId = await messages.storeMetaResolved(skewedNtBase, {
                isGroup: false,
                targetId: peerId,
                sequence: 9002,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 506,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700004110,
            });
            expect(suppressedId).toBe(skewedNonNtId);
            expect(await messages.findMeta(skewedNonNtId)).toBeNull();

            // Directionless temp_message (dir=-1) and drifted (>30s) non-NT rows must NOT be
            // upgraded by a subsequent NT friend message.
            const tempId = hashMessageIdInt32(507, peerId, PRIVATE_MESSAGE_EVENT);
            const friendNtBase = hashMessageIdInt32(9003, peerId, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(tempId, {
                isGroup: false,
                targetId: peerId,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 507,
                random: 0,
                timestamp: 1700004200,
            });
            const friendNtId = await messages.storeMetaResolved(friendNtBase, {
                isGroup: false,
                targetId: peerId,
                sequence: 9003,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 507,
                privateDirection: 'incoming',
                random: 0,
                timestamp: 1700004205,
            });
            expect(friendNtId).toBe(friendNtBase);
            expect(await messages.findMeta(tempId)).toMatchObject({
                sequence: 0,
                clientSequence: 507,
                eventName: PRIVATE_MESSAGE_EVENT,
            });
        } finally {
            await messages.close();
        }
    });

    it('enforces peer-keyed recall tombstones on reverse self-key storeMeta and clientSeq-from-event storeHistoryEvent', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            // Direct storeMeta with targetId=selfId on a recalled peer-keyed outgoing row must
            // check the recall tombstone under the canonical peerId and delete the row.
            const peerId = 20026;
            const selfId = 10001;
            const rowId = 777701;
            await messages.storeMeta(rowId, {
                isGroup: false,
                targetId: peerId,
                sequence: 7200,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 721,
                privateDirection: 'outgoing',
                random: 722,
                timestamp: 1700009015,
            });
            await messages.storeEvent(rowId, false, peerId, 7200, PRIVATE_NT_MESSAGE_EVENT, {
                time: 1700009015,
                post_type: 'message_sent',
                message_type: 'private',
                sub_type: 'friend',
                user_id: selfId,
                target_id: peerId,
                message_id: rowId,
                message_seq: 721,
                message: [{ type: 'text', data: { text: 'outgoing peer row' } }],
            });
            await messages.recordPrivateRecall(peerId, 721, true, 1700009010);
            expect(await messages.findMeta(rowId)).not.toBeNull();

            await messages.storeMeta(rowId, {
                isGroup: false,
                targetId: selfId,
                sequence: 7200,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 721,
                privateDirection: 'outgoing',
                random: 722,
                timestamp: 1700009010,
            });
            expect(await messages.findMeta(rowId)).toBeNull();
            expect(await messages.findEvent(rowId)).toBeNull();

            // storeHistoryEvent with meta.clientSequence=0 but recalled event.message_seq=42 must
            // suppress before writing metadata or touching an unrelated colliding slot.
            await messages.recordPrivateRecall(peerId, 42, false, 1700009105);
            const occupiedSlot = 777702;
            await messages.storeMeta(occupiedSlot, {
                isGroup: true,
                targetId: 99999,
                sequence: 1,
                sequenceAuthoritative: true,
                eventName: GROUP_MESSAGE_EVENT,
                clientSequence: 0,
                random: 1,
                timestamp: 1700009100,
            });
            await expect(
                messages.storeHistoryEvent(
                    occupiedSlot,
                    false,
                    peerId,
                    0,
                    PRIVATE_MESSAGE_EVENT,
                    {
                        time: 1700009100,
                        post_type: 'message',
                        message_type: 'private',
                        sub_type: 'friend',
                        user_id: peerId,
                        message_id: occupiedSlot,
                        message_seq: 42,
                        message: [{ type: 'text', data: { text: 'recalled via event seq' } }],
                    },
                    {
                        sequenceAuthoritative: false,
                        meta: {
                            isGroup: false,
                            targetId: peerId,
                            sequence: 0,
                            sequenceAuthoritative: false,
                            eventName: PRIVATE_MESSAGE_EVENT,
                            clientSequence: 0,
                            privateDirection: 'incoming',
                            random: 0,
                            timestamp: 1700009100,
                        },
                    },
                ),
            ).resolves.toBe(false);
            expect(await messages.findMeta(occupiedSlot)).toMatchObject({
                isGroup: true,
                targetId: 99999,
                sequence: 1,
            });

            // Forward self-key convergence (`existing.session_id = selfId`, `meta.targetId = peerId`)
            // on direct `storeMeta` must ALSO check the recall tombstone under canonical `peerId`
            // and delete the recalled row rather than resurrecting it under `peerId`.
            const forwardLegacyId = 777703;
            await messages.storeMeta(forwardLegacyId, {
                isGroup: false,
                targetId: selfId,
                sequence: 7300,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 731,
                privateDirection: 'outgoing',
                random: 732,
                timestamp: 1700009200,
            });
            await messages.storeEvent(
                forwardLegacyId,
                false,
                selfId,
                7300,
                PRIVATE_NT_MESSAGE_EVENT,
                {
                    time: 1700009200,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: selfId,
                    target_id: peerId,
                    message_id: forwardLegacyId,
                    message_seq: 731,
                    message: [{ type: 'text', data: { text: 'legacy self-keyed row' } }],
                },
            );
            await messages.recordPrivateRecall(peerId, 731, true, 1700009210);
            expect(await messages.findMeta(forwardLegacyId)).not.toBeNull();

            await messages.storeMeta(forwardLegacyId, {
                isGroup: false,
                targetId: peerId,
                sequence: 7300,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 731,
                privateDirection: 'outgoing',
                random: 732,
                timestamp: 1700009200,
            });
            expect(await messages.findMeta(forwardLegacyId)).toBeNull();
            expect(await messages.findEvent(forwardLegacyId)).toBeNull();
        } finally {
            await messages.close();
        }
    });

    it('upgrades non-NT private rows via storeEventResolved/storeEvent, guards zero-time cross-namespace writes, and upgrades non-authoritative friend rows', async () => {
        const messages = new MessageStore(':memory:');
        await messages.initialization;

        try {
            // Form B (non-NT seq=0, clientSeq=610) upgraded in place via storeEventResolved with
            // PRIVATE_NT_MESSAGE_EVENT updates sequence/sequence_authoritative/event_name monotonically.
            const peerId = 20027;
            const formBId = hashMessageIdInt32(610, peerId, PRIVATE_SENT_MESSAGE_EVENT);
            const formBNtBase = hashMessageIdInt32(9610, peerId, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(formBId, {
                isGroup: false,
                targetId: peerId,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_SENT_MESSAGE_EVENT,
                clientSequence: 610,
                privateDirection: 'outgoing',
                random: 1,
                timestamp: 1700010000,
            });
            const formBRes = await messages.storeEventResolved(
                formBNtBase,
                false,
                peerId,
                9610,
                PRIVATE_NT_MESSAGE_EVENT,
                {
                    time: 1700010002,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: peerId,
                    message_id: formBNtBase,
                    message_seq: 610,
                    message: [
                        { type: 'text', data: { text: 'nt upgraded via storeEventResolved' } },
                    ],
                },
            );
            expect(formBRes).toEqual({ stored: true, messageId: formBId });
            expect(await messages.findMeta(formBId)).toMatchObject({
                sequence: 9610,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 610,
            });
            expect(await messages.listSessionEvents(false, peerId, 10)).toHaveLength(1);
            expect(
                await messages.resolveMessageId({
                    isGroup: false,
                    sessionId: peerId,
                    sequence: 9610,
                    eventName: PRIVATE_NT_MESSAGE_EVENT,
                }),
            ).toBe(formBId);

            // Form A (storeEvent-first row seq=611, clientSeq=0) upgraded in place via direct
            // storeEvent with PRIVATE_NT_MESSAGE_EVENT.
            const formAId = hashMessageIdInt32(611, peerId, PRIVATE_MESSAGE_EVENT);
            await messages.storeEvent(formAId, false, peerId, 611, PRIVATE_MESSAGE_EVENT, {
                time: 1700010100,
                post_type: 'message',
                message_type: 'private',
                sub_type: 'friend',
                user_id: peerId,
                message_id: formAId,
                message_seq: 611,
                message: [{ type: 'text', data: { text: 'storeEvent-first form A' } }],
            });
            await expect(
                messages.storeEvent(formAId, false, peerId, 9611, PRIVATE_NT_MESSAGE_EVENT, {
                    time: 1700010102,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: peerId,
                    message_id: formAId,
                    message_seq: 611,
                    message: [{ type: 'text', data: { text: 'nt upgraded form A' } }],
                }),
            ).resolves.toBe(true);
            expect(await messages.findMeta(formAId)).toMatchObject({
                sequence: 9611,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 611,
            });

            // Zero-timestamp non-NT write must NOT cross-match or overwrite an older NT row.
            const oldNtPeer = 20028;
            const oldNtId = hashMessageIdInt32(100, oldNtPeer, PRIVATE_NT_MESSAGE_EVENT);
            const zeroTsNonNtBase = hashMessageIdInt32(1, oldNtPeer, PRIVATE_SENT_MESSAGE_EVENT);
            await messages.storeMetaResolved(oldNtId, {
                isGroup: false,
                targetId: oldNtPeer,
                sequence: 100,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 1,
                privateDirection: 'outgoing',
                random: 10,
                timestamp: 1600000000,
            });
            await messages.storeEventResolved(
                oldNtId,
                false,
                oldNtPeer,
                1,
                PRIVATE_SENT_MESSAGE_EVENT,
                {
                    time: 1600000000,
                    post_type: 'message_sent',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: 10001,
                    target_id: oldNtPeer,
                    message_id: oldNtId,
                    message_seq: 1,
                    message: [{ type: 'text', data: { text: 'yesterday nt message' } }],
                },
            );
            const zeroTsResolved = await messages.storeMetaResolved(zeroTsNonNtBase, {
                isGroup: false,
                targetId: oldNtPeer,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_SENT_MESSAGE_EVENT,
                clientSequence: 1,
                privateDirection: 'outgoing',
                random: 11,
                timestamp: 0,
            });
            expect(zeroTsResolved).toBe(zeroTsNonNtBase);
            expect(zeroTsResolved).not.toBe(oldNtId);
            expect((await messages.findEvent(oldNtId))?.message).toEqual([
                { type: 'text', data: { text: 'yesterday nt message' } },
            ]);

            // Non-authoritative friend row (seq=clientSeq=620, sequenceAuthoritative=false,
            // clientSequence=620) upgrades in place when authoritative NT metadata arrives.
            const nonAuthPeer = 20029;
            const nonAuthId = hashMessageIdInt32(620, nonAuthPeer, PRIVATE_MESSAGE_EVENT);
            const nonAuthNtBase = hashMessageIdInt32(9620, nonAuthPeer, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(nonAuthId, {
                isGroup: false,
                targetId: nonAuthPeer,
                sequence: 620,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 620,
                privateDirection: 'incoming',
                random: 20,
                timestamp: 1700010200,
            });
            const upgradedNonAuthId = await messages.storeMetaResolved(nonAuthNtBase, {
                isGroup: false,
                targetId: nonAuthPeer,
                sequence: 9620,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 620,
                privateDirection: 'incoming',
                random: 20,
                timestamp: 1700010205,
            });
            expect(upgradedNonAuthId).toBe(nonAuthId);
            expect(await messages.findMeta(nonAuthNtBase)).toBeNull();
            expect(await messages.findMeta(nonAuthId)).toMatchObject({
                sequence: 9620,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 620,
            });

            // storeHistoryEvent normalizes missing meta.clientSequence and meta.timestamp from the
            // event payload before both recall checks and storeMetaResolvedLocked.
            const histPeer = 20030;
            await messages.recordPrivateRecall(histPeer, 630, false, 1700010300);
            const newerHistId = hashMessageIdInt32(9630, histPeer, PRIVATE_NT_MESSAGE_EVENT);
            const newerStored = await messages.storeHistoryEvent(
                newerHistId,
                false,
                histPeer,
                9630,
                PRIVATE_NT_MESSAGE_EVENT,
                {
                    time: 1700020000,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: histPeer,
                    message_id: newerHistId,
                    message_seq: 630,
                    message: [
                        { type: 'text', data: { text: 'newer reused clientSeq after recall' } },
                    ],
                },
                {
                    sequenceAuthoritative: true,
                    meta: {
                        isGroup: false,
                        targetId: histPeer,
                        sequence: 9630,
                        sequenceAuthoritative: true,
                        eventName: PRIVATE_NT_MESSAGE_EVENT,
                        clientSequence: 0,
                        privateDirection: 'incoming',
                        random: 30,
                        timestamp: 0,
                    },
                },
            );
            expect(newerStored).toBe(true);
            expect(await messages.findMeta(newerHistId)).toMatchObject({
                sequence: 9630,
                clientSequence: 630,
                timestamp: 1700020000,
            });

            // storeHistoryEvent with meta.clientSequence=0 & event.message_seq=631 also upgrades
            // an existing non-NT row in place instead of creating a duplicate NT row.
            const histNonNtId = hashMessageIdInt32(631, histPeer, PRIVATE_MESSAGE_EVENT);
            const histNtBase = hashMessageIdInt32(9631, histPeer, PRIVATE_NT_MESSAGE_EVENT);
            await messages.storeMetaResolved(histNonNtId, {
                isGroup: false,
                targetId: histPeer,
                sequence: 0,
                sequenceAuthoritative: false,
                eventName: PRIVATE_MESSAGE_EVENT,
                clientSequence: 631,
                privateDirection: 'incoming',
                random: 31,
                timestamp: 1700020100,
            });
            const upgradedHist = await messages.storeHistoryEvent(
                histNtBase,
                false,
                histPeer,
                9631,
                PRIVATE_NT_MESSAGE_EVENT,
                {
                    time: 1700020105,
                    post_type: 'message',
                    message_type: 'private',
                    sub_type: 'friend',
                    user_id: histPeer,
                    message_id: histNtBase,
                    message_seq: 631,
                    message: [{ type: 'text', data: { text: 'nt history upgrades non-nt row' } }],
                },
                {
                    sequenceAuthoritative: true,
                    meta: {
                        isGroup: false,
                        targetId: histPeer,
                        sequence: 9631,
                        sequenceAuthoritative: true,
                        eventName: PRIVATE_NT_MESSAGE_EVENT,
                        clientSequence: 0,
                        privateDirection: 'incoming',
                        random: 31,
                        timestamp: 0,
                    },
                },
            );
            expect(upgradedHist).toBe(true);
            expect(await messages.findMeta(histNtBase)).toBeNull();
            expect(await messages.findMeta(histNonNtId)).toMatchObject({
                sequence: 9631,
                sequenceAuthoritative: true,
                eventName: PRIVATE_NT_MESSAGE_EVENT,
                clientSequence: 631,
                timestamp: 1700020105,
            });
        } finally {
            await messages.close();
        }
    });
});
