import { afterEach, describe, expect, it, vi } from 'vitest';
import type { SendMessageRequest, SendMessageResponse } from '@snowluma/proto-defs/action';
import type { PushMsg } from '@snowluma/proto-defs/message';
import type { OidbBase } from '@snowluma/proto-defs/oidb';
import type { OidbOfflineFileFinalizeResp } from '@snowluma/proto-defs/oidb-actions/media';
import { DATALINE_UIN_PHONE } from '@snowluma/protocol/dataline/device-contacts';
import { BridgeEventBus } from '@snowluma/protocol/event-bus';
import type { FriendMessage, GroupMessage } from '@snowluma/protocol/events';
import { IdentityService } from '@snowluma/protocol/identity-service';
import { MSG_PUSH_CMD } from '@snowluma/protocol/msg-push';
import { protobuf_decode, protobuf_encode } from '@snowluma/proton';
import { registerEventPipeline } from '@snowluma/onebot/event-pipeline';
import type { OneBotInstanceContext } from '@snowluma/onebot/instance-context';
import { GROUP_MESSAGE_EVENT, hashMessageIdInt32 } from '@snowluma/onebot/message-id';
import { MessageStore } from '@snowluma/onebot/message-store';
import { Bridge } from '../../src/bridge/bridge';
import type { BridgeContext } from '../../src/bridge/bridge-context';
import { MessageApi } from '../../src/bridge/apis/message';
import {
    DEFAULT_ECHO_CONFIRM_TIMEOUT_MS,
    MAX_ECHO_CONFIRM_TIMEOUT_MS,
    SendEchoTracker,
} from '../../src/bridge/apis/send-echo-confirm';
import { mockBridge } from './_helpers';

const TEST_SELF_UIN = 10000001;
const TEST_REPLY_SENDER_UIN = 10000002;
const TEST_GROUP_ID = 20000001;
const TEST_GROUP_NAME = 'test-group';
const TEST_BASE_TIME = 1_700_000_100;

const openBridges: Bridge[] = [];

afterEach(async () => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    await Promise.all(openBridges.splice(0).map((bridge) => bridge.dispose()));
});

function encodeResponse(response: SendMessageResponse) {
    return {
        success: true,
        gotResponse: true,
        errorCode: 0,
        errorMessage: '',
        responseData: Buffer.from(protobuf_encode<SendMessageResponse>(response)),
    };
}

function sender(responseHex: string) {
    const ctx = {
        ...mockBridge(),
        nextMessageRandom: () => 1234,
        sendRawPacket: vi.fn(async () => ({
            success: true,
            gotResponse: true,
            errorCode: 0,
            errorMessage: '',
            responseData: Buffer.from(responseHex, 'hex'),
        })),
    };
    return { api: new MessageApi(ctx as unknown as BridgeContext), send: ctx.sendRawPacket };
}

function makeGroupEcho(overrides: Partial<GroupMessage> = {}): GroupMessage {
    return {
        kind: 'group_message',
        time: TEST_BASE_TIME,
        selfUin: TEST_SELF_UIN,
        groupId: TEST_GROUP_ID,
        groupName: TEST_GROUP_NAME,
        senderUin: TEST_SELF_UIN,
        senderNick: 'Bot',
        senderCard: '',
        senderRole: 'member',
        msgSeq: 501,
        msgId: 1234,
        elements: [{ type: 'text', text: 'hello' }],
        ...overrides,
    };
}

function makeFriendEcho(overrides: Partial<FriendMessage> = {}): FriendMessage {
    return {
        kind: 'friend_message',
        time: TEST_BASE_TIME + 10,
        selfUin: TEST_SELF_UIN,
        senderUin: TEST_SELF_UIN,
        peerUin: 20002,
        senderNick: 'Bot',
        msgSeq: 501,
        ntMsgSeq: 8801,
        clientSeq: 501,
        sequenceAuthoritative: true,
        msgId: 1234,
        elements: [{ type: 'text', text: 'hi' }],
        ...overrides,
    };
}

function createEchoHarness(options?: {
    selfUin?: string;
    randoms?: number[];
    clientSeqs?: number[];
    echoConfirmTimeoutMs?: number;
}) {
    const events = new BridgeEventBus();
    const randomQueue = [...(options?.randoms ?? [1234])];
    const clientSeqQueue = [...(options?.clientSeqs ?? [501])];
    let randomFallback = 9000;
    let clientSeqFallback = 800;

    const sendRawPacket = vi.fn();
    const ctx = {
        ...mockBridge({
            identity: { uin: options?.selfUin ?? String(TEST_SELF_UIN) } as never,
            events: events as never,
            sendRawPacket,
        }),
        nextMessageRandom: vi.fn(() => randomQueue.shift() ?? ++randomFallback),
        nextClientSequence: vi.fn(() => clientSeqQueue.shift() ?? ++clientSeqFallback),
    };
    const api = new MessageApi(ctx as unknown as BridgeContext, {
        echoConfirmTimeoutMs: options?.echoConfirmTimeoutMs,
    });
    return { api, ctx, events, sendRawPacket };
}

function makeGroupPushPacket(params: {
    selfUin: number;
    groupId: number;
    sequence: number;
    timestamp: number;
    random: number;
    text: string;
}) {
    return {
        pid: 1,
        uin: String(params.selfUin),
        serviceCmd: MSG_PUSH_CMD,
        seqId: 1,
        retCode: 0,
        fromClient: false,
        body: protobuf_encode<PushMsg>({
            message: {
                responseHead: {
                    fromUin: params.selfUin,
                    grp: {
                        groupUin: params.groupId,
                        groupName: TEST_GROUP_NAME,
                    },
                },
                contentHead: {
                    msgType: 82,
                    sequence: params.sequence,
                    timestamp: params.timestamp,
                    msgId: params.random,
                },
                body: {
                    richText: {
                        elems: [{ text: { str: params.text } }],
                    },
                },
            },
        }),
    };
}

function createOneBotTestContext(
    bridge: Bridge,
    messageStore: MessageStore,
    selfUin: number,
    emittedEvents: unknown[],
): OneBotInstanceContext {
    return {
        uin: String(selfUin),
        selfId: selfUin,
        bridge,
        messageStore,
        cacheMessageMeta: (messageId: number, meta: Parameters<MessageStore['storeMeta']>[1]) =>
            messageStore.storeMeta(messageId, meta),
        cacheMessageEvent: (
            messageId: number,
            isGroup: boolean,
            sessionId: number,
            sequence: number,
            eventName: string,
            event: Parameters<MessageStore['storeEvent']>[5],
            options?: Parameters<MessageStore['storeEvent']>[6],
        ) =>
            messageStore.storeEvent(
                messageId,
                isGroup,
                sessionId,
                sequence,
                eventName,
                event,
                options,
            ),
        converterCtx: {
            selfId: selfUin,
            imageUrlResolver: null,
            mediaUrlResolver: null,
            messageIdResolver: (
                _isGroup: boolean,
                sessionId: number,
                sequence: number,
                eventName: string,
            ) => hashMessageIdInt32(sequence, sessionId, eventName),
            mediaSegmentSink: null,
        },
        dispatchEvent: (event: unknown) => {
            emittedEvents.push(event);
        },
        tempSessions: { record: vi.fn() },
        reactionStore: { recordAdd: vi.fn(), recordRemove: vi.fn() },
    } as unknown as OneBotInstanceContext;
}

describe('group send receipts (#492)', () => {
    it('accepts the confirmed response from the issue log', async () => {
        const { api } = sender('080018abb3e8d506500058844a60abb3e8d506700078df0d');
        await expect(api.sendGroup(10001, [{ type: 'text', text: 'test' }])).resolves.toMatchObject(
            {
                sequence: 9476,
                messageId: 1234,
            },
        );
    });

    it.each([
        ['missing', '080018c9b3e8d506500060c9b3e8d5067000'],
        ['zero', '08005800'],
    ])('rejects a %s receipt without automatically resending', async (_name, response) => {
        const { api, send } = sender(response);
        await expect(api.sendGroup(10001, [{ type: 'text', text: 'test' }])).rejects.toThrow(
            'group message delivery was not confirmed',
        );
        expect(send).toHaveBeenCalledOnce();
    });

    it('preserves an explicit server rejection', async () => {
        const { api } = sender('0801');
        await expect(api.sendGroup(10001, [{ type: 'text', text: 'test' }])).rejects.toThrow(
            'send group message rejected: result=1',
        );
    });
});

describe('PbSendMsg result=241 self-echo confirmation', () => {
    it('confirms group send immediately when matching self-echo arrives before result=241', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({ randoms: [556677] });
        sendRawPacket.mockImplementationOnce(async () => {
            await events.emit(
                makeGroupEcho({
                    groupId: TEST_GROUP_ID,
                    msgSeq: 501,
                    msgId: 556677,
                    time: TEST_BASE_TIME,
                }),
            );
            return encodeResponse({ result: 241, errMsg: '' });
        });

        const receipt = await api.sendGroup(TEST_GROUP_ID, [
            { type: 'reply', replySeq: 500, replySenderUin: TEST_REPLY_SENDER_UIN },
            { type: 'text', text: 'reply payload' },
        ]);

        expect(receipt).toEqual({
            messageId: 556677,
            sequence: 501,
            clientSequence: 0,
            random: 556677,
            timestamp: TEST_BASE_TIME,
        });
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);
    });

    it('confirms group send when matching self-echo arrives shortly after result=241', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({ randoms: [778899] });
        sendRawPacket.mockResolvedValueOnce(encodeResponse({ result: 241, errMsg: '' }));

        const sendPromise = api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'after 241' }]);
        await vi.advanceTimersByTimeAsync(120);
        await events.emit(
            makeGroupEcho({
                groupId: TEST_GROUP_ID,
                msgSeq: 502,
                msgId: 778899,
                time: TEST_BASE_TIME + 1,
            }),
        );

        await expect(sendPromise).resolves.toEqual({
            messageId: 778899,
            sequence: 502,
            clientSequence: 0,
            random: 778899,
            timestamp: TEST_BASE_TIME + 1,
        });
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);
    });

    it('stays fail-closed when result=241 receives no matching self-echo before timeout', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({ randoms: [334455] });
        sendRawPacket.mockResolvedValueOnce(encodeResponse({ result: 241, errMsg: '' }));

        const settled = api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'real failure' }]).then(
            () => null,
            (error: unknown) => error,
        );

        // Emit mismatched echoes that must all be ignored.
        await Promise.resolve();
        await events.emit(makeGroupEcho({ groupId: 999999, msgId: 334455, msgSeq: 100 }));
        await events.emit(makeGroupEcho({ senderUin: 20002, msgId: 334455, msgSeq: 101 }));
        await events.emit(makeGroupEcho({ selfUin: 99999, senderUin: 99999, msgId: 334455 }));
        await events.emit(makeGroupEcho({ msgId: 999999, msgSeq: 102 }));
        await events.emit(makeGroupEcho({ msgId: 334455, msgSeq: 0 }));

        await vi.advanceTimersByTimeAsync(DEFAULT_ECHO_CONFIRM_TIMEOUT_MS);
        const error = await settled;

        expect(error).toBeInstanceOf(Error);
        expect((error as Error).message).toBe('send group message rejected: result=241 err=');
        expect(sendRawPacket).toHaveBeenCalledOnce();
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);
    });

    it('rejects immediately without waiting when result=241 carries an explicit errMsg or serverResult.message', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({ randoms: [1111, 2222] });

        // Even if an echo were emitted, non-empty errMsg must fail immediately.
        sendRawPacket.mockImplementationOnce(async () => {
            await events.emit(makeGroupEcho({ msgId: 1111, msgSeq: 501 }));
            return encodeResponse({ result: 241, errMsg: 'message blocked' });
        });
        await expect(
            api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'blocked' }]),
        ).rejects.toThrow('send group message rejected: result=241 err=message blocked');
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);

        sendRawPacket.mockResolvedValueOnce(
            encodeResponse({
                result: 241,
                errMsg: '',
                serverResult: { code: 241, message: 'risk control blocked' },
            }),
        );
        await expect(
            api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'server blocked' }]),
        ).rejects.toThrow('send group message rejected: result=241 err=risk control blocked');
        expect(vi.getTimerCount()).toBe(0);
    });

    it('rejects non-241 error codes immediately even when an echo arrives', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({ randoms: [4444] });
        sendRawPacket.mockImplementationOnce(async () => {
            await events.emit(makeGroupEcho({ msgId: 4444, msgSeq: 601 }));
            return encodeResponse({ result: 120, errMsg: '' });
        });

        await expect(
            api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'muted' }]),
        ).rejects.toThrow('send group message rejected: result=120 err=');
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);
    });

    it('isolates concurrent group sends strictly by random without cross-confirmation', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({
            randoms: [10101, 20202, 30303, 40404],
        });
        sendRawPacket.mockResolvedValue(encodeResponse({ result: 241, errMsg: '' }));

        // Case 1: Both echoes arrive out of order (second before first).
        const sendA = api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'msg A' }]);
        const sendB = api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'msg B' }]);
        await vi.advanceTimersByTimeAsync(50);
        await events.emit(makeGroupEcho({ msgId: 20202, msgSeq: 7002, time: TEST_BASE_TIME + 12 }));
        await events.emit(makeGroupEcho({ msgId: 10101, msgSeq: 7001, time: TEST_BASE_TIME + 11 }));

        const [receiptA, receiptB] = await Promise.all([sendA, sendB]);
        expect(receiptA).toMatchObject({
            sequence: 7001,
            random: 10101,
            timestamp: TEST_BASE_TIME + 11,
        });
        expect(receiptB).toMatchObject({
            sequence: 7002,
            random: 20202,
            timestamp: TEST_BASE_TIME + 12,
        });

        // Case 2: Only one of two concurrent sends receives an echo; the other must fail.
        const sendC = api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'msg C fails' }]).then(
            (value) => ({ ok: true as const, value }),
            (error: unknown) => ({ ok: false as const, error }),
        );
        const sendD = api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'msg D succeeds' }]);
        await vi.advanceTimersByTimeAsync(50);
        await events.emit(makeGroupEcho({ msgId: 40404, msgSeq: 7004, time: TEST_BASE_TIME + 14 }));

        await expect(sendD).resolves.toMatchObject({ sequence: 7004, random: 40404 });
        await vi.advanceTimersByTimeAsync(DEFAULT_ECHO_CONFIRM_TIMEOUT_MS);
        const outcomeC = await sendC;
        expect(outcomeC.ok).toBe(false);
        expect((outcomeC as { ok: false; error: Error }).error.message).toBe(
            'send group message rejected: result=241 err=',
        );
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);
    });

    it('never lets a result=241 send steal an echo already confirmed by a result=0 send', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({ randoms: [6666, 6666] });

        let releaseSecond!: () => void;
        sendRawPacket
            .mockImplementationOnce(async () => {
                await events.emit(makeGroupEcho({ msgId: 6666, msgSeq: 8001 }));
                return encodeResponse({
                    result: 0,
                    groupSequence: 8001,
                    timestamp1: TEST_BASE_TIME + 20,
                });
            })
            .mockImplementationOnce(async () => {
                await new Promise<void>((resolve) => {
                    releaseSecond = resolve;
                });
                return encodeResponse({ result: 241, errMsg: '' });
            });

        const first = api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'first ok' }]);
        const second = api
            .sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'second really failed' }])
            .then(
                () => null,
                (error: unknown) => error,
            );

        await expect(first).resolves.toMatchObject({ sequence: 8001, random: 6666 });
        releaseSecond();
        await vi.advanceTimersByTimeAsync(DEFAULT_ECHO_CONFIRM_TIMEOUT_MS);
        const secondError = await second;
        expect(secondError).toBeInstanceOf(Error);
        expect((secondError as Error).message).toBe('send group message rejected: result=241 err=');
        expect(vi.getTimerCount()).toBe(0);
    });

    it('leaves zero timers and unsubscribes immediately on normal result=0 sends', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({ randoms: [8181] });
        sendRawPacket.mockResolvedValueOnce(
            encodeResponse({ result: 0, groupSequence: 9100, timestamp1: TEST_BASE_TIME + 30 }),
        );

        await expect(
            api.sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'normal happy path' }]),
        ).resolves.toEqual({
            messageId: 8181,
            sequence: 9100,
            clientSequence: 0,
            random: 8181,
            timestamp: TEST_BASE_TIME + 30,
        });
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);
    });

    it('cancels pending result=241 confirmation timers cleanly on Bridge.dispose()', async () => {
        vi.useFakeTimers();
        const bridge = new Bridge(IdentityService.memory(String(TEST_SELF_UIN)));
        openBridges.push(bridge);
        vi.spyOn(bridge, 'sendRawPacket').mockResolvedValueOnce(
            encodeResponse({ result: 241, errMsg: '' }),
        );

        const settled = bridge.apis.message
            .sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'in flight during shutdown' }])
            .then(
                () => null,
                (error: unknown) => error,
            );
        await vi.advanceTimersByTimeAsync(1);
        expect(vi.getTimerCount()).toBe(1);

        await bridge.dispose();
        expect(vi.getTimerCount()).toBe(0);
        const error = await settled;
        expect(error).toBeInstanceOf(Error);
        expect((error as Error).message).toBe('send group message rejected: result=241 err=');
    });

    it('creates zero timers when Bridge.dispose() occurs before sendRawPacket returns result=241', async () => {
        vi.useFakeTimers();
        const bridge = new Bridge(IdentityService.memory(String(TEST_SELF_UIN)));
        openBridges.push(bridge);
        let releaseSend!: () => void;
        vi.spyOn(bridge, 'sendRawPacket').mockImplementationOnce(async () => {
            await new Promise<void>((resolve) => {
                releaseSend = resolve;
            });
            return encodeResponse({ result: 241, errMsg: '' });
        });

        const settled = bridge.apis.message
            .sendGroup(TEST_GROUP_ID, [{ type: 'text', text: 'disposed mid-flight' }])
            .then(
                () => null,
                (error: unknown) => error,
            );
        await vi.advanceTimersByTimeAsync(1);
        await bridge.dispose();
        releaseSend();
        await vi.advanceTimersByTimeAsync(1);

        expect(vi.getTimerCount()).toBe(0);
        const error = await settled;
        expect(error).toBeInstanceOf(Error);
        expect((error as Error).message).toBe('send group message rejected: result=241 err=');
    });

    it('correlates a real MsgPush wire echo arriving before result=241 and matches canonical OneBot message_id', async () => {
        const bridge = new Bridge(IdentityService.memory(String(TEST_SELF_UIN)));
        openBridges.push(bridge);
        const messageStore = new MessageStore(':memory:');
        await messageStore.initialization;
        const emittedOneBotEvents: unknown[] = [];
        const oneBotCtx = createOneBotTestContext(
            bridge,
            messageStore,
            TEST_SELF_UIN,
            emittedOneBotEvents,
        );
        const pipeline = registerEventPipeline(oneBotCtx);
        let pipelineStopped = false;
        const echoSequence = 501;
        const echoTime = TEST_BASE_TIME;
        let sentRandom = 0;

        try {
            vi.spyOn(bridge, 'sendRawPacket').mockImplementationOnce(async (_cmd, body) => {
                const decodedReq = protobuf_decode<SendMessageRequest>(body);
                sentRandom = decodedReq.random ?? 0;
                expect(sentRandom).toBeGreaterThan(0);

                await bridge.onPacket(
                    makeGroupPushPacket({
                        selfUin: TEST_SELF_UIN,
                        groupId: TEST_GROUP_ID,
                        sequence: echoSequence,
                        timestamp: echoTime,
                        random: sentRandom,
                        text: 'echoed payload',
                    }),
                );
                return encodeResponse({ result: 241, errMsg: '' });
            });

            const receipt = await bridge.apis.message.sendGroup(TEST_GROUP_ID, [
                { type: 'reply', replySeq: 500, replySenderUin: TEST_REPLY_SENDER_UIN },
                { type: 'text', text: 'echoed payload' },
            ]);

            expect(receipt).toEqual({
                messageId: sentRandom & 0x7fffffff,
                sequence: echoSequence,
                clientSequence: 0,
                random: sentRandom,
                timestamp: echoTime,
            });

            pipeline.stop();
            pipelineStopped = true;
            await pipeline.drain();

            const canonicalOneBotId = hashMessageIdInt32(
                receipt.sequence,
                TEST_GROUP_ID,
                GROUP_MESSAGE_EVENT,
            );
            expect(canonicalOneBotId).toBe(
                hashMessageIdInt32(echoSequence, TEST_GROUP_ID, GROUP_MESSAGE_EVENT),
            );
            expect(await messageStore.findMeta(canonicalOneBotId)).toMatchObject({
                isGroup: true,
                targetId: TEST_GROUP_ID,
                sequence: echoSequence,
                random: sentRandom & 0x7fffffff,
                timestamp: echoTime,
            });
            expect(emittedOneBotEvents).toHaveLength(1);
            expect(emittedOneBotEvents[0]).toMatchObject({
                post_type: 'message_sent',
                message_type: 'group',
                group_id: TEST_GROUP_ID,
                message_id: canonicalOneBotId,
                message_seq: echoSequence,
            });
        } finally {
            if (!pipelineStopped) {
                pipeline.stop();
                await pipeline.drain();
            }

            await messageStore.close();
        }
    });

    it('correlates a real MsgPush wire echo arriving after result=241', async () => {
        const bridge = new Bridge(IdentityService.memory(String(TEST_SELF_UIN)));
        openBridges.push(bridge);
        const messageStore = new MessageStore(':memory:');
        await messageStore.initialization;
        const emittedOneBotEvents: unknown[] = [];
        const oneBotCtx = createOneBotTestContext(
            bridge,
            messageStore,
            TEST_SELF_UIN,
            emittedOneBotEvents,
        );
        const pipeline = registerEventPipeline(oneBotCtx);
        let pipelineStopped = false;
        const echoSequence = 505;
        const echoTime = TEST_BASE_TIME + 5;
        let sentRandom = 0;

        try {
            vi.spyOn(bridge, 'sendRawPacket').mockImplementationOnce(async (_cmd, body) => {
                const decodedReq = protobuf_decode<SendMessageRequest>(body);
                sentRandom = decodedReq.random ?? 0;
                expect(sentRandom).toBeGreaterThan(0);
                return encodeResponse({ result: 241, errMsg: '' });
            });

            const sendPromise = bridge.apis.message.sendGroup(TEST_GROUP_ID, [
                { type: 'text', text: 'late wire echo' },
            ]);
            await vi.waitFor(() => {
                expect(sentRandom).toBeGreaterThan(0);
            });

            await bridge.onPacket(
                makeGroupPushPacket({
                    selfUin: TEST_SELF_UIN,
                    groupId: TEST_GROUP_ID,
                    sequence: echoSequence,
                    timestamp: echoTime,
                    random: sentRandom,
                    text: 'late wire echo',
                }),
            );

            const receipt = await sendPromise;
            expect(receipt).toEqual({
                messageId: sentRandom & 0x7fffffff,
                sequence: echoSequence,
                clientSequence: 0,
                random: sentRandom,
                timestamp: echoTime,
            });

            pipeline.stop();
            pipelineStopped = true;
            await pipeline.drain();

            const canonicalOneBotId = hashMessageIdInt32(
                receipt.sequence,
                TEST_GROUP_ID,
                GROUP_MESSAGE_EVENT,
            );
            expect(emittedOneBotEvents).toHaveLength(1);
            expect(emittedOneBotEvents[0]).toMatchObject({
                post_type: 'message_sent',
                message_type: 'group',
                group_id: TEST_GROUP_ID,
                message_id: canonicalOneBotId,
                message_seq: echoSequence,
            });
        } finally {
            if (!pipelineStopped) {
                pipeline.stop();
                await pipeline.drain();
            }

            await messageStore.close();
        }
    });

    it('guards PendingEchoConfirmation.wait() against re-entry, non-positive timeouts, timeout overflow, and invalid selfUin', async () => {
        vi.useFakeTimers();
        const events = new BridgeEventBus();
        const tracker = new SendEchoTracker(1_000);

        // 1. Re-entrant wait() shares the same Promise and single timer without leaking.
        const pending = tracker.trackGroupEcho(events, {
            groupId: TEST_GROUP_ID,
            selfUin: String(TEST_SELF_UIN),
            random: 7171,
        });
        const firstWait = pending.wait(500);
        const secondWait = pending.wait(100);
        expect(secondWait).toBe(firstWait);
        expect(vi.getTimerCount()).toBe(1);

        await events.emit(makeGroupEcho({ msgId: 7171, msgSeq: 901, time: TEST_BASE_TIME + 40 }));
        const [r1, r2] = await Promise.all([firstWait, secondWait]);
        expect(r1).toEqual({ sequence: 901, timestamp: TEST_BASE_TIME + 40 });
        expect(r2).toEqual(r1);
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);

        // 2. Non-positive timeout returns buffered hits immediately and null on miss with zero timers.
        const bufferedOnly = tracker.trackGroupEcho(events, {
            groupId: TEST_GROUP_ID,
            selfUin: String(TEST_SELF_UIN),
            random: 7172,
        });
        await events.emit(makeGroupEcho({ msgId: 7172, msgSeq: 902, time: TEST_BASE_TIME + 41 }));
        await expect(bufferedOnly.wait(0)).resolves.toEqual({
            sequence: 902,
            timestamp: TEST_BASE_TIME + 41,
        });
        expect(vi.getTimerCount()).toBe(0);

        const immediateMiss = tracker.trackGroupEcho(events, {
            groupId: TEST_GROUP_ID,
            selfUin: String(TEST_SELF_UIN),
            random: 7173,
        });
        await expect(immediateMiss.wait(0)).resolves.toBeNull();
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('group_message')).toBe(false);

        // 3. Oversized timeoutMs is clamped to 32-bit setTimeout ceiling instead of overflowing to 1ms.
        const clamped = tracker.trackGroupEcho(events, {
            groupId: TEST_GROUP_ID,
            selfUin: String(TEST_SELF_UIN),
            random: 7174,
        });
        const clampedWait = clamped.wait(MAX_ECHO_CONFIRM_TIMEOUT_MS + 10_000);
        await vi.advanceTimersByTimeAsync(50);
        expect(vi.getTimerCount()).toBe(1);
        await events.emit(makeGroupEcho({ msgId: 7174, msgSeq: 904, time: TEST_BASE_TIME + 42 }));
        await expect(clampedWait).resolves.toEqual({
            sequence: 904,
            timestamp: TEST_BASE_TIME + 42,
        });
        expect(vi.getTimerCount()).toBe(0);

        // 4. Invalid or missing selfUin fails closed without subscribing on either group or private paths.
        for (const badUin of [undefined, '', '0', '-5', '10001abc', ' 10001x ']) {
            const groupHandle = tracker.trackGroupEcho(events, {
                groupId: TEST_GROUP_ID,
                selfUin: badUin,
                random: 7175,
            });
            const privateHandle = tracker.trackPrivateEcho(events, {
                peerUin: 20002,
                selfUin: badUin,
                clientSequence: 100,
                random: 7176,
            });
            expect(events.has('group_message')).toBe(false);
            expect(events.has('friend_message')).toBe(false);
            await expect(groupHandle.wait()).resolves.toBeNull();
            await expect(privateHandle.wait()).resolves.toBeNull();
        }
    });

    it('supports consistent self-echo confirmation on sendPrivate, sendC2cFile, and dataline, while keeping temp sends fail-closed', async () => {
        vi.useFakeTimers();
        const { api, events, sendRawPacket } = createEchoHarness({
            randoms: [5101, 5102, 5103, 5104, 5105, 5106],
            clientSeqs: [601, 602, 603, 604, 605, 606],
        });

        // 1. sendPrivate confirms when matching friend_message echo arrives after result=241.
        sendRawPacket.mockResolvedValueOnce(encodeResponse({ result: 241, errMsg: '' }));
        const privateSend = api.sendPrivate(20002, [{ type: 'text', text: 'hello friend' }]);
        await vi.advanceTimersByTimeAsync(60);
        // Mismatched echoes must be ignored (wrong clientSeq, non-authoritative ntMsgSeq=0, wrong peer).
        await events.emit(makeFriendEcho({ peerUin: 20002, clientSeq: 999, msgId: 5101 }));
        await events.emit(
            makeFriendEcho({
                peerUin: 20002,
                clientSeq: 601,
                msgId: 5101,
                ntMsgSeq: 0,
                sequenceAuthoritative: false,
            }),
        );
        await events.emit(makeFriendEcho({ peerUin: 29999, clientSeq: 601, msgId: 5101 }));
        // Exact match confirms delivery.
        await events.emit(
            makeFriendEcho({
                peerUin: 20002,
                clientSeq: 601,
                msgId: 5101,
                ntMsgSeq: 8801,
                time: TEST_BASE_TIME + 51,
            }),
        );
        await expect(privateSend).resolves.toEqual({
            messageId: 5101,
            sequence: 8801,
            clientSequence: 601,
            random: 5101,
            timestamp: TEST_BASE_TIME + 51,
        });

        // 2. sendPrivate fails closed when result=241 has non-empty errMsg.
        sendRawPacket.mockResolvedValueOnce(encodeResponse({ result: 241, errMsg: 'denied' }));
        await expect(api.sendPrivate(20002, [{ type: 'text', text: 'denied' }])).rejects.toThrow(
            'send private message rejected: result=241 err=denied',
        );

        // 3. sendC2cFile confirms when matching friend_message echo arrives before result=241.
        sendRawPacket
            .mockResolvedValueOnce({
                success: true,
                gotResponse: true,
                errorCode: 0,
                errorMessage: '',
                responseData: Buffer.from(
                    protobuf_encode<OidbBase<OidbOfflineFileFinalizeResp>>({ body: {} }),
                ),
            })
            .mockImplementationOnce(async () => {
                await events.emit(
                    makeFriendEcho({
                        peerUin: 20003,
                        clientSeq: 603,
                        msgId: 5103,
                        ntMsgSeq: 8803,
                        time: TEST_BASE_TIME + 53,
                    }),
                );
                return encodeResponse({ result: 241, errMsg: '' });
            });
        await expect(
            api.sendC2cFile(20003, 'u_peer_20003', {
                fileId: 'file-uuid-1',
                fileName: 'report.pdf',
                fileSize: 2048,
                fileMd5: new Uint8Array([1, 2, 3, 4]),
            }),
        ).resolves.toEqual({
            messageId: 5103,
            sequence: 8803,
            clientSequence: 603,
            random: 5103,
            timestamp: TEST_BASE_TIME + 53,
        });

        // 4. Dataline send confirms when matching device friend_message echo arrives.
        sendRawPacket.mockImplementationOnce(async () => {
            await events.emit(
                makeFriendEcho({
                    peerUin: DATALINE_UIN_PHONE,
                    clientSeq: 604,
                    msgId: 5104,
                    ntMsgSeq: 8804,
                    time: TEST_BASE_TIME + 54,
                }),
            );
            return encodeResponse({ result: 241, errMsg: '' });
        });
        await expect(
            api.sendPrivate(DATALINE_UIN_PHONE, [{ type: 'text', text: 'to phone' }]),
        ).resolves.toEqual({
            messageId: 5104,
            sequence: 8804,
            clientSequence: 604,
            random: 5104,
            timestamp: TEST_BASE_TIME + 54,
        });

        // 5. sendGroupTempMessage stays strictly fail-closed on result=241 and surfaces serverResult.message.
        sendRawPacket.mockResolvedValueOnce(encodeResponse({ result: 241, errMsg: '' }));
        await expect(
            api.sendGroupTempMessage(20005, TEST_GROUP_ID, [{ type: 'text', text: 'temp' }]),
        ).rejects.toThrow('send temp message rejected: result=241 err=');

        sendRawPacket.mockResolvedValueOnce(
            encodeResponse({
                result: 241,
                errMsg: '',
                serverResult: { code: 241, message: 'temp session closed' },
            }),
        );
        await expect(
            api.sendGroupTempMessage(20005, TEST_GROUP_ID, [{ type: 'text', text: 'temp 2' }]),
        ).rejects.toThrow('send temp message rejected: result=241 err=temp session closed');
        expect(vi.getTimerCount()).toBe(0);
        expect(events.has('friend_message')).toBe(false);
    });
});
