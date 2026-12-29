import type { SendMessageResponse } from '@snowluma/proto-defs/action';
import type { BridgeEventBus } from '@snowluma/protocol/event-bus';
import type { FriendMessage, GroupMessage } from '@snowluma/protocol/events';

/**
 * QQ-NT `MessageSvc.PbSendMsg` can return `result=241` with an empty error
 * message even after the server has accepted and broadcast the message (most
 * commonly on group replies carrying large images). Confirm delivery strictly
 * from our own matching `MsgPush` self-echo and remain fail-closed whenever no
 * matching echo arrives.
 */
export const AMBIGUOUS_SEND_RESULT_CODE = 241;
export const DEFAULT_ECHO_CONFIRM_TIMEOUT_MS = 1_500;
export const MAX_ECHO_CONFIRM_TIMEOUT_MS = 2_147_483_647;
const CLAIMED_ECHO_KEY_LIMIT = 256;
const BUFFERED_ECHO_LIMIT = 8;

export interface SelfEchoReceipt {
    readonly sequence: number;
    readonly timestamp: number;
}

interface MatchedEcho {
    readonly key: string;
    readonly receipt: SelfEchoReceipt;
}

export function normalizeSendRandom(random: number): number {
    return Number.isInteger(random) ? random & 0x7fffffff : 0;
}

export function groupEchoKey(groupId: number, sequence: number, normalizedRandom: number): string {
    return `group:${groupId}:${sequence}:${normalizedRandom}`;
}

export function privateEchoKey(
    peerUin: number,
    sequence: number,
    clientSequence: number,
    normalizedRandom: number,
): string {
    return `private:${peerUin}:${sequence}:${clientSequence}:${normalizedRandom}`;
}

export function sendRejectionDetail(response: SendMessageResponse): string {
    if (response.errMsg && response.errMsg.trim().length > 0) {
        return response.errMsg;
    }

    if (response.serverResult?.message && response.serverResult.message.trim().length > 0) {
        return response.serverResult.message;
    }

    return response.errMsg ?? '';
}

export function canConfirmSendRejectionBySelfEcho(response: SendMessageResponse): boolean {
    if (response.result !== AMBIGUOUS_SEND_RESULT_CODE) {
        return false;
    }

    if ((response.errMsg ?? '').trim().length > 0) {
        return false;
    }

    if ((response.serverResult?.message ?? '').trim().length > 0) {
        return false;
    }

    return true;
}

function parsePositiveUin(raw: string | undefined): number {
    const trimmed = raw?.trim();

    if (!trimmed || !/^[1-9]\d*$/.test(trimmed)) {
        return 0;
    }

    const parsed = Number(trimmed);
    return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : 0;
}

function isSelfSender(senderUin: number, eventSelfUin: number, expectedSelfUin: number): boolean {
    return expectedSelfUin > 0 && eventSelfUin === expectedSelfUin && senderUin === expectedSelfUin;
}

export class PendingEchoConfirmation {
    private cleanedUp: boolean;
    private readonly buffered: MatchedEcho[] = [];
    private waitPromise: Promise<SelfEchoReceipt | null> | null = null;
    private waitingResolve: ((receipt: SelfEchoReceipt | null) => void) | null = null;
    private timer: ReturnType<typeof setTimeout> | null = null;
    private unsubscribe: (() => void) | null = null;

    constructor(
        private readonly tracker: SendEchoTracker,
        private readonly defaultTimeoutMs: number,
        subscribe?: (onMatch: (matched: MatchedEcho) => void) => () => void,
    ) {
        if (!subscribe) {
            this.cleanedUp = true;
            return;
        }

        this.cleanedUp = false;
        this.unsubscribe = subscribe((matched) => this.handleMatched(matched));
        this.tracker.register(this);
    }

    private handleMatched(matched: MatchedEcho): void {
        if (this.cleanedUp || this.tracker.isDisposed || this.tracker.isClaimed(matched.key)) {
            return;
        }

        if (this.waitingResolve !== null) {
            this.tracker.markConfirmed(matched.key);
            const resolve = this.waitingResolve;
            this.waitingResolve = null;
            this.cleanup();
            resolve(matched.receipt);
            return;
        }

        if (this.buffered.length < BUFFERED_ECHO_LIMIT) {
            this.buffered.push(matched);
        }
    }

    wait(timeoutMs = this.defaultTimeoutMs): Promise<SelfEchoReceipt | null> {
        if (this.waitPromise !== null) {
            return this.waitPromise;
        }

        if (this.cleanedUp || this.tracker.isDisposed) {
            return Promise.resolve(null);
        }

        const hit = this.buffered.find((candidate) => !this.tracker.isClaimed(candidate.key));

        if (hit) {
            this.tracker.markConfirmed(hit.key);
            this.cleanup();
            this.waitPromise = Promise.resolve(hit.receipt);
            return this.waitPromise;
        }

        if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
            this.cleanup();
            this.waitPromise = Promise.resolve(null);
            return this.waitPromise;
        }

        const boundedTimeoutMs = Math.min(timeoutMs, MAX_ECHO_CONFIRM_TIMEOUT_MS);
        this.waitPromise = new Promise<SelfEchoReceipt | null>((resolve) => {
            this.waitingResolve = resolve;
            this.timer = setTimeout(() => {
                const finish = this.waitingResolve;
                this.waitingResolve = null;
                this.cleanup();
                finish?.(null);
            }, boundedTimeoutMs);
            this.timer.unref?.();
        });
        return this.waitPromise;
    }

    cleanup(): void {
        if (this.cleanedUp) {
            return;
        }

        this.cleanedUp = true;
        this.buffered.length = 0;

        if (this.timer !== null) {
            clearTimeout(this.timer);
            this.timer = null;
        }

        const unsub = this.unsubscribe;
        this.unsubscribe = null;
        unsub?.();
        this.tracker.unregister(this);

        if (this.waitingResolve !== null) {
            const resolve = this.waitingResolve;
            this.waitingResolve = null;
            resolve(null);
        }
    }
}

export class SendEchoTracker {
    private disposed = false;
    private readonly claimedKeys = new Set<string>();
    private readonly activeConfirmations = new Set<PendingEchoConfirmation>();

    constructor(private readonly defaultTimeoutMs = DEFAULT_ECHO_CONFIRM_TIMEOUT_MS) {}

    get isDisposed(): boolean {
        return this.disposed;
    }

    isClaimed(key: string): boolean {
        return this.claimedKeys.has(key);
    }

    register(confirmation: PendingEchoConfirmation): void {
        this.activeConfirmations.add(confirmation);
    }

    unregister(confirmation: PendingEchoConfirmation): void {
        this.activeConfirmations.delete(confirmation);
    }

    dispose(): void {
        if (this.disposed) {
            return;
        }

        this.disposed = true;
        const active = [...this.activeConfirmations];
        this.activeConfirmations.clear();

        for (const confirmation of active) {
            confirmation.cleanup();
        }
    }

    markConfirmed(key: string): void {
        if (this.claimedKeys.has(key)) {
            return;
        }

        this.claimedKeys.add(key);

        if (this.claimedKeys.size > CLAIMED_ECHO_KEY_LIMIT) {
            const oldest = this.claimedKeys.values().next().value;

            if (oldest !== undefined) {
                this.claimedKeys.delete(oldest);
            }
        }
    }

    trackGroupEcho(
        events: BridgeEventBus | undefined,
        params: { groupId: number; selfUin: string | undefined; random: number },
    ): PendingEchoConfirmation {
        const expectedRandom = normalizeSendRandom(params.random);
        const expectedSelfUin = parsePositiveUin(params.selfUin);

        if (
            this.disposed ||
            expectedRandom <= 0 ||
            expectedSelfUin <= 0 ||
            !Number.isSafeInteger(params.groupId) ||
            params.groupId <= 0 ||
            typeof events?.on !== 'function'
        ) {
            return new PendingEchoConfirmation(this, this.defaultTimeoutMs);
        }

        return new PendingEchoConfirmation(this, this.defaultTimeoutMs, (onMatch) =>
            events.on('group_message', (event: GroupMessage) => {
                if (
                    event.groupId !== params.groupId ||
                    !isSelfSender(event.senderUin, event.selfUin, expectedSelfUin)
                ) {
                    return;
                }

                if (
                    !Number.isInteger(event.msgId) ||
                    event.msgId <= 0 ||
                    (event.msgId & 0x7fffffff) !== expectedRandom
                ) {
                    return;
                }

                if (!Number.isInteger(event.msgSeq) || event.msgSeq <= 0) {
                    return;
                }

                onMatch({
                    key: groupEchoKey(params.groupId, event.msgSeq, expectedRandom),
                    receipt: {
                        sequence: event.msgSeq,
                        timestamp: Number.isInteger(event.time) && event.time > 0 ? event.time : 0,
                    },
                });
            }),
        );
    }

    trackPrivateEcho(
        events: BridgeEventBus | undefined,
        params: {
            peerUin: number;
            selfUin: string | undefined;
            clientSequence: number;
            random: number;
        },
    ): PendingEchoConfirmation {
        const expectedRandom = normalizeSendRandom(params.random);
        const expectedSelfUin = parsePositiveUin(params.selfUin);

        if (
            this.disposed ||
            expectedRandom <= 0 ||
            expectedSelfUin <= 0 ||
            !Number.isSafeInteger(params.peerUin) ||
            params.peerUin <= 0 ||
            !Number.isInteger(params.clientSequence) ||
            params.clientSequence <= 0 ||
            typeof events?.on !== 'function'
        ) {
            return new PendingEchoConfirmation(this, this.defaultTimeoutMs);
        }

        return new PendingEchoConfirmation(this, this.defaultTimeoutMs, (onMatch) =>
            events.on('friend_message', (event: FriendMessage) => {
                if (
                    event.peerUin !== params.peerUin ||
                    !isSelfSender(event.senderUin, event.selfUin, expectedSelfUin)
                ) {
                    return;
                }

                if (event.clientSeq !== params.clientSequence) {
                    return;
                }

                if (
                    !Number.isInteger(event.msgId) ||
                    event.msgId <= 0 ||
                    (event.msgId & 0x7fffffff) !== expectedRandom
                ) {
                    return;
                }

                if (
                    event.sequenceAuthoritative === false ||
                    !Number.isInteger(event.ntMsgSeq) ||
                    (event.ntMsgSeq as number) <= 0
                ) {
                    return;
                }

                const sequence = event.ntMsgSeq as number;
                onMatch({
                    key: privateEchoKey(
                        params.peerUin,
                        sequence,
                        params.clientSequence,
                        expectedRandom,
                    ),
                    receipt: {
                        sequence,
                        timestamp: Number.isInteger(event.time) && event.time > 0 ? event.time : 0,
                    },
                });
            }),
        );
    }
}
