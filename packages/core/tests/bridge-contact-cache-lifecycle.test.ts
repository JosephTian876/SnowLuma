import { afterEach, describe, expect, it, vi } from 'vitest';
import { IdentityService } from '@snowluma/protocol/identity-service';
import { FetchFriendListPage } from '@snowluma/protocol/oidb-services/contacts/fetch-friend-list-page';
import { FetchGroupMemberListPage } from '@snowluma/protocol/oidb-services/contacts/fetch-group-member-list-page';
import { FetchRobotUinRanges } from '@snowluma/protocol/oidb-services/contacts/fetch-robot-uin-ranges';
import { FetchUserProfile } from '@snowluma/protocol/oidb-services/contacts/fetch-user-profile';
import { FetchUserProfileByUid } from '@snowluma/protocol/oidb-services/contacts/fetch-user-profile-by-uid';
import * as qidianCorpModule from '@snowluma/protocol/services/qidian/fetch-corp-info';
import type { UserProfileInfo } from '@snowluma/protocol/qq-info';
import { Bridge } from '../src/bridge/bridge';

function makeProfile(uin: number, nickname: string): UserProfileInfo {
    return {
        uin,
        uid: `u_${uin}`,
        nickname,
        remark: '',
        qid: '',
        sex: 'unknown',
        age: 0,
        sign: '',
        avatar: '',
        level: 10,
        qidianMasterFlag: 0,
        qidianCrewFlag: 0,
        qidianCrewFlag2: 0,
    };
}

afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
});

describe('Bridge contact cache lifecycle', () => {
    it('keeps contact lookups available to packets already draining during shutdown', async () => {
        vi.useFakeTimers();
        const bridge = new Bridge(IdentityService.memory('10001'));
        vi.spyOn(FetchRobotUinRanges, 'invoke').mockResolvedValue({ version: 1, ranges: [] });
        const load = vi
            .spyOn(FetchGroupMemberListPage, 'invoke')
            .mockResolvedValue({ members: [], token: '' });
        await bridge.apis.contacts.fetchGroupMemberList(42);
        let memberRead: Promise<unknown> | undefined;
        bridge.registerCmd('test.contact-cache', () => {
            memberRead = bridge.apis.contacts.fetchGroupMemberList(42);
            return [];
        });
        const packet = bridge.onPacket({
            pid: 1,
            uin: '10001',
            serviceCmd: 'test.contact-cache',
            seqId: 1,
            retCode: 0,
            fromClient: false,
            body: new Uint8Array(),
        });
        const closing = bridge.dispose();
        await packet;
        await expect(memberRead).resolves.toEqual([]);
        await closing;
        expect(load).toHaveBeenCalledOnce();
        expect(vi.getTimerCount()).toBe(0);
    });

    it.each([false, true])(
        'releases member caches before identity closes, close failure=%s',
        async (fails) => {
            vi.useFakeTimers();
            const identity = IdentityService.memory('10001');
            const bridge = new Bridge(identity);
            vi.spyOn(FetchRobotUinRanges, 'invoke').mockResolvedValue({ version: 1, ranges: [] });
            const load = vi
                .spyOn(FetchGroupMemberListPage, 'invoke')
                .mockResolvedValue({ members: [], token: '' });
            await bridge.apis.contacts.fetchGroupMemberList(42);
            await bridge.apis.contacts.fetchGroupMemberList(42);
            expect(load).toHaveBeenCalledOnce();
            expect(vi.getTimerCount()).toBe(1);

            const originalClose = identity.close.bind(identity);
            vi.spyOn(identity, 'close').mockImplementation(async () => {
                expect(vi.getTimerCount()).toBe(0);
                await originalClose();

                if (fails) {
                    throw new Error('identity close failed');
                }
            });
            const closing = bridge.dispose();
            expect(bridge.dispose()).toBe(closing);

            if (fails) {
                await expect(closing).rejects.toThrow('identity close failed');
            } else {
                await closing;
            }

            await expect(bridge.apis.contacts.fetchGroupMemberList(42)).rejects.toThrow('disposed');
            expect(load).toHaveBeenCalledOnce();
            expect(vi.getTimerCount()).toBe(0);
        },
    );

    it('coalesces concurrent fetchUserProfile and fetchUserProfileByUid bursts with a short 5s TTL and disposes cleanly', async () => {
        vi.useFakeTimers();
        const bridge = new Bridge(IdentityService.memory('10001'));
        let releaseProfile!: () => void;
        let profileSeq = 0;
        const loadProfile = vi.spyOn(FetchUserProfile, 'invoke').mockImplementation(async () => {
            profileSeq += 1;

            if (profileSeq === 1) {
                await new Promise<void>((resolve) => {
                    releaseProfile = resolve;
                });
            }

            return makeProfile(20001, `User-${profileSeq}`);
        });
        const loadByUid = vi
            .spyOn(FetchUserProfileByUid, 'invoke')
            .mockImplementation(async () => makeProfile(20002, 'ByUid'));

        try {
            // 10 simultaneous calls coalesce onto 1 OIDB 0xfe1_2 request
            const burst = Array.from({ length: 10 }, () =>
                bridge.apis.contacts.fetchUserProfile(20001),
            );
            await Promise.resolve();
            releaseProfile();
            const burstResults = await Promise.all(burst);
            expect(loadProfile).toHaveBeenCalledTimes(1);
            expect(burstResults.every((p) => p.nickname === 'User-1')).toBe(true);
            burstResults[0]!.nickname = 'mutated';
            expect(burstResults[1]!.nickname).toBe('User-1');

            // Sequential follow-up within 5s hits cache
            await vi.advanceTimersByTimeAsync(2_000);
            expect((await bridge.apis.contacts.fetchUserProfile(20001)).nickname).toBe('User-1');
            expect(loadProfile).toHaveBeenCalledTimes(1);

            // force: true bypasses the 5s window while still returning fresh data
            expect(
                (await bridge.apis.contacts.fetchUserProfile(20001, { force: true })).nickname,
            ).toBe('User-2');
            expect(loadProfile).toHaveBeenCalledTimes(2);

            // After 5s window expires, ordinary fetch refreshes automatically
            await vi.advanceTimersByTimeAsync(5_001);
            expect((await bridge.apis.contacts.fetchUserProfile(20001)).nickname).toBe('User-3');
            expect(loadProfile).toHaveBeenCalledTimes(3);

            // Concurrent fetchUserProfileByUid burst also coalesces onto 1 request
            const uidBurst = await Promise.all(
                Array.from({ length: 6 }, () =>
                    bridge.apis.contacts.fetchUserProfileByUid('u_20002'),
                ),
            );
            expect(loadByUid).toHaveBeenCalledTimes(1);
            expect(uidBurst.every((p) => p.uin === 20002)).toBe(true);
        } finally {
            await bridge.dispose();
            expect(vi.getTimerCount()).toBe(0);
        }
    });

    it('does not cache transient null qidian corp failures and shares userProfileCache with fetchFriendList(withProfile)', async () => {
        vi.useFakeTimers();
        const bridge = new Bridge(IdentityService.memory('10001'));
        const corp = {
            name: 'Acme Corp',
            intro: '',
            website: '',
            slogan: '',
            address: '',
            phone: '',
            email: '',
        };
        const fetchCorp = vi
            .spyOn(qidianCorpModule, 'fetchQidianCorpInfo')
            .mockResolvedValueOnce(null)
            .mockResolvedValueOnce(corp);
        const loadProfile = vi
            .spyOn(FetchUserProfile, 'invoke')
            .mockResolvedValue({ ...makeProfile(30001, 'FriendA'), profile: { city: 'Shenzhen' } });
        vi.spyOn(FetchFriendListPage, 'invoke').mockResolvedValue({
            entries: [
                {
                    friend: {
                        uin: 30001,
                        uid: 'u_30001',
                        nickname: 'FriendA',
                        remark: '',
                    },
                    categoryId: 0,
                },
            ],
            categories: [],
        });

        try {
            // Transient null qidian lookup must not poison the 5s cache.
            expect(await bridge.apis.contacts.fetchQidianCorpInfo(30001)).toBeNull();
            expect(await bridge.apis.contacts.fetchQidianCorpInfo(30001)).toEqual(corp);
            expect(fetchCorp).toHaveBeenCalledTimes(2);
            // Successful corp lookup IS cached for 5s.
            expect(await bridge.apis.contacts.fetchQidianCorpInfo(30001)).toEqual(corp);
            expect(fetchCorp).toHaveBeenCalledTimes(2);

            // Warm userProfileCache, then enrich friend list within 5s -> reuses userProfileCache.
            await bridge.apis.contacts.fetchUserProfile(30001);
            const enriched = await bridge.apis.contacts.fetchFriendList({ withProfile: true });
            expect(enriched[0]?.profile?.city).toBe('Shenzhen');
            expect(loadProfile).toHaveBeenCalledTimes(1);
        } finally {
            await bridge.dispose();
            expect(vi.getTimerCount()).toBe(0);
        }

        await expect(bridge.apis.contacts.fetchUserProfile(30001)).rejects.toThrow('disposed');
    });

    it('aborts queued friend profile waiters without starting new RPCs after dispose()', async () => {
        const bridge = new Bridge(IdentityService.memory('10001'));
        const pendingResolvers: Array<(profile: UserProfileInfo) => void> = [];
        const invokedUins: number[] = [];

        vi.spyOn(FetchUserProfile, 'invoke').mockImplementation((_ctx, params) => {
            invokedUins.push(params.uin);
            return new Promise<UserProfileInfo>((resolve) => {
                pendingResolvers.push(resolve);
            });
        });
        vi.spyOn(FetchFriendListPage, 'invoke')
            .mockResolvedValueOnce({
                entries: [40001, 40002, 40003, 40004].map((uin) => ({
                    friend: {
                        uin,
                        uid: `u_${uin}`,
                        nickname: `Friend-${uin}`,
                        remark: '',
                    },
                    categoryId: 0,
                })),
                categories: [],
            })
            .mockResolvedValueOnce({
                entries: [40005].map((uin) => ({
                    friend: {
                        uin,
                        uid: `u_${uin}`,
                        nickname: `Friend-${uin}`,
                        remark: '',
                    },
                    categoryId: 0,
                })),
                categories: [],
            });

        // Two concurrent roster loads: the first fills all 4 profile slots while the second
        // queues friend 40005 directly in `profileWaiters`.
        const firstLoad = bridge.apis.contacts.fetchFriendList({ withProfile: true }).then(
            () => null,
            (error: unknown) => error,
        );
        await vi.waitFor(() => {
            expect(invokedUins).toHaveLength(4);
        });
        const queuedLoad = bridge.apis.contacts.fetchFriendList({ withProfile: true }).then(
            () => null,
            (error: unknown) => error,
        );
        // Let the second roster page settle so friend 40005 is deterministically parked in
        // `profileWaiters` before `dispose()` begins.
        await new Promise<void>((resolve) => {
            setTimeout(resolve, 0);
        });

        // Dispose while the first 4 are still in flight and 40005 is queued in `profileWaiters`.
        await bridge.dispose();

        // Release the 4 in-flight RPCs; the queued 5th waiter must abort without firing a 5th RPC.
        for (let i = 0; i < pendingResolvers.length; i++) {
            pendingResolvers[i]!(makeProfile(invokedUins[i]!, `Friend-${invokedUins[i]}`));
        }

        const [firstError, queuedError] = await Promise.all([firstLoad, queuedLoad]);
        expect(firstError).toBeInstanceOf(AggregateError);
        expect(queuedError).toBeInstanceOf(AggregateError);
        const queuedCauses = (queuedError as AggregateError).errors as Error[];
        expect(queuedCauses).toHaveLength(1);
        expect(queuedCauses[0]?.message).toContain('aborted after dispose for 40005');
        expect(invokedUins).toEqual([40001, 40002, 40003, 40004]);
    });
});
