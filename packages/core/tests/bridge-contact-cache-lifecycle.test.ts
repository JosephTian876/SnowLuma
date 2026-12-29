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
});
