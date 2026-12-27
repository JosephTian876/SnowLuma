import { afterEach, describe, it, expect, vi } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { BridgeInterface } from '@snowluma/core/bridge-interface';
import type { MessageElement } from '@snowluma/protocol/events';
import { subscribeLogs, type LogEntry } from '@snowluma/common/logger';
import { ApiHandler } from '../src/api-handler';
import { parseFromCQString } from '../src/helper/cq';
import { buildApiContext, type OneBotInstanceContext } from '../src/instance-context';
import { getImageInfo, refreshMessageMedia } from '../src/modules/media-actions';
import type { CachedImage, MediaStore } from '../src/media-store';
import { MessageStore } from '../src/message-store';
import type { JsonObject, MessageMeta } from '../src/types';

const cleanups: Array<() => void | Promise<void>> = [];

afterEach(async () => {
    vi.useRealTimers();

    for (const cleanup of cleanups.splice(0).reverse()) {
        await cleanup();
    }
});

const RAW = 'https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=ABC';

function fakeStore(image: CachedImage | null): MediaStore {
    return { findImage: () => image } as unknown as MediaStore;
}

function cachedImage(overrides: Partial<CachedImage> = {}): CachedImage {
    return {
        file: 'ABC.jpg',
        url: `${RAW}&rkey=STALE`, // signed when the message arrived; now expired
        fileSize: 100,
        fileName: 'ABC.jpg',
        subType: 0,
        summary: '',
        isGroup: true,
        sessionId: 123,
        imageUrl: RAW, // raw, unsigned — the basis for re-signing
        ...overrides,
    };
}

describe('getImageInfo — rkey re-signing at lookup time', () => {
    it('re-signs from the raw imageUrl via the resolver', async () => {
        const resolver = vi.fn(async (el: MessageElement) => `${el.imageUrl}&rkey=FRESH`);

        const info = await getImageInfo(fakeStore(cachedImage()), 'ABC.jpg', resolver);

        expect(info?.url).toBe(`${RAW}&rkey=FRESH`);
        expect(info?.file).toBe(`${RAW}&rkey=FRESH`);
        expect(resolver).toHaveBeenCalledWith(
            expect.objectContaining({ type: 'image', imageUrl: RAW }),
            true, // isGroup carried through
        );
    });

    it('returns the stored URL when no resolver is wired', async () => {
        const info = await getImageInfo(fakeStore(cachedImage()), 'ABC.jpg');
        expect(info?.url).toBe(`${RAW}&rkey=STALE`);
    });

    it('falls back to the stored URL when the resolver throws', async () => {
        const resolver = vi.fn(async () => {
            throw new Error('rkey fetch failed');
        });
        const info = await getImageInfo(fakeStore(cachedImage()), 'ABC.jpg', resolver);
        expect(info?.url).toBe(`${RAW}&rkey=STALE`);
    });

    it('skips re-signing when no raw imageUrl is stored', async () => {
        const resolver = vi.fn(async () => 'should-not-be-used');
        const info = await getImageInfo(
            fakeStore(cachedImage({ imageUrl: '' })),
            'ABC.jpg',
            resolver,
        );
        expect(resolver).not.toHaveBeenCalled();
        expect(info?.url).toBe(`${RAW}&rkey=STALE`);
    });

    it('returns null when the image is not cached', async () => {
        const info = await getImageInfo(fakeStore(null), 'missing.jpg');
        expect(info).toBeNull();
    });
});

function makeRefreshRef(
    options: {
        meta?: MessageMeta | null;
        media?: MessageElement[] | null;
        getUrl?: ReturnType<typeof vi.fn>;
        getPrivateUrl?: ReturnType<typeof vi.fn>;
        imageUrlResolver?: ReturnType<typeof vi.fn> | null;
    } = {},
) {
    const getUrl = options.getUrl ?? vi.fn(async () => 'https://ftn.example/fresh-group-file');
    const getPrivateUrl =
        options.getPrivateUrl ?? vi.fn(async () => 'http://c2c.example:80/fresh-private-file');
    const findMedia = vi.fn(async () => options.media ?? null);
    const findMeta = vi.fn(async () => (options.meta === undefined ? null : options.meta));
    const ref = {
        bridge: {
            apis: {
                groupFile: {
                    getUrl,
                    getPrivateUrl,
                },
            },
        } as unknown as BridgeInterface,
        messageStore: {
            findMedia,
            findMeta,
        } as unknown as MessageStore,
        mediaStore: {
            findImage: vi.fn(async () => null),
        } as unknown as MediaStore,
        converterCtx: {
            selfId: 10001,
            imageUrlResolver: options.imageUrlResolver ?? null,
            mediaUrlResolver: null,
            messageIdResolver: null,
        },
    } as unknown as Pick<
        OneBotInstanceContext,
        'bridge' | 'messageStore' | 'mediaStore' | 'converterCtx'
    >;

    return { ref, getUrl, getPrivateUrl, findMedia, findMeta };
}

function makeMeta(isGroup: boolean, targetId: number): MessageMeta {
    return {
        isGroup,
        targetId,
        sequence: 100,
        sequenceAuthoritative: true,
        eventName: isGroup ? 'GroupMessage' : 'FriendMessage',
        clientSequence: 0,
        random: 1,
        timestamp: 1700000000,
    };
}

describe('refreshMessageMedia — file segments', () => {
    it('refreshes a group file URL using file_id and updates raw_message', async () => {
        const { ref, getUrl, getPrivateUrl } = makeRefreshRef({
            meta: makeMeta(true, 20001),
        });
        const event: JsonObject = {
            message_type: 'group',
            group_id: 20001,
            message: [
                {
                    type: 'file',
                    data: {
                        file: 'report.html',
                        file_id: '/file-uuid-1',
                        file_size: 2048,
                        name: 'report.html',
                        size: 2048,
                        id: '/file-uuid-1',
                        url: 'https://ftn.example/expired-token',
                        file_hash: '',
                    },
                },
            ],
            raw_message:
                '[CQ:file,name=report.html,size=2048,id=/file-uuid-1,url=https://ftn.example/expired-token]',
        };

        await refreshMessageMedia(ref, -501, event);

        expect(getUrl).toHaveBeenCalledExactlyOnceWith(20001, '/file-uuid-1');
        expect(getPrivateUrl).not.toHaveBeenCalled();
        expect((event.message as JsonObject[])[0]).toMatchObject({
            type: 'file',
            data: { url: 'https://ftn.example/fresh-group-file' },
        });
        expect(event.raw_message).toBe(
            '[CQ:file,name=report.html,size=2048,id=/file-uuid-1,url=https://ftn.example/fresh-group-file]',
        );
    });

    it('falls back to legacy data.id and forwards a positive busid on group files', async () => {
        const { ref, getUrl } = makeRefreshRef({
            meta: makeMeta(true, 20001),
        });
        const event: JsonObject = {
            message_type: 'group',
            group_id: 20001,
            message: [
                {
                    type: 'file',
                    data: {
                        name: 'temp.bin',
                        size: 128,
                        id: '/legacy-fid',
                        busid: 104,
                        url: 'https://ftn.example/old',
                    },
                },
            ],
            raw_message:
                '[CQ:file,name=temp.bin,size=128,id=/legacy-fid,url=https://ftn.example/old]',
        };

        await refreshMessageMedia(ref, 42, event);

        expect(getUrl).toHaveBeenCalledExactlyOnceWith(20001, '/legacy-fid', 104);
        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: 'https://ftn.example/fresh-group-file' },
        });
    });

    it('parses a positive integer string busid and forwards it on group files', async () => {
        const { ref, getUrl } = makeRefreshRef({
            meta: makeMeta(true, 20001),
        });
        const event: JsonObject = {
            message_type: 'group',
            group_id: 20001,
            message: [
                {
                    type: 'file',
                    data: {
                        file: 'temp.bin',
                        file_id: '/fid-str-busid',
                        file_size: 128,
                        busid: ' 104 ',
                        url: 'https://ftn.example/old',
                    },
                },
            ],
            raw_message: '',
        };

        await refreshMessageMedia(ref, 43, event);

        expect(getUrl).toHaveBeenCalledExactlyOnceWith(20001, '/fid-str-busid', 104);
    });

    it.each([1.5, '102.5', 0, '0', -102, '   ', ''])(
        'omits non-integer or non-positive busid (%j) without truncating',
        async (invalidBusId) => {
            const { ref, getUrl } = makeRefreshRef({
                meta: makeMeta(true, 20001),
            });
            const event: JsonObject = {
                message_type: 'group',
                group_id: 20001,
                message: [
                    {
                        type: 'file',
                        data: {
                            file: 'doc.bin',
                            file_id: '/fid-invalid-busid',
                            file_size: 64,
                            busid: invalidBusId,
                            url: 'https://ftn.example/old',
                        },
                    },
                ],
                raw_message: '',
            };

            await refreshMessageMedia(ref, 44, event);

            expect(getUrl).toHaveBeenCalledExactlyOnceWith(20001, '/fid-invalid-busid');
        },
    );

    it('refreshes a private file URL using file_id and file_hash and updates raw_message', async () => {
        const { ref, getUrl, getPrivateUrl } = makeRefreshRef({
            meta: makeMeta(false, 67890),
        });
        const event: JsonObject = {
            message_type: 'private',
            user_id: 67890,
            message: [
                {
                    type: 'file',
                    data: {
                        file: 'notes.pdf',
                        file_id: 'pfid-123',
                        file_size: 4096,
                        name: 'notes.pdf',
                        size: 4096,
                        id: 'pfid-123',
                        url: 'http://c2c.example:80/expired',
                        file_hash: 'hash-abc',
                    },
                },
            ],
            raw_message:
                '[CQ:file,name=notes.pdf,size=4096,id=pfid-123,url=http://c2c.example:80/expired]',
        };

        await refreshMessageMedia(ref, 99, event);

        expect(getPrivateUrl).toHaveBeenCalledExactlyOnceWith(67890, 'pfid-123', 'hash-abc');
        expect(getUrl).not.toHaveBeenCalled();
        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: 'http://c2c.example:80/fresh-private-file' },
        });
        expect(event.raw_message).toBe(
            '[CQ:file,name=notes.pdf,size=4096,id=pfid-123,url=http://c2c.example:80/fresh-private-file]',
        );
    });

    it('skips private file refresh when file_hash is missing', async () => {
        const { ref, getUrl, getPrivateUrl } = makeRefreshRef({
            meta: makeMeta(false, 67890),
        });
        const event: JsonObject = {
            message_type: 'private',
            user_id: 67890,
            message: [
                {
                    type: 'file',
                    data: {
                        name: 'no-hash.pdf',
                        file_id: 'pfid-123',
                        file_hash: '',
                        url: 'http://c2c.example:80/original',
                    },
                },
            ],
            raw_message: 'original-raw',
        };

        await refreshMessageMedia(ref, 100, event);

        expect(getUrl).not.toHaveBeenCalled();
        expect(getPrivateUrl).not.toHaveBeenCalled();
        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: 'http://c2c.example:80/original' },
        });
        expect(event.raw_message).toBe('original-raw');
    });

    it('preserves the original file segment without throwing when getUrl fails', async () => {
        const getUrl = vi.fn(async () => {
            throw new Error('group file url timeout');
        });
        const { ref } = makeRefreshRef({
            meta: makeMeta(true, 20001),
            getUrl,
        });
        const event: JsonObject = {
            message_type: 'group',
            group_id: 20001,
            message: [
                {
                    type: 'file',
                    data: {
                        name: 'sample.html',
                        size: 512,
                        file_id: '/fid-fail',
                        id: '/fid-fail',
                        url: 'https://ftn.example/original-url',
                    },
                },
            ],
            raw_message:
                '[CQ:file,name=sample.html,size=512,id=/fid-fail,url=https://ftn.example/original-url]',
        };
        const logs: LogEntry[] = [];
        const unsubscribe = subscribeLogs((entry) => logs.push(entry));

        try {
            await expect(refreshMessageMedia(ref, 101, event)).resolves.toBeUndefined();
        } finally {
            unsubscribe();
        }

        expect(getUrl).toHaveBeenCalledExactlyOnceWith(20001, '/fid-fail');
        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: 'https://ftn.example/original-url' },
        });
        expect(event.raw_message).toBe(
            '[CQ:file,name=sample.html,size=512,id=/fid-fail,url=https://ftn.example/original-url]',
        );
        expect(logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: expect.stringMatching(/type=file.*group file url timeout/),
            }),
        );
    });

    it('skips file segments without file_id or id', async () => {
        const { ref, getUrl, getPrivateUrl } = makeRefreshRef({
            meta: makeMeta(true, 20001),
        });
        const event: JsonObject = {
            message_type: 'group',
            group_id: 20001,
            message: [
                {
                    type: 'file',
                    data: {
                        name: 'nameless.txt',
                        file_id: '   ',
                        id: '',
                        url: 'https://ftn.example/keep',
                    },
                },
                {
                    type: 'file',
                    data: {
                        name: 'missing-id.txt',
                        url: 'https://ftn.example/keep-2',
                    },
                },
            ],
            raw_message: 'unchanged-raw',
        };

        await refreshMessageMedia(ref, 102, event);

        expect(getUrl).not.toHaveBeenCalled();
        expect(getPrivateUrl).not.toHaveBeenCalled();
        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: 'https://ftn.example/keep' },
        });
        expect((event.message as JsonObject[])[1]).toMatchObject({
            data: { url: 'https://ftn.example/keep-2' },
        });
        expect(event.raw_message).toBe('unchanged-raw');
    });

    it('refreshes both image and file segments in a mixed message without breaking snapshot alignment', async () => {
        const imageUrlResolver = vi.fn(
            async (el: MessageElement) => `${el.imageUrl ?? ''}&rkey=FRESH`,
        );
        const { ref, getUrl } = makeRefreshRef({
            meta: makeMeta(true, 20001),
            media: [{ type: 'image', imageUrl: RAW, subType: 0 }],
            imageUrlResolver,
        });
        const event: JsonObject = {
            message_type: 'group',
            group_id: 20001,
            message: [
                {
                    type: 'image',
                    data: { file: 'ABC.jpg', url: `${RAW}&rkey=STALE` },
                },
                {
                    type: 'file',
                    data: {
                        name: 'clip.mp3',
                        size: 120000,
                        file_id: '/mp3-fid',
                        id: '/mp3-fid',
                        url: 'https://ftn.example/stale-mp3',
                    },
                },
            ],
            raw_message: '',
        };
        const logs: LogEntry[] = [];
        const unsubscribe = subscribeLogs((entry) => logs.push(entry));

        try {
            await refreshMessageMedia(ref, 103, event);
        } finally {
            unsubscribe();
        }

        expect(imageUrlResolver).toHaveBeenCalledOnce();
        expect(getUrl).toHaveBeenCalledExactlyOnceWith(20001, '/mp3-fid');
        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: `${RAW}&rkey=FRESH` },
        });
        expect((event.message as JsonObject[])[1]).toMatchObject({
            data: { url: 'https://ftn.example/fresh-group-file' },
        });
        expect(logs.filter((entry) => entry.level === 'warn')).toEqual([]);
    });

    it('continues refreshing later file segments when an earlier file getUrl throws', async () => {
        const getUrl = vi
            .fn()
            .mockRejectedValueOnce(new Error('first expired'))
            .mockResolvedValueOnce('https://ftn.example/second-fresh');
        const { ref } = makeRefreshRef({
            meta: makeMeta(true, 20001),
            getUrl,
        });
        const event: JsonObject = {
            message_type: 'group',
            group_id: 20001,
            message: [
                {
                    type: 'file',
                    data: {
                        name: 'a.bin',
                        size: 10,
                        file_id: '/fid-1',
                        id: '/fid-1',
                        url: 'https://ftn.example/first-old',
                    },
                },
                {
                    type: 'file',
                    data: {
                        name: 'b.bin',
                        size: 20,
                        file_id: '/fid-2',
                        id: '/fid-2',
                        url: 'https://ftn.example/second-old',
                    },
                },
            ],
            raw_message: '',
        };

        await refreshMessageMedia(ref, 104, event);

        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: 'https://ftn.example/first-old' },
        });
        expect((event.message as JsonObject[])[1]).toMatchObject({
            data: { url: 'https://ftn.example/second-fresh' },
        });
        expect(event.raw_message).toContain('url=https://ftn.example/first-old');
        expect(event.raw_message).toContain('url=https://ftn.example/second-fresh');
    });

    it('refreshes stored group file URL end-to-end through get_msg and degrades gracefully on error', async () => {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'get-msg-file-refresh-'));
        cleanups.push(() => fs.rmSync(dir, { recursive: true, force: true }));
        const messageStore = new MessageStore(path.join(dir, 'messages.db'));
        await messageStore.initialization;
        cleanups.push(() => messageStore.close());

        const getUrl = vi
            .fn()
            .mockResolvedValueOnce('https://ftn.example/fresh-via-get-msg')
            .mockRejectedValueOnce(new Error('network error'));
        const ref = {
            selfId: 10001,
            uin: '10001',
            messageStore,
            mediaStore: { findImage: vi.fn(async () => null) },
            bridge: {
                identity: { nickname: 'bot', groups: [] },
                apis: { groupFile: { getUrl, getPrivateUrl: vi.fn() } },
            },
            converterCtx: {
                selfId: 10001,
                imageUrlResolver: null,
                mediaUrlResolver: null,
                messageIdResolver: null,
            },
            cacheMessageMeta: messageStore.storeMeta.bind(messageStore),
            getUptimeMs: () => 0,
        } as unknown as OneBotInstanceContext;
        const handler = new ApiHandler(buildApiContext(ref));

        const storedEvent: JsonObject = {
            post_type: 'message',
            self_id: 10001,
            message_id: -501,
            message_type: 'group',
            sub_type: 'normal',
            group_id: 20001,
            user_id: 20002,
            time: 1700000000,
            message: [
                {
                    type: 'file',
                    data: {
                        file: 'sample.html',
                        file_id: '/file-uuid-1',
                        file_size: 2048,
                        name: 'sample.html',
                        size: 2048,
                        id: '/file-uuid-1',
                        url: 'https://ftn.example/stale-token',
                        file_hash: '',
                    },
                },
            ],
            raw_message:
                '[CQ:file,name=sample.html,size=2048,id=/file-uuid-1,url=https://ftn.example/stale-token]',
        };
        await messageStore.storeEvent(-501, true, 20001, 100, 'GroupMessage', storedEvent);

        const refreshed = await handler.handle('get_msg', { message_id: -501 });
        expect(refreshed).toMatchObject({
            status: 'ok',
            retcode: 0,
            data: {
                real_id: -501,
                message: [
                    {
                        type: 'file',
                        data: { url: 'https://ftn.example/fresh-via-get-msg' },
                    },
                ],
                raw_message:
                    '[CQ:file,name=sample.html,size=2048,id=/file-uuid-1,url=https://ftn.example/fresh-via-get-msg]',
            },
        });

        const fallback = await handler.handle('get_msg', { message_id: -501 });
        expect(fallback).toMatchObject({
            status: 'ok',
            retcode: 0,
            data: {
                real_id: -501,
                message: [
                    {
                        type: 'file',
                        data: { url: 'https://ftn.example/stale-token' },
                    },
                ],
                raw_message:
                    '[CQ:file,name=sample.html,size=2048,id=/file-uuid-1,url=https://ftn.example/stale-token]',
            },
        });
    });

    it('preserves canonical-only file metadata and CQ-escapes special characters in refreshed URLs', async () => {
        const freshUrl = 'http://c2c.example:80/dl?token=a&isthumb=0&tag=[1,2]';
        const { ref, getPrivateUrl } = makeRefreshRef({
            meta: makeMeta(false, 67890),
            getPrivateUrl: vi.fn(async () => freshUrl),
        });
        const event: JsonObject = {
            message_type: 'private',
            user_id: 67890,
            message: [
                {
                    type: 'file',
                    data: {
                        file: 'report,final[1].pdf',
                        file_id: 'pfid-canonical',
                        file_size: 8192,
                        file_hash: 'hash-canonical',
                        url: 'http://c2c.example:80/stale',
                    },
                },
            ],
            raw_message: '',
        };

        await refreshMessageMedia(ref, 105, event);

        expect(getPrivateUrl).toHaveBeenCalledExactlyOnceWith(
            67890,
            'pfid-canonical',
            'hash-canonical',
        );
        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: freshUrl },
        });
        expect(event.raw_message).toBe(
            '[CQ:file,name=report&#44;final&#91;1&#93;.pdf,size=8192,id=pfid-canonical,url=http://c2c.example:80/dl?token=a&amp;isthumb=0&amp;tag=&#91;1&#44;2&#93;]',
        );
        await expect(parseFromCQString(String(event.raw_message))).resolves.toEqual([
            expect.objectContaining({
                type: 'file',
                fileId: 'pfid-canonical',
                fileName: 'report,final[1].pdf',
                fileSize: 8192,
            }),
        ]);
    });

    it('caps a hung group file URL RPC at 5s and preserves the original segment', async () => {
        vi.useFakeTimers();
        const hung = Promise.withResolvers<string>();
        const getUrl = vi.fn(() => hung.promise);
        const { ref } = makeRefreshRef({
            meta: makeMeta(true, 20001),
            getUrl,
        });
        const event: JsonObject = {
            message_type: 'group',
            group_id: 20001,
            message: [
                {
                    type: 'file',
                    data: {
                        file: 'slow.bin',
                        file_id: '/fid-hung',
                        file_size: 1024,
                        name: 'slow.bin',
                        size: 1024,
                        id: '/fid-hung',
                        url: 'https://ftn.example/original-before-timeout',
                    },
                },
            ],
            raw_message:
                '[CQ:file,name=slow.bin,size=1024,id=/fid-hung,url=https://ftn.example/original-before-timeout]',
        };
        const logs: LogEntry[] = [];
        const unsubscribe = subscribeLogs((entry) => logs.push(entry));

        try {
            const pending = refreshMessageMedia(ref, 106, event);
            await vi.advanceTimersByTimeAsync(5000);
            await expect(pending).resolves.toBeUndefined();
            // Late rejection after timeout must be absorbed cleanly without unhandledRejection.
            hung.reject(new Error('late rpc failure'));
            await Promise.resolve();
        } finally {
            unsubscribe();
        }

        expect(getUrl).toHaveBeenCalledExactlyOnceWith(20001, '/fid-hung');
        expect((event.message as JsonObject[])[0]).toMatchObject({
            data: { url: 'https://ftn.example/original-before-timeout' },
        });
        expect(event.raw_message).toBe(
            '[CQ:file,name=slow.bin,size=1024,id=/fid-hung,url=https://ftn.example/original-before-timeout]',
        );
        expect(logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: expect.stringMatching(/type=file.*timed out after 5000ms/),
            }),
        );
    });
});
