import { describe, it, expect, vi } from 'vitest';
import { protobuf_decode, protobuf_encode } from '@snowluma/proton';
import type { OidbBase } from '@snowluma/proto-defs/oidb';
import type {
    MiniAppShareReq,
    MiniAppShareResp,
    Oidb0x990Resp,
    Oidb0x112eResp,
} from '@snowluma/proto-defs/oidb-actions/base';

// Post-namespace migration: MiscApi forwards 3 OIDB cmds through
// @snowluma/protocol/oidb-services/misc namespaces. The non-OIDB
// `getMiniAppArk` (LightAppSvc) stays inline on the facade. Tests
// hit bridge.sendRawPacket directly.
import { MINI_APP_DEFAULT_SDK_ID, MINI_APP_TEMPLATES, MiscApi } from '../../src/bridge/apis/misc';
import { mockBridge } from './_helpers';

interface RawWireField {
    fieldNumber: number;
    wireType: number;
    varint?: bigint;
    bytes?: Uint8Array;
}

/** Minimal protobuf wire parser to verify exact serialized tags and wire types. */
function readWireFields(buf: Uint8Array): RawWireField[] {
    const fields: RawWireField[] = [];
    let offset = 0;

    const readVarint = (): bigint => {
        let result = 0n;
        let shift = 0n;

        while (offset < buf.length) {
            const byte = buf[offset++]!;
            result |= BigInt(byte & 0x7f) << shift;

            if ((byte & 0x80) === 0) {
                return result;
            }

            shift += 7n;
        }

        throw new Error('truncated varint');
    };

    while (offset < buf.length) {
        const tag = Number(readVarint());
        const fieldNumber = tag >>> 3;
        const wireType = tag & 0x7;

        if (wireType === 0) {
            fields.push({ fieldNumber, wireType, varint: readVarint() });
        } else if (wireType === 2) {
            const len = Number(readVarint());
            const bytes = buf.slice(offset, offset + len);
            offset += len;
            fields.push({ fieldNumber, wireType, bytes });
        } else {
            throw new Error(`unexpected wireType ${wireType} on tag ${fieldNumber}`);
        }
    }

    return fields;
}

function packMiniAppResponse(arkRaw: Record<string, unknown>, retCode = 0n, msg = '') {
    return packResponse(
        protobuf_encode<MiniAppShareResp>({
            retCode,
            msg,
            body: { jsonStr: JSON.stringify(arkRaw) },
        }),
    );
}

function packMiniAppErrorResponse(retCode: bigint, msg = '') {
    return packResponse(
        protobuf_encode<MiniAppShareResp>({
            retCode,
            msg,
        }),
    );
}

const SAMPLE_RAW_ARK = {
    ver: '1.0.0.19',
    prompt: '[QQ小程序]示例视频',
    config: { type: 'normal', width: 0, height: 0, forward: 1, autoSize: 0, ctime: 1700000000 },
    appName: 'com.tencent.miniapp_01',
    appView: 'view_8C8E89B49BE609866298ADDFF2DBABA4',
    desc: '哔哩哔哩',
    metaData: {
        detail_1: {
            appid: '1109937557',
            title: '哔哩哔哩',
            desc: '视频介绍',
            url: 'm.q.qq.com/a/s/abcdef',
            qqdocurl: 'https://www.bilibili.com/video/BV1GJ411x7h7',
            scene: 1036,
        },
    },
};

function packResponse(body: Uint8Array) {
    return {
        success: true,
        gotResponse: true,
        errorCode: 0,
        errorMessage: '',
        responseData: Buffer.from(body),
    };
}

describe('apis/misc', () => {
    it('translateEn2Zh returns dstWords when present', async () => {
        const bridge = mockBridge();
        bridge.sendRawPacket.mockResolvedValueOnce(
            packResponse(
                protobuf_encode<OidbBase<Oidb0x990Resp>>({
                    body: { translateResp: { dstWords: ['你好', '世界'] } } as any,
                }),
            ),
        );
        const out = await new MiscApi(bridge as any).translateEn2Zh(['hello', 'world']);
        expect(out).toEqual(['你好', '世界']);
    });

    it('translateEn2Zh throws on empty response', async () => {
        const bridge = mockBridge();
        bridge.sendRawPacket.mockResolvedValueOnce(
            packResponse(protobuf_encode<OidbBase<Oidb0x990Resp>>({ body: {} })),
        );
        await expect(new MiscApi(bridge as any).translateEn2Zh(['hello'])).rejects.toThrow(/empty/);
    });

    it('getMiniAppArk rejects unsupported types', async () => {
        const bridge = mockBridge();
        await expect(
            new MiscApi(bridge as any).getMiniAppArk('youtube', 't', 'd', 'p', 'u'),
        ).rejects.toThrow(/unsupported type/);
    });

    it('getMiniAppArk rejects custom type without appId', async () => {
        const bridge = mockBridge();
        await expect(
            new MiscApi(bridge as any).getMiniAppArk({
                type: 'custom',
                title: 't',
                desc: 'd',
                picUrl: 'https://example.com/p.jpg',
                jumpUrl: 'pages/index/index',
            }),
        ).rejects.toThrow(/appId is required/);
    });

    it('getMiniAppArk routes to LightAppSvc with the encoded body', async () => {
        const bridge = mockBridge({
            sendRawPacket: vi.fn(async () => ({
                success: true,
                gotResponse: true,
                errorCode: 0,
                errorMessage: '',
                responseData: null,
            })) as any,
        });
        await expect(
            new MiscApi(bridge as any).getMiniAppArk('bili', 't', 'd', 'p', 'u'),
        ).rejects.toThrow();
        expect(bridge.sendRawPacket).toHaveBeenCalledOnce();
        expect(bridge.sendRawPacket.mock.calls[0]![0]).toBe(
            'LightAppSvc.mini_app_share.AdaptShareInfo',
        );
    });

    it('getMiniAppArk encodes Bilibili OpenSDK scene=3 + appidRich + uint32 seconds and omits legacy refer fields', async () => {
        const bridge = mockBridge();
        bridge.sendRawPacket.mockResolvedValueOnce(packMiniAppResponse(SAMPLE_RAW_ARK));

        const out = await new MiscApi(bridge as any).getMiniAppArk({
            type: 'bili',
            title: '示例标题',
            desc: 'UP主 · 示例简介',
            picUrl: 'https://i0.hdslb.com/bfs/archive/cover.jpg',
            jumpUrl: 'pages/video/video?bvid=BV1GJ411x7h7',
            webUrl: 'https://www.bilibili.com/video/BV1GJ411x7h7',
            // Legacy millisecond bigint input should normalize cleanly to Unix seconds.
            time: 1735000000000n,
        });

        expect(out).toEqual({
            data: {
                ver: SAMPLE_RAW_ARK.ver,
                prompt: SAMPLE_RAW_ARK.prompt,
                config: SAMPLE_RAW_ARK.config,
                needShareCallBack: false,
                app: SAMPLE_RAW_ARK.appName,
                view: SAMPLE_RAW_ARK.appView,
                meta: SAMPLE_RAW_ARK.metaData,
            },
        });
        expect((out.data as Record<string, unknown>).miniappShareOrigin).toBeUndefined();
        expect((out.data as Record<string, unknown>).miniappOpenRefer).toBeUndefined();

        const [cmd, rawBytes] = bridge.sendRawPacket.mock.calls[0]!;
        expect(cmd).toBe('LightAppSvc.mini_app_share.AdaptShareInfo');

        const decoded = protobuf_decode<MiniAppShareReq>(rawBytes);
        expect(decoded.sdkVersion).toBe(MINI_APP_DEFAULT_SDK_ID);
        expect(decoded.body).toMatchObject({
            appid: '1109937557',
            title: '示例标题',
            desc: 'UP主 · 示例简介',
            time: 1735000000,
            scene: 3,
            templateType: 1,
            businessType: 0,
            picUrl: 'https://i0.hdslb.com/bfs/archive/cover.jpg',
            jumpUrl: 'pages/video/video?bvid=BV1GJ411x7h7',
            verType: 3,
            shareType: 0,
            withShareTicket: 0,
            webURL: 'https://www.bilibili.com/video/BV1GJ411x7h7',
            appidRich: '100951776',
        });

        // Verify exact wire-level tags and types on outer MiniAppShareReq and inner body.
        const outerWire = readWireFields(rawBytes);
        const bodyField = outerWire.find((f) => f.fieldNumber === 4 && f.wireType === 2);
        expect(outerWire.find((f) => f.fieldNumber === 2 && f.wireType === 2)).toBeDefined();
        expect(bodyField?.bytes).toBeInstanceOf(Uint8Array);

        const bodyWire = readWireFields(bodyField!.bytes!);
        const byTag = new Map(bodyWire.map((f) => [f.fieldNumber, f]));
        const utf8 = (tag: number) => new TextDecoder().decode(byTag.get(tag)!.bytes!);

        expect(byTag.get(1)?.wireType).toBe(2); // extInfo submessage
        expect(utf8(2)).toBe('1109937557'); // appid
        expect(utf8(3)).toBe('示例标题'); // title
        expect(utf8(4)).toBe('UP主 · 示例简介'); // desc
        expect(byTag.get(5)).toMatchObject({ wireType: 0, varint: 1735000000n }); // time (uint32 seconds)
        expect(byTag.get(6)).toMatchObject({ wireType: 0, varint: 3n }); // scene = 3 (OpenSDK)
        expect(byTag.get(7)).toMatchObject({ wireType: 0, varint: 1n }); // templateType = 1
        expect(byTag.get(8)).toMatchObject({ wireType: 0, varint: 0n }); // businessType = 0 (explicit)
        expect(utf8(9)).toBe('https://i0.hdslb.com/bfs/archive/cover.jpg'); // picUrl
        expect(utf8(11)).toBe('pages/video/video?bvid=BV1GJ411x7h7'); // jumpUrl
        expect(byTag.get(12)).toBeUndefined(); // server fills official OpenSDK icon when omitted
        expect(byTag.get(13)).toMatchObject({ wireType: 0, varint: 3n }); // verType = 3 (ONLINE)
        expect(byTag.get(14)).toMatchObject({ wireType: 0, varint: 0n }); // shareType = 0 (explicit)
        expect(byTag.get(15)).toBeUndefined(); // no stale hardcoded versionId
        expect(byTag.get(16)).toMatchObject({ wireType: 0, varint: 0n }); // withShareTicket = 0 (explicit)
        expect(utf8(17)).toBe('https://www.bilibili.com/video/BV1GJ411x7h7'); // webURL
        expect(utf8(18)).toBe('100951776'); // appidRich (Bilibili OpenSDK AppID)
        expect(byTag.get(19)?.wireType).toBe(2); // template submessage
    });

    it('getMiniAppArk falls back from Bilibili scene=3 to scene=1 when server rejects OpenSDK', async () => {
        const bridge = mockBridge();
        const fallbackArk = {
            ...SAMPLE_RAW_ARK,
            metaData: {
                detail_1: {
                    ...SAMPLE_RAW_ARK.metaData.detail_1,
                    scene: 0,
                },
            },
        };
        bridge.sendRawPacket
            .mockResolvedValueOnce(packMiniAppErrorResponse(-100072100n, 'opensdk rejected'))
            .mockResolvedValueOnce(packMiniAppResponse(fallbackArk));

        const out = await new MiscApi(bridge as any).getMiniAppArk({
            type: 'bili',
            title: '哔哩哔哩',
            desc: '降级测试',
            picUrl: 'https://i0.hdslb.com/bfs/archive/cover.jpg',
            jumpUrl: 'pages/video/video?bvid=BV1GJ411x7h7',
            webUrl: 'https://www.bilibili.com/video/BV1GJ411x7h7',
            time: 1735000000,
        });

        expect(bridge.sendRawPacket).toHaveBeenCalledTimes(2);
        const firstDecoded = protobuf_decode<MiniAppShareReq>(
            bridge.sendRawPacket.mock.calls[0]![1],
        );
        const secondDecoded = protobuf_decode<MiniAppShareReq>(
            bridge.sendRawPacket.mock.calls[1]![1],
        );

        expect(firstDecoded.body).toMatchObject({
            scene: 3,
            appidRich: '100951776',
        });
        expect(secondDecoded.body).toMatchObject({
            scene: 1,
            iconUrl:
                'https://miniapp.gtimg.cn/public/appicon/51f90239b78a2e4994c11215f4c4ba15_200.jpg',
            versionId: 'cfc5f7b05b44b5956502edaecf9d2240',
        });
        expect(secondDecoded.body?.appidRich ?? '').toBe('');
        expect((out.data as Record<string, any>).meta.detail_1.scene).toBe(0);
    });

    it('getMiniAppArk surfaces signed negative int64 retCode errors without silent fallback on explicit scene=3', async () => {
        const bridge = mockBridge();
        bridge.sendRawPacket.mockResolvedValueOnce(packMiniAppErrorResponse(-100072100n, ''));

        await expect(
            new MiscApi(bridge as any).getMiniAppArk({
                type: 'bili',
                title: '哔哩哔哩',
                desc: '错误码诊断',
                picUrl: 'https://i0.hdslb.com/bfs/archive/cover.jpg',
                jumpUrl: 'pages/video/video?bvid=BV1GJ411x7h7',
                scene: 3,
                appidRich: '',
            }),
        ).rejects.toThrow(/retCode=-100072100/);

        expect(bridge.sendRawPacket).toHaveBeenCalledOnce();
    });

    it('getMiniAppArk respects explicit scene=1 override on bili preset with fallback icon', async () => {
        const bridge = mockBridge();
        bridge.sendRawPacket.mockResolvedValueOnce(packMiniAppResponse(SAMPLE_RAW_ARK));

        await new MiscApi(bridge as any).getMiniAppArk({
            type: 'bili',
            title: '哔哩哔哩',
            desc: '显式 scene=1',
            picUrl: 'https://i0.hdslb.com/bfs/archive/cover.jpg',
            jumpUrl: 'pages/video/video?bvid=BV1GJ411x7h7',
            scene: 1,
        });

        const [, rawBytes] = bridge.sendRawPacket.mock.calls[0]!;
        const decoded = protobuf_decode<MiniAppShareReq>(rawBytes);
        expect(decoded.body).toMatchObject({
            appid: '1109937557',
            scene: 1,
            iconUrl:
                'https://miniapp.gtimg.cn/public/appicon/51f90239b78a2e4994c11215f4c4ba15_200.jpg',
            versionId: 'cfc5f7b05b44b5956502edaecf9d2240',
        });
        expect(decoded.body?.appidRich ?? '').toBe('');
    });

    it('getMiniAppArk falls back to current Unix seconds when non-finite numeric time is passed', async () => {
        const bridge = mockBridge();
        const beforeSec = Math.floor(Date.now() / 1000);

        for (const badTime of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
            bridge.sendRawPacket.mockResolvedValueOnce(packMiniAppResponse(SAMPLE_RAW_ARK));

            await new MiscApi(bridge as any).getMiniAppArk({
                type: 'bili',
                title: '哔哩哔哩',
                desc: 'non-finite timestamp guard',
                picUrl: 'https://i0.hdslb.com/bfs/archive/cover.jpg',
                jumpUrl: 'pages/video/video?bvid=BV1GJ411x7h7',
                time: badTime,
            });
        }

        const afterSec = Math.floor(Date.now() / 1000);
        expect(bridge.sendRawPacket).toHaveBeenCalledTimes(3);

        for (const call of bridge.sendRawPacket.mock.calls) {
            const decoded = protobuf_decode<MiniAppShareReq>(call[1]);
            expect(decoded.body?.time).toBeGreaterThanOrEqual(beforeSec);
            expect(decoded.body?.time).toBeLessThanOrEqual(afterSec);
        }
    });

    it('getMiniAppArk encodes Weibo preset with https icon, verType=3, versionId, uint32 seconds, and allows overrides', async () => {
        const bridge = mockBridge();
        bridge.sendRawPacket.mockResolvedValueOnce(packMiniAppResponse(SAMPLE_RAW_ARK));

        await new MiscApi(bridge as any).getMiniAppArk(
            'weibo',
            '微博标题',
            '微博简介',
            'https://wx1.sinaimg.cn/pic.jpg',
            'pages/index/index',
            {
                webUrl: 'https://weibo.com/123456',
                versionId: 'custom_weibo_ver_override',
            },
        );

        const [, rawBytes] = bridge.sendRawPacket.mock.calls[0]!;
        const decoded = protobuf_decode<MiniAppShareReq>(rawBytes);
        expect(decoded.body).toMatchObject({
            appid: '1109224783',
            iconUrl: MINI_APP_TEMPLATES.weibo.iconUrl,
            scene: 1,
            templateType: 1,
            businessType: 0,
            verType: 3,
            shareType: 0,
            versionId: 'custom_weibo_ver_override',
            withShareTicket: 0,
            webURL: 'https://weibo.com/123456',
        });
        expect(decoded.body?.iconUrl?.startsWith('https://')).toBe(true);
        expect(decoded.body?.time).toBeGreaterThan(1_000_000_000);
        expect(decoded.body?.time).toBeLessThan(4_294_967_295);

        // Verify default Weibo versionId when not overridden.
        bridge.sendRawPacket.mockResolvedValueOnce(packMiniAppResponse(SAMPLE_RAW_ARK));
        await new MiscApi(bridge as any).getMiniAppArk(
            'weibo',
            't',
            'd',
            'https://wx1.sinaimg.cn/pic.jpg',
            'pages/index/index',
        );
        const [, defaultWeiboBytes] = bridge.sendRawPacket.mock.calls[1]!;
        expect(protobuf_decode<MiniAppShareReq>(defaultWeiboBytes).body?.versionId).toBe(
            'e482a3cc4e574d9b772e96ba6eec9ba2',
        );
    });

    it('getMiniAppArk supports custom OpenSDK mini-app fields, appidRich auto-scene=3, and rawArkData passthrough', async () => {
        const bridge = mockBridge();
        bridge.sendRawPacket.mockResolvedValueOnce(packMiniAppResponse(SAMPLE_RAW_ARK));

        const out = await new MiscApi(bridge as any).getMiniAppArk({
            appId: '1109999999',
            appidRich: '100888888',
            title: '自定义卡片',
            desc: '自定义简介',
            picUrl: 'https://example.com/pic.png',
            vidUrl: 'https://example.com/video.mp4',
            jumpUrl: 'pages/detail/index?id=42',
            webUrl: 'https://example.com/item/42',
            iconUrl: 'https://example.com/icon.png',
            sdkId: 'CUSTOM_SDK_1',
            templateType: 2,
            businessType: 1,
            verType: 3,
            shareType: 1,
            versionId: '0123456789abcdef0123456789abcdef',
            withShareTicket: 1,
            templateId: 'tpl_custom',
            templateData: '{"a":1}',
            rcvOpenId: 'openid_target',
            rawArkData: true,
        });

        expect(out).toEqual({ data: SAMPLE_RAW_ARK });

        const [, rawBytes] = bridge.sendRawPacket.mock.calls[0]!;
        const decoded = protobuf_decode<MiniAppShareReq>(rawBytes);
        expect(decoded.sdkVersion).toBe('CUSTOM_SDK_1');
        expect(decoded.body).toMatchObject({
            appid: '1109999999',
            appidRich: '100888888',
            title: '自定义卡片',
            desc: '自定义简介',
            scene: 3,
            templateType: 2,
            businessType: 1,
            picUrl: 'https://example.com/pic.png',
            vidUrl: 'https://example.com/video.mp4',
            jumpUrl: 'pages/detail/index?id=42',
            iconUrl: 'https://example.com/icon.png',
            verType: 3,
            shareType: 1,
            versionId: '0123456789abcdef0123456789abcdef',
            withShareTicket: 1,
            webURL: 'https://example.com/item/42',
            template: {
                templateId: 'tpl_custom',
                templateData: '{"a":1}',
            },
            rcvOpenId: 'openid_target',
        });
    });

    it('clickInlineKeyboardButton returns shaped result', async () => {
        const bridge = mockBridge();
        bridge.sendRawPacket.mockResolvedValueOnce(
            packResponse(
                protobuf_encode<OidbBase<Oidb0x112eResp>>({
                    body: { result: 1, errMsg: 'ok', promptText: 'hi' } as any,
                }),
            ),
        );
        const out = await new MiscApi(bridge as any).clickInlineKeyboardButton(
            1,
            2,
            'btn',
            'data',
            100,
        );
        expect(out).toMatchObject({ result: 1, errMsg: 'ok', promptText: 'hi', status: 0 });
    });

    it('sendGroupSign dispatches to 0xEB7_1 (uppercase preserved)', async () => {
        const bridge = mockBridge();
        await new MiscApi(bridge as any).sendGroupSign(12345);
        const [cmd] = bridge.sendRawPacket.mock.calls[0]!;
        // **Important**: this cmd keeps the historic UPPERCASE EB7 wire
        // name. Default scheme would emit lowercase; the namespace
        // overrides `wireName` to preserve byte-equality with NTQQ wire.
        expect(cmd).toBe('OidbSvcTrpcTcp.0xEB7_1');
    });
});
