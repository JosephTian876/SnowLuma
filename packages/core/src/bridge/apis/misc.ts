import type { JsonObject, JsonValue } from '@snowluma/common/json';
import { createLogger } from '@snowluma/common/logger';
import type { MiniAppShareReq, MiniAppShareResp } from '@snowluma/proto-defs/oidb-actions/base';
import { protobuf_decode, protobuf_encode } from '@snowluma/proton';
import type { BridgeContext } from '../bridge-context';
// Migrated OIDB cmds — facade methods are one-line forwarders.
import { ClickInlineKeyboardButton } from '@snowluma/protocol/oidb-services/misc/click-inline-keyboard-button';
import { SendGroupSign } from '@snowluma/protocol/oidb-services/misc/send-group-sign';
import { TranslateEnToZh } from '@snowluma/protocol/oidb-services/misc/translate-en-to-zh';
import { RequestDbKey } from '@snowluma/protocol/oidb-services/misc/request-decrypt-key';
import { ImageOcr, type OcrResult } from '@snowluma/protocol/oidb-services/misc/image-ocr';

const log = createLogger('Bridge.Misc');

export type MiniAppPresetType = 'bili' | 'weibo';

export interface MiniAppTemplate {
    sdkId: string;
    appId: string;
    appidRich: string;
    iconUrl: string;
    scene: number;
    templateType: number;
    businessType: number;
    verType: number;
    shareType: number;
    versionId: string;
    withShareTicket: number;
}

export const MINI_APP_DEFAULT_SDK_ID = 'V1_PC_MINISDK_99.99.99_1_APP_A';
export const MINI_APP_DEFAULT_SHARE_SCENE = 1;
export const MINI_APP_OPENSDK_SHARE_SCENE = 3;

const BILI_FALLBACK_ICON_URL =
    'https://miniapp.gtimg.cn/public/appicon/51f90239b78a2e4994c11215f4c4ba15_200.jpg';
const BILI_FALLBACK_VERSION_ID = 'cfc5f7b05b44b5956502edaecf9d2240';
const MAX_UINT32 = 0xffff_ffff;

interface MiniAppOpenSdkFallback {
    iconUrl: string;
    versionId: string;
}

export const MINI_APP_TEMPLATES: Readonly<Record<MiniAppPresetType, Readonly<MiniAppTemplate>>> = {
    bili: {
        sdkId: MINI_APP_DEFAULT_SDK_ID,
        appId: '1109937557',
        appidRich: '100951776',
        iconUrl: '',
        scene: MINI_APP_OPENSDK_SHARE_SCENE,
        templateType: 1,
        businessType: 0,
        verType: 3,
        shareType: 0,
        versionId: '',
        withShareTicket: 0,
    },
    weibo: {
        sdkId: MINI_APP_DEFAULT_SDK_ID,
        appId: '1109224783',
        appidRich: '',
        iconUrl: 'https://miniapp.gtimg.cn/public/appicon/35bbb44dc68e65194cfacfb206b8f1f7_200.jpg',
        scene: MINI_APP_DEFAULT_SHARE_SCENE,
        templateType: 1,
        businessType: 0,
        verType: 3,
        shareType: 0,
        versionId: 'e482a3cc4e574d9b772e96ba6eec9ba2',
        withShareTicket: 0,
    },
};

const MINI_APP_OPENSDK_FALLBACKS: Readonly<
    Partial<Record<MiniAppPresetType, Readonly<MiniAppOpenSdkFallback>>>
> = {
    bili: {
        iconUrl: BILI_FALLBACK_ICON_URL,
        versionId: BILI_FALLBACK_VERSION_ID,
    },
};

export interface MiniAppArkOptions {
    /** Preset template (`bili` | `weibo`) or `custom` (also inferred when `appId` is passed without `type`). */
    type?: string;
    title: string;
    desc: string;
    picUrl: string;
    jumpUrl: string;
    webUrl?: string;
    rawArkData?: boolean;
    sdkId?: string;
    appId?: string;
    /** QQ OpenSDK app id (tag 18 `appidRich`, e.g. `"100951776"` for Bilibili). */
    appidRich?: string;
    iconUrl?: string;
    scene?: number;
    templateType?: number;
    businessType?: number;
    verType?: number;
    shareType?: number;
    versionId?: string;
    withShareTicket?: number;
    vidUrl?: string;
    templateId?: string;
    templateData?: string;
    rcvOpenId?: string;
    /** Unix timestamp in seconds (legacy ms values > uint32 max are normalized to seconds). */
    time?: number | bigint;
}

type MiniAppExtraOptions = Omit<
    MiniAppArkOptions,
    'type' | 'title' | 'desc' | 'picUrl' | 'jumpUrl'
>;

interface ResolvedMiniAppRequest extends MiniAppTemplate {
    title: string;
    desc: string;
    picUrl: string;
    jumpUrl: string;
    webUrl: string;
    vidUrl: string;
    templateId: string;
    templateData: string;
    rcvOpenId: string;
    time: number;
    rawArkData: boolean;
    openSdkFallback?: ResolvedMiniAppRequest;
}

class MiniAppShareServerError extends Error {
    constructor(
        message: string,
        readonly retCode: bigint,
        readonly serverMsg: string,
    ) {
        super(message);
        this.name = 'MiniAppShareServerError';
    }
}

function isMiniAppPreset(value: string): value is MiniAppPresetType {
    return value === 'bili' || value === 'weibo';
}

function normalizeMiniAppTimestampSeconds(time?: number | bigint): number {
    if (time === undefined || (typeof time === 'number' && !Number.isFinite(time))) {
        return Math.floor(Date.now() / 1000) >>> 0;
    }

    const raw = typeof time === 'bigint' ? time : BigInt(Math.trunc(time));

    if (raw < 0n) {
        return 0;
    }

    // Legacy callers may pass 13-digit ms timestamps; convert to Unix seconds so
    // protobuf uint32 encoding does not truncate the value.
    const seconds = raw > BigInt(MAX_UINT32) ? raw / 1000n : raw;
    return Number(seconds > BigInt(MAX_UINT32) ? BigInt(MAX_UINT32) : seconds) >>> 0;
}

function resolveMiniAppRequest(options: MiniAppArkOptions): ResolvedMiniAppRequest {
    const resolvedType = options.type || (options.appId ? 'custom' : 'bili');
    let base: Readonly<MiniAppTemplate>;
    let presetFallback: Readonly<MiniAppOpenSdkFallback> | undefined;

    if (isMiniAppPreset(resolvedType)) {
        base = MINI_APP_TEMPLATES[resolvedType];
        presetFallback = MINI_APP_OPENSDK_FALLBACKS[resolvedType];
    } else if (resolvedType === 'custom') {
        if (!options.appId) {
            throw new Error('appId is required for custom mini app type');
        }

        base = {
            sdkId: MINI_APP_DEFAULT_SDK_ID,
            appId: options.appId,
            appidRich: '',
            iconUrl: '',
            scene: MINI_APP_DEFAULT_SHARE_SCENE,
            templateType: 1,
            businessType: 0,
            verType: 3,
            shareType: 0,
            versionId: '',
            withShareTicket: 0,
        };
    } else {
        throw new Error(`unsupported type: ${resolvedType}, only support bili, weibo, and custom`);
    }

    const hasExplicitScene = options.scene !== undefined;
    const hasExplicitAppidRich = options.appidRich !== undefined;

    let appidRich: string;
    let scene: number;

    if (
        presetFallback &&
        hasExplicitScene &&
        options.scene !== MINI_APP_OPENSDK_SHARE_SCENE &&
        !hasExplicitAppidRich
    ) {
        // Caller explicitly opted out of OpenSDK scene=3; drop the preset appidRich.
        appidRich = '';
        scene = options.scene!;
    } else if (
        presetFallback &&
        hasExplicitAppidRich &&
        options.appidRich === '' &&
        !hasExplicitScene
    ) {
        // Caller explicitly cleared appidRich; use standard scene=1 instead of an invalid scene=3.
        appidRich = '';
        scene = MINI_APP_DEFAULT_SHARE_SCENE;
    } else {
        appidRich = options.appidRich ?? base.appidRich;
        scene = options.scene ?? (appidRich ? MINI_APP_OPENSDK_SHARE_SCENE : base.scene);
    }

    const useFallbackDefaults = Boolean(presetFallback && scene !== MINI_APP_OPENSDK_SHARE_SCENE);

    const primary: ResolvedMiniAppRequest = {
        sdkId: options.sdkId || base.sdkId,
        appId: options.appId || base.appId,
        appidRich,
        iconUrl: options.iconUrl ?? (useFallbackDefaults ? presetFallback!.iconUrl : base.iconUrl),
        scene,
        templateType: options.templateType ?? base.templateType,
        businessType: options.businessType ?? base.businessType,
        verType: options.verType ?? base.verType,
        shareType: options.shareType ?? base.shareType,
        versionId:
            options.versionId ?? (useFallbackDefaults ? presetFallback!.versionId : base.versionId),
        withShareTicket: options.withShareTicket ?? base.withShareTicket,
        title: options.title,
        desc: options.desc,
        picUrl: options.picUrl,
        jumpUrl: options.jumpUrl,
        webUrl: options.webUrl ?? '',
        vidUrl: options.vidUrl ?? '',
        templateId: options.templateId ?? '',
        templateData: options.templateData ?? '',
        rcvOpenId: options.rcvOpenId ?? '',
        time: normalizeMiniAppTimestampSeconds(options.time),
        rawArkData: Boolean(options.rawArkData),
    };

    if (
        presetFallback &&
        !hasExplicitScene &&
        !hasExplicitAppidRich &&
        primary.scene === MINI_APP_OPENSDK_SHARE_SCENE &&
        primary.appidRich !== ''
    ) {
        primary.openSdkFallback = {
            ...primary,
            scene: MINI_APP_DEFAULT_SHARE_SCENE,
            appidRich: '',
            iconUrl: options.iconUrl ?? presetFallback.iconUrl,
            versionId: options.versionId ?? presetFallback.versionId,
            openSdkFallback: undefined,
        };
    }

    return primary;
}

export class MiscApi {
    constructor(private readonly ctx: BridgeContext) {}

    translateEn2Zh(words: string[]): Promise<string[]> {
        return TranslateEnToZh.invoke(this.ctx, { words });
    }

    ocrImage(imageUrl: string): Promise<OcrResult> {
        return ImageOcr.invoke(this.ctx, { imageUrl });
    }

    private async requestMiniAppShare(
        req: ResolvedMiniAppRequest,
    ): Promise<Record<string, JsonObject | string | number | boolean | null>> {
        const request = protobuf_encode<MiniAppShareReq>({
            sdkVersion: req.sdkId,
            body: {
                extInfo: { field2: new Uint8Array(0) },
                appid: req.appId,
                title: req.title,
                desc: req.desc,
                time: req.time,
                scene: req.scene,
                templateType: req.templateType,
                businessType: req.businessType,
                picUrl: req.picUrl,
                vidUrl: req.vidUrl,
                jumpUrl: req.jumpUrl,
                iconUrl: req.iconUrl,
                verType: req.verType,
                shareType: req.shareType,
                versionId: req.versionId,
                withShareTicket: req.withShareTicket,
                webURL: req.webUrl,
                appidRich: req.appidRich,
                template: {
                    templateId: req.templateId,
                    templateData: req.templateData,
                },
                rcvOpenId: req.rcvOpenId,
            },
        });

        const result = await this.ctx.sendRawPacket(
            'LightAppSvc.mini_app_share.AdaptShareInfo',
            request,
        );

        if (!result.success || !result.responseData) {
            throw new Error(result.errorMessage || 'get mini app ark failed');
        }

        const decoded = protobuf_decode<MiniAppShareResp>(result.responseData);
        const retCode = decoded?.retCode ?? 0n;
        const serverMsg = decoded?.msg ?? '';
        const jsonStr = decoded?.body?.jsonStr;

        if (retCode !== 0n) {
            throw new MiniAppShareServerError(
                serverMsg
                    ? `mini app share failed (retCode=${retCode}): ${serverMsg}`
                    : `mini app share failed (retCode=${retCode})`,
                retCode,
                serverMsg,
            );
        }

        if (!jsonStr) {
            throw new MiniAppShareServerError(
                serverMsg ? `mini app share json empty: ${serverMsg}` : 'mini app share json empty',
                retCode,
                serverMsg,
            );
        }

        try {
            return JSON.parse(jsonStr) as Record<
                string,
                JsonObject | string | number | boolean | null
            >;
        } catch (error) {
            throw new MiniAppShareServerError(
                `mini app share json parse failed: ${error instanceof Error ? error.message : String(error)}`,
                retCode,
                serverMsg,
            );
        }
    }

    getMiniAppArk(options: MiniAppArkOptions): Promise<JsonObject>;
    getMiniAppArk(
        type: string,
        title: string,
        desc: string,
        picUrl: string,
        jumpUrl: string,
        options?: MiniAppExtraOptions,
    ): Promise<JsonObject>;
    async getMiniAppArk(
        typeOrOptions: string | MiniAppArkOptions,
        title = '',
        desc = '',
        picUrl = '',
        jumpUrl = '',
        options?: MiniAppExtraOptions,
    ): Promise<JsonObject> {
        const req = resolveMiniAppRequest(
            typeof typeOrOptions === 'string'
                ? { ...options, type: typeOrOptions, title, desc, picUrl, jumpUrl }
                : typeOrOptions,
        );

        let parsed: Record<string, JsonObject | string | number | boolean | null>;

        try {
            parsed = await this.requestMiniAppShare(req);
        } catch (error) {
            if (!req.openSdkFallback || !(error instanceof MiniAppShareServerError)) {
                throw error;
            }

            log.warn(
                'mini-app OpenSDK share rejected (appId=%s appidRich=%s scene=%d retCode=%s msg=%s); falling back to scene=%d',
                req.appId,
                req.appidRich,
                req.scene,
                error.retCode.toString(),
                error.serverMsg,
                req.openSdkFallback.scene,
            );
            parsed = await this.requestMiniAppShare(req.openSdkFallback);
        }

        if (req.rawArkData) {
            return { data: parsed };
        }

        return {
            data: {
                ver: parsed.ver,
                prompt: parsed.prompt,
                config: parsed.config,
                needShareCallBack:
                    typeof parsed.needShareCallBack === 'boolean'
                        ? parsed.needShareCallBack
                        : false,
                app: parsed.appName,
                view: parsed.appView,
                meta: parsed.metaData,
            },
        };
    }

    clickInlineKeyboardButton(
        groupId: number,
        botAppid: number,
        buttonId: string,
        callbackData: string,
        msgSeq: number,
    ): Promise<JsonValue> {
        return ClickInlineKeyboardButton.invoke(this.ctx, {
            groupId,
            botAppid,
            buttonId,
            callbackData,
            msgSeq,
        });
    }

    sendGroupSign(groupId: number): Promise<void> {
        return SendGroupSign.invoke(this.ctx, { groupId });
    }

    async getDecryptKey(dbSalt: string): Promise<string> {
        const result = await RequestDbKey.invoke(this.ctx, { db_salt: dbSalt });

        if (!result.success) {
            throw new Error(
                result.errorMsg || `Failed to get decrypt key (code: ${result.errorCode})`,
            );
        }

        if (!result.dbKey) {
            throw new Error('Decrypt key is empty');
        }

        return result.dbKey;
    }
}
