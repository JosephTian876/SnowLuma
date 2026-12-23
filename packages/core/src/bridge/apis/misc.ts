import type { JsonObject, JsonValue } from '@snowluma/common/json';
import type { MiniAppShareReq, MiniAppShareResp } from '@snowluma/proto-defs/oidb-actions/base';
import { protobuf_decode, protobuf_encode } from '@snowluma/proton';
import type { BridgeContext } from '../bridge-context';
// Migrated OIDB cmds — facade methods are one-line forwarders.
import { ClickInlineKeyboardButton } from '@snowluma/protocol/oidb-services/misc/click-inline-keyboard-button';
import { SendGroupSign } from '@snowluma/protocol/oidb-services/misc/send-group-sign';
import { TranslateEnToZh } from '@snowluma/protocol/oidb-services/misc/translate-en-to-zh';
import { RequestDbKey } from '@snowluma/protocol/oidb-services/misc/request-decrypt-key';
import { ImageOcr, type OcrResult } from '@snowluma/protocol/oidb-services/misc/image-ocr';

export type MiniAppPresetType = 'bili' | 'weibo';

export interface MiniAppTemplate {
    sdkId: string;
    appId: string;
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

export const MINI_APP_TEMPLATES: Readonly<Record<MiniAppPresetType, Readonly<MiniAppTemplate>>> = {
    bili: {
        sdkId: MINI_APP_DEFAULT_SDK_ID,
        appId: '1109937557',
        iconUrl: 'https://miniapp.gtimg.cn/public/appicon/51f90239b78a2e4994c11215f4c4ba15_200.jpg',
        scene: 1,
        templateType: 1,
        businessType: 0,
        verType: 3,
        shareType: 0,
        versionId: 'cfc5f7b05b44b5956502edaecf9d2240',
        withShareTicket: 0,
    },
    weibo: {
        sdkId: MINI_APP_DEFAULT_SDK_ID,
        appId: '1109224783',
        iconUrl: 'https://miniapp.gtimg.cn/public/appicon/35bbb44dc68e65194cfacfb206b8f1f7_200.jpg',
        scene: 1,
        templateType: 1,
        businessType: 0,
        verType: 3,
        shareType: 0,
        versionId: 'e482a3cc4e574d9b772e96ba6eec9ba2',
        withShareTicket: 0,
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
    time?: bigint;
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
    time: bigint;
    rawArkData: boolean;
}

function isMiniAppPreset(value: string): value is MiniAppPresetType {
    return value === 'bili' || value === 'weibo';
}

function resolveMiniAppRequest(options: MiniAppArkOptions): ResolvedMiniAppRequest {
    const resolvedType = options.type || (options.appId ? 'custom' : 'bili');
    let base: Readonly<MiniAppTemplate>;

    if (isMiniAppPreset(resolvedType)) {
        base = MINI_APP_TEMPLATES[resolvedType];
    } else if (resolvedType === 'custom') {
        if (!options.appId) {
            throw new Error('appId is required for custom mini app type');
        }

        base = {
            sdkId: MINI_APP_DEFAULT_SDK_ID,
            appId: options.appId,
            iconUrl: '',
            scene: 1,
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

    return {
        sdkId: options.sdkId || base.sdkId,
        appId: options.appId || base.appId,
        iconUrl: options.iconUrl ?? base.iconUrl,
        scene: options.scene ?? base.scene,
        templateType: options.templateType ?? base.templateType,
        businessType: options.businessType ?? base.businessType,
        verType: options.verType ?? base.verType,
        shareType: options.shareType ?? base.shareType,
        versionId: options.versionId ?? base.versionId,
        withShareTicket: options.withShareTicket ?? base.withShareTicket,
        title: options.title,
        desc: options.desc,
        picUrl: options.picUrl,
        jumpUrl: options.jumpUrl,
        webUrl: options.webUrl ?? '',
        vidUrl: options.vidUrl ?? '',
        templateId: options.templateId ?? '',
        templateData: options.templateData ?? '',
        time: options.time ?? BigInt(Date.now()),
        rawArkData: Boolean(options.rawArkData),
    };
}

export class MiscApi {
    constructor(private readonly ctx: BridgeContext) {}

    translateEn2Zh(words: string[]): Promise<string[]> {
        return TranslateEnToZh.invoke(this.ctx, { words });
    }

    ocrImage(imageUrl: string): Promise<OcrResult> {
        return ImageOcr.invoke(this.ctx, { imageUrl });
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
                appidRich: new Uint8Array(0),
                template: {
                    templateId: req.templateId,
                    templateData: req.templateData,
                },
                field20: '',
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
        const jsonStr = decoded?.body?.jsonStr;

        if (!jsonStr) {
            throw new Error(
                decoded?.msg
                    ? `mini app share json empty: ${decoded.msg}`
                    : 'mini app share json empty',
            );
        }

        const parsed = JSON.parse(jsonStr) as Record<
            string,
            JsonObject | string | number | boolean | null
        >;

        if (req.rawArkData) {
            return { data: parsed };
        }

        return {
            data: {
                ver: parsed.ver,
                prompt: parsed.prompt,
                config: parsed.config,
                app: parsed.appName,
                view: parsed.appView,
                meta: parsed.metaData,
                miniappShareOrigin: 3,
                miniappOpenRefer: '10002',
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
