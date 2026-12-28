import { describe, expect, it } from 'vitest';
import type { PushMsg } from '@snowluma/proto-defs/message';
import type { OidbBase, OidbSvcTrpcTcp0xFE7_3Response } from '@snowluma/proto-defs/oidb';
import { protobuf_encode } from '@snowluma/proton';
import { decodeGroupMemberCard } from '../src/group-member-card';
import { IdentityService } from '../src/identity-service';
import type { GroupMemberInfo } from '../src/qq-info';
import { MSG_PUSH_CMD, parseMsgPushOrThrow } from '../src/msg-push';
import { FetchGroupMemberListPage } from '../src/oidb-services/contacts/fetch-group-member-list-page';

const groupId = 42;
const uin = 123;
const hex = (s: string) => Buffer.from(s, 'hex');

async function fetchMember(card: Uint8Array) {
    const responseData = Buffer.from(
        protobuf_encode<OidbBase<OidbSvcTrpcTcp0xFE7_3Response>>({
            body: {
                members: [
                    { uin: { uin }, memberName: 'nickname', memberCard: { memberCard: card } },
                ],
            },
        }),
    );
    const page = await FetchGroupMemberListPage.invoke(
        {
            sendRawPacket: async () => ({
                success: true,
                gotResponse: true,
                errorCode: 0,
                errorMessage: '',
                responseData,
            }),
        },
        { groupId, token: '' },
    );
    return page.members[0]!;
}

function push(identity: IdentityService, card: Uint8Array, memberCardType?: number) {
    const body = protobuf_encode<PushMsg>({
        message: {
            responseHead: {
                fromUin: uin,
                grp: { groupUin: groupId, memberCard: card, memberCardType },
            },
            contentHead: { msgType: 82, sequence: 1 },
            body: { richText: { elems: [{ text: { str: 'hello' } }] } },
        },
    });
    return parseMsgPushOrThrow(
        {
            pid: 0,
            uin: '10001',
            serviceCmd: MSG_PUSH_CMD,
            seqId: 1,
            retCode: 0,
            fromClient: false,
            body,
        },
        identity,
    )[0];
}

function withCachedMember(member: GroupMemberInfo) {
    const identity = IdentityService.memory('10001');
    identity.rememberGroups([
        {
            groupId,
            groupName: 'group',
            remark: '',
            memberCount: 1,
            memberMax: 10,
            members: new Map(),
        },
    ]);
    identity.rememberGroupMembers(groupId, [member]);
    return identity;
}

describe('group member card wire formats', () => {
    it.each([
        // Both #646 samples, with unrelated names of the same UTF-8 byte length.
        [
            '测试昵称',
            Buffer.concat([
                hex('0a0e120c'),
                Buffer.from('测试昵称'),
                hex('0a090a0724c7bfc4801a100a090a0724c7bfc4801a111000'),
            ]),
        ],
        [
            '三字名',
            Buffer.concat([
                hex('0a0b1209'),
                Buffer.from('三字名'),
                hex('0a090a0724c3bfc48011221000'),
            ]),
        ],
        // Reordered outer fields, multiple text parts and a control part containing a text field.
        ['甲乙', hex('10000a051203e794b20a080a01ff1203e581870a070a001203e581870a051203e4b999')],
        ['🌙', hex('0a041202f09f0a0412028c99')], // A UTF-8 code point split between text parts.
        [' 普通🌙 ', Buffer.from(' 普通🌙 ')],
    ] as const)(
        'decodes %s in the roster and in pushes with or without a cached member',
        async (name, card) => {
            const member = await fetchMember(card);
            expect(member.card).toBe(name);
            const identity = IdentityService.memory('10001');
            expect(push(identity, card)).toMatchObject({ senderNick: name, senderCard: '' });
            const cached = withCachedMember({ ...member, card: 'outdated' });
            expect(push(cached, card)).toMatchObject({
                senderNick: 'nickname',
                senderCard: name,
            });
        },
    );

    it('treats a control-only card as empty even when a previous card was cached', async () => {
        const control = hex('0a030a01ff1000');
        const member = await fetchMember(control);
        expect(member.card).toBe('');
        expect(push(withCachedMember({ ...member, card: 'outdated' }), control)).toMatchObject({
            senderNick: 'nickname',
            senderCard: '',
        });
    });

    it('keeps explicitly literal nicknames separate from the cached group card', async () => {
        const literal = '\n\t!abcdefgh'; // also a valid envelope containing an unknown fixed64 field
        const identity = withCachedMember(await fetchMember(Buffer.from('existing card')));
        expect(push(identity, Buffer.from(literal), 2)).toMatchObject({
            senderNick: literal,
            senderCard: 'existing card',
        });
    });

    it('isolates unreadable roster member cards without aborting the group page and still delivers messages', async () => {
        const damaged = hex('0a051202ff00');
        const controlChars = Buffer.from('bad\x07card\x01');
        expect(() => decodeGroupMemberCard(damaged)).toThrow('group card');
        expect(() => decodeGroupMemberCard(controlChars)).toThrow('binary control characters');

        // A single malformed/binary card in a group page must isolate to card='' instead of aborting sibling members.
        const responseData = Buffer.from(
            protobuf_encode<OidbBase<OidbSvcTrpcTcp0xFE7_3Response>>({
                body: {
                    groupUin: groupId,
                    members: [
                        {
                            uin: { uin: 101 },
                            memberName: 'healthy-before',
                            memberCard: { memberCard: Buffer.from('ValidCardA') },
                        },
                        {
                            uin: { uin: 102 },
                            memberName: 'broken-utf8',
                            memberCard: { memberCard: damaged },
                        },
                        {
                            uin: { uin: 103 },
                            memberName: 'binary-ctrl',
                            memberCard: { memberCard: controlChars },
                        },
                        {
                            uin: { uin: 104 },
                            memberName: 'healthy-after',
                            memberCard: { memberCard: Buffer.from('ValidCardB') },
                        },
                        {
                            uin: { uin: 105 },
                            memberName: 'healthy-unicode',
                            memberCard: { memberCard: Buffer.from('星光测试🌙👨‍👩‍👧') },
                        },
                    ],
                },
            }),
        );
        const page = await FetchGroupMemberListPage.invoke(
            {
                sendRawPacket: async () => ({
                    success: true,
                    gotResponse: true,
                    errorCode: 0,
                    errorMessage: '',
                    responseData,
                }),
            },
            { groupId, token: '' },
        );
        expect(
            page.members.map((m) => ({ uin: m.uin, nickname: m.nickname, card: m.card })),
        ).toEqual([
            { uin: 101, nickname: 'healthy-before', card: 'ValidCardA' },
            { uin: 102, nickname: 'broken-utf8', card: '' },
            { uin: 103, nickname: 'binary-ctrl', card: '' },
            { uin: 104, nickname: 'healthy-after', card: 'ValidCardB' },
            { uin: 105, nickname: 'healthy-unicode', card: '星光测试🌙👨‍👩‍👧' },
        ]);

        const identity = withCachedMember(await fetchMember(Buffer.from('existing card')));
        expect(push(identity, damaged)).toMatchObject({
            senderNick: 'nickname',
            senderCard: 'existing card',
            elements: [{ type: 'text', text: 'hello' }],
        });
    });
});
