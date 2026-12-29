# 更新记录

## 2.4.6

### 修复

- 加固 `mergeMessageMedia` 的媒体元数据合并与 32 位 `message_hash` 冲突处理：忽略省略字段并拒绝冲突的 `updateMedia` 覆写，在 `storeMeta` 与 `storeEvent` 中精确检测哈希碰撞（区分私聊 `client_sequence`、清除跨会话残留事件/媒体并原子替换碰撞记录），防止跨会话撤回或媒体串台。
- 群成员列表分页（`0xFE7_3`）引入 `decodeGroupRosterCard` 隔离畸形或含二进制控制字符的成员名片，避免单个异常成员条目导致整组群成员预热中断。
- 将 `HookSession` 接收停滞判定阈值从 `90s + 15s`（`105s`）调整至 `270s + 30s`（`300s`），与空闲 NTQQ `SsoHeartBeat` 心跳周期对齐，避免空闲期误判超时重连，同时保持断连与出站失败检测不受削弱。

## 2.4.5

### 修复

- `get_msg` 现会同步刷新 `file` 文件消息段的群文件与私聊文件下载链接，并在链接变化时同步更新 `raw_message`；刷新失败或超时（5 秒上限）时保留原消息段而不影响消息返回。
- 保护 `resolveRemoteFileUrl` 忽略非正整数 `busId`，避免绕过默认的群文件存储类型回退。
- 修正 `segmentToCQ` 在仅含标准 `file`/`file_id`/`file_size` 字段的文件消息段上序列化 `raw_message` 时丢失名称、大小或 ID 的问题。

## 2.0.0

### 升级

- 最低运行环境升至 Node.js 24。完整版内置 Node.js；Lite、SDK 和 MCP 用户需先升级运行环境。
- 原生接口全面异步化，应用与原生产物需成套更新；请使用对应平台的完整发行包。

### 更新

- 新增本地 QQ 账号识别、进程状态诊断和有序账号通知。
- WebUI 支持暂存更新、重启安装，并保留配置、日志与消息数据。
- 新增群分享链接、空间说说详情与评论分页接口，同步 SDK 类型和 MCP 动作目录。
- 改进合并转发引用预览、群相册评论、SILK 时长和 Highway 节点切换。
- 整理原生调用、SQLite、账号关闭和重连顺序，修复请求取消、订阅和定时器释放。
- 减少 WebUI 空闲轮询，修复反向代理认证与版本比较。

[查看自 v1.14.22 起的完整差异](https://github.com/SnowLuma/SnowLuma/compare/v1.14.22...dev)
