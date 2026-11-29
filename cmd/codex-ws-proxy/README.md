# Codex WebSocket 本机代理

这个小程序给 Codex 提供本机的 OpenAI Responses 地址，并把请求转发到 `new-api` 的 `/v1/responses` WebSocket。这样 Codex 即使选择普通 HTTP 请求，代理到上游仍然只使用 WebSocket。

## 启动

在 `new-api` 目录执行：

```bash
go run ./cmd/codex-ws-proxy \
  -listen 127.0.0.1:28080 \
  -target wss://ai.jizw.net/v1
```

上面两个参数就是默认值，也可以通过 `CODEX_WS_PROXY_LISTEN` 和 `NEW_API_RESPONSES_WS` 环境变量覆盖。`-target` 支持 `http(s)://host/v1`、`ws(s)://host/v1`，也兼容直接填写 `/v1/responses`。

需要排查 Codex 请求时，增加 `-verbose`：

```bash
go run ./cmd/codex-ws-proxy -verbose
```

详细日志使用 `ws_id` 关联同一条连接，时间精度为微秒。`client` 指 Codex 到代理的一端，`upstream` 指代理到 New API 的一端。

- `connection_started`：连接开始，`mode=websocket` 为长连接转发，`mode=http` 为单次 HTTP 转换。
- `dial_finished`：连接 New API 的耗时、握手状态，以及 `upstream_request_id`。优先读取 New API 的 `X-Oneapi-Request-Id`，便于查找请求监控中的父连接；兼容 `X-Request-Id`。
- `first_message`、`message_received`：每一端首条业务消息的时间、消息序号、大小与相邻消息间隔 `gap_ms`。
- `write_started`、`message_sent`：消息发送的起止与耗时；结束时汇总两端成功收发的消息数和字节数。
- `connection_closing`：最先触发关闭的一端、读写阶段、原始关闭码与错误。清理导致的另一端错误不会覆盖这个原因。
- `close_sent`、`close_write_failed`：向另一端传递的关闭码与发送结果。
- `connection_finished`：连接持续时间（`elapsed_ms`）以及两端收发汇总。

日志不输出消息正文、提示词或鉴权请求头；关闭原因属于对端提供的诊断文本，会保留在日志中。业务消息计数不包含 Ping/Pong。代理保持默认的本段心跳回复，不把心跳转发到另一段，也不额外增加空闲超时或自动重连。

WebSocket 模式允许在同一连接上连续发送多次请求。正常的 Close 帧会保留合法关闭码和原因传给另一端；网络异常等无法传递的关闭状态会转换为 `1011`，原始错误仍记录在日志中。HTTP 转换模式每次请求新建连接，响应结束后发送正常关闭帧再关闭连接。

## 实际链路测速

先部署包含本次修改的 **New API 服务端**。新接口为 `GET /v1/network-test`，通过 WebSocket 收发测试数据，沿用现有 API 令牌认证。入口反向代理需要允许这个路径进行 WebSocket Upgrade。

在代理所在电脑上运行：

```bash
./build/codex-ws-proxy -network-test
```

测速使用 `-target` / `NEW_API_RESPONSES_WS` 配置的目标，默认仍是 `wss://ai.jizw.net/v1`。认证优先读取 `CODEX_WS_PROXY_API_KEY`，未设置时读取 `OPENAI_API_KEY`。这里使用 **New API 的访问令牌**，不自动读取 Codex 登录文件，也不把令牌放进 URL 或命令行参数。

如果尚未设置令牌，可以在 macOS 默认的 zsh 中隐藏输入：

```zsh
read -rs 'CODEX_WS_PROXY_API_KEY?请输入 New API 令牌：'
export CODEX_WS_PROXY_API_KEY
printf '\n'
./build/codex-ws-proxy -network-test
unset CODEX_WS_PROXY_API_KEY
```

默认上传和下载各 **1 MiB**，各阶段超时 **60 秒**。可以复现日志中约 249 KB 的请求大小，也可以增加数据量：

```bash
./build/codex-ws-proxy -network-test -test-bytes 249027
./build/codex-ws-proxy -network-test -test-bytes 8388608 -test-timeout 120s
./build/codex-ws-proxy -network-test -target wss://example.com/v1
```

加上 `-test-duration` 后，切换为**同一条 WebSocket 的长连接稳定性测试**：

```bash
./build/codex-ws-proxy -network-test -test-duration 10m
./build/codex-ws-proxy -network-test -test-duration 1h -test-timeout 20s
```

该模式需要部署支持 `new-api.network-stability.v1` 子协议的新服务端。仅部署上一版单次测速接口的服务端需要更新；客户端遇到旧版本会直接提示。`-test-duration` 取值范围为 1 秒～24 小时，默认 `0` 保持原来的单次测速行为。

稳定性模式握手成功后开始计时，**始终使用同一条连接**。每次上传 1 KiB 随机数据，服务端原样回传；客户端检查序号和全部内容一致后，等待 5 秒再发下一次。双向平均数据量约 0.4 KiB/s，10 分钟约 240 KiB，不计协议开销。该模式固定使用小探测包，`-test-bytes` 不影响它；不执行大流量上传下载，也不在间隔中额外发送应用心跳。

每次探测会打印时间、序号、往返耗时。探测间隔中持续读取连接，处理 Ping/Pong 并记录异常关闭。达到总时长、按 Ctrl+C 或连接出现异常时输出汇总，包括：

- 观察起止时间、实际观察时长、连接次数和重连次数。
- 探测成功、失败及主动结束时中止的样本数，以及已完成探测的成功率。
- RTT 最小值、平均值、P95、最大值，以及相邻探测 RTT 的最大变化。
- 最后一次成功确认的时间、已完整校验的数据量；异常时显示失败阶段和关闭码/错误。

`-test-timeout` 在此模式下限制一次探测的等待时间；若剩余总时长更短，会在总时长到达时结束。到时或 Ctrl+C 导致的未完成样本单独标为“中止”，不计作网络失败。连接断开、探测超时或校验失败会停止本次测试，**不会自动重连**，以免把多条连接混作一条稳定连接。Ctrl+C、异常或没有完整样本时以非零状态退出。

RTT 是上传和回传合计的应用层往返耗时，包含 New API 处理及访问权限检查，不是单向延迟或网络丢包率。探测只能反映这些采样时刻的情况；5 秒间隔内的短暂波动可能不会被观察到，也不模拟长时间完全空闲后再发送业务请求。

测速完成后退出，不开启监听端口，也不会重启现有代理服务。`-network-test` 不能与安装、卸载、状态查询参数同时使用。失败时以非零状态退出，不自动重试。

不带 `-test-duration` 时，单次测速输出包括：

- 建连总耗时、DNS+TCP、TLS 和 WebSocket Upgrade 耗时，以及 New API 请求 ID。DNS 和 TCP 合并统计；本机明文测试没有 TLS。
- 单次应用层往返 RTT，用于观察空载时一次小消息的往返时间。
- 上传本机写入耗时，以及收到服务端完整接收确认后的有效上传速度。
- 下载完整接收并校验后的有效下载速度；两个方向同时显示 MiB/s 和 Mbps。
- 失败阶段。旧服务端、认证失败、限流、超时、连接中断、字节数或 SHA-256 不匹配均不会被报告为测速成功；已完成的方向仍会输出结果。

单次测速使用新连接和随机二进制数据，关闭 WebSocket 压缩。上传计时包含服务端确认的往返，下载计时包含请求发送到收到全部数据及校验摘要，两个方向都包含数据生成/校验的开销。因此输出是这次样本的**应用层有效吞吐**，小样本会明显受 RTT 影响，不等于网卡峰值带宽。

覆盖范围是 **运行代理的电脑 → 配置目标的入口反向代理/CDN（如有）→ New API**。测试不进入 CPA，也不调用模型或产生模型计费。连接方式沿用当前代理的直连行为，不读取 `HTTP_PROXY` / `HTTPS_PROXY`；系统 VPN、透明网络代理仍可能影响实际链路。

服务端约束：每用户每 60 秒最多新建 3 次测试连接；配置 Redis 时复用共享限流，否则在实例内限流。每个实例最多同时 8 条测试连接，同用户在该实例最多 1 条。单次测速每方向 64 KiB～32 MiB，上传和下载阶段分别最多 120 秒，连接总时长最多 270 秒。稳定性模式每次固定 1 KiB，服务端检查探测序号及至少 5 秒的发送间隔，每次等待探测数据最多 120 秒，连接总时长上限为请求时长加 130 秒的收尾余量。控制消息限 128 字节，不保存测试正文。只有正常启用、未过期且通过 IP/用户状态检查的 API 令牌才能进入测试；稳定性模式每次回传前沿用现有令牌及用户校验路径，重新检查令牌状态、有效期、所属用户和 IP 限制。

远程目标要求 HTTPS/WSS 并验证证书；仅本机回环地址允许 HTTP/WS。服务端使用默认同源 Origin 校验并在 Upgrade 前完成认证；无 Origin 的命令行客户端可正常使用。公网 TLS 终止与路径转发需要由部署入口提供。

安全实现参考 [OWASP ASVS 5.0.0](https://asvs.owasp.org/)、[Authentication Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html)、[Session Management Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html) 和 [WebSocket Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/WebSocket_Security_Cheat_Sheet.html)。定向回归覆盖认证拒绝、Origin、频率/并发、大小/时间边界、数据完整性、传输失败，以及长连接期间令牌禁用/过期、用户禁用和 IP 限制变更；这不表示对整个项目进行了 ASVS 认证，公网部署仍需验证实际入口的 TLS 和 WebSocket 路由。

## macOS 后台服务

可以把代理注册为当前用户的 `launchd` 服务。先构建二进制，然后执行：

```bash
./build/codex-ws-proxy -install-service -verbose
```

服务会写入 `~/Library/LaunchAgents/com.codex.ws-proxy.plist`，登录后自动启动，异常退出会自动重启。日志写入二进制旁边的 `logs/` 目录。

安装时也会注册独立的更新服务 `com.codex.ws-proxy.update`。每 60 秒检查一次已安装路径上的二进制：内容变化后，按原有 plist 重新加载代理，保留监听地址、上游、日志和令牌文件设置。后续将新构建的二进制原子替换到同一路径即可，例如：

```bash
go build -o ./build/codex-ws-proxy.next ./cmd/codex-ws-proxy &&
  mv -f ./build/codex-ws-proxy.next ./build/codex-ws-proxy
```

这会中断当时的连接并清空模型缓存。更新服务不拉取远程代码；未变化时不会重启，重新加载失败会在下次检查时重试。旧版安装需要先用新版执行一次 `-install-service`，带上原有参数。卸载代理时也会移除更新服务。

管理命令：

```bash
./build/codex-ws-proxy -service-status
./build/codex-ws-proxy -uninstall-service
```

安装服务时也可以显式覆盖监听和上游地址：

```bash
./build/codex-ws-proxy \
  -install-service \
  -listen 127.0.0.1:28080 \
  -target wss://ai.jizw.net/v1 \
  -verbose
```

然后把 Codex 的 API Base URL 设置为 `http://127.0.0.1:28080/v1`，API Key 仍使用 new-api 的访问令牌。代理会转发 `Authorization`、`User-Agent`、`OpenAI-Organization` 和 `OpenAI-Project` 请求头。

**可选的默认令牌**：前台启动可设置专用环境变量 `CODEX_WS_PROXY_DEFAULT_TOKEN`；macOS 服务可在安装时指定令牌文件（优先于环境变量）。文件只存原始 New API 令牌，不加 `Bearer ` 前缀。例如在 zsh 中：

```zsh
mkdir -p ~/.config/codex-ws-proxy
(umask 077; read -rs 'token?请输入 New API 令牌：' && print -rn -- "$token" > ~/.config/codex-ws-proxy/token)
./build/codex-ws-proxy -install-service -default-token-file ~/.config/codex-ws-proxy/token
```

代理在启动时读取令牌，plist 仅保存文件路径。轮换文件内容后重启代理。本机客户端访问回环地址的 `/v1/*` 或 Gemini 模型入口时，代理仅在客户端未提供凭据时补上默认令牌。OpenAI 接口识别 `Authorization`，Gemini 还识别 `x-goog-api-key` 和查询参数 `key`。默认令牌沿用回环来源和浏览器来源检查，远程上游必须使用 HTTPS/WSS。

代理支持以下入口：

- `POST /v1/responses`：接收普通 Responses JSON，通过上游 WebSocket 发送 `response.create`；`stream: true` 时转换为 SSE，普通请求则返回最终 `response` 对象。
- `GET /v1/responses` 的 WebSocket Upgrade：双向透传 WebSocket 消息，适合 Codex 本身使用 Responses WebSocket 的情况。
- 其他 `/v1/*` 路由：按原 HTTP 方法和请求体转发到上游，例如 `/v1/models`、`/v1/responses/{id}`、`/v1/responses/{id}/cancel`、`/v1/responses/compact`。

健康检查地址为 `GET /healthz`。

### Antigravity CLI

将 Gemini 基础地址指向本机代理后启动 CLI。已经使用 `http://127.0.0.1:28080/v1` 的配置也可以继续使用。

```bash
GOOGLE_GEMINI_BASE_URL=http://127.0.0.1:28080 agy
```

模型列表、`generateContent` 和 `streamGenerateContent` 由本机代理通过 New API 的 `GET /v1beta/models/ws` 转发。部署时先更新 New API，再更新本机代理。入口反向代理需要允许此路径的 WebSocket Upgrade，已有的部署路径前缀会保留。

Antigravity CLI 仍使用原来的 HTTP 请求和 Gemini JSON 或 SSE 响应。`/v1beta/models` 和 `/v1/v1beta/models` 都可用。代理优先复用同一令牌的空闲连接，每 10 秒发送 Ping。并发请求可分别建连。取消请求会关闭对应连接，断线后由下一次请求重新建连。令牌沿用 New API 签发的密钥，`?key=` 会转成握手的认证请求头。

## 构建

```bash
go build -o ./build/codex-ws-proxy ./cmd/codex-ws-proxy
```

代理只监听回环地址是默认行为；如果改成其他监听地址，请自行确保端口不会暴露给不可信网络。

## Codex 模型目录缓存

`GET /v1/codex/models` 自动使用内存缓存，按认证请求头、项目及查询参数隔离。首次访问触发上游加载；同一目录的并发请求共用一次加载，即使客户端提前断开，后台加载仍会继续（单次同步最多 30 秒）。首次尚未加载完成时仍需要等待，后续命中直接返回缓存。

首次加载完成后每 10 分钟同步一次，无需下游请求触发。网络错误、上游 5xx 或非法目录不会覆盖已有数据；旧目录从上次成功同步起最多可用 15 分钟。上游返回 401/403 时立即清除对应缓存。连续 10 分钟没有访问的目录停止同步并释放，重启代理会清空缓存。未配置默认令牌的无认证请求和非 GET 请求保持原有转发行为。

`-verbose` 日志记录同步状态、模型数量、字节数和耗时，不输出令牌或目录正文。修改后需要重新构建并重启代理才能生效。
