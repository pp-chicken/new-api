# new-api 云端迁移与发布

> **禁止使用 iCloud 更新镜像。** 首次迁移、日常更新和回滚都在云端完成。停用指向本项目的旧发布任务，不执行 `make publish-icloud`、`bin/publish-icloud.py` 或同级 `image-loader` 的 iCloud 脚本，不用同步目录、分享链接或历史镜像包交付版本。

以下示例适用于单台 Linux 云主机。代码从自有 Git 仓库获取，镜像在目标机按提交构建，运行文件独立保存在 `~/services/new-api/run/`。需要 Bash、Git、Docker、Buildx、支持 `env_file.format: raw` 的 Compose、curl 和 jq。执行前确认主机和 `docker context show`，遇错停止。

| 要做的事 | 执行范围 |
| --- | --- |
| 云端接手代码和构建 | 第 1、2 节。云端已检出正确提交时直接从第 2 节开始，按实际路径调整 `src/` 和相邻的 `run/`。 |
| 搬迁运行中的服务 | 依次完成第 1 至 5 节。先演练，后停写、迁数据、切换入口。 |
| 日常发版或回退 | 第 6 节。保留持久化目录和数据库。 |

若同时迁入 CLIProxyAPI，先构建两边的镜像。停机时先停网关，再停代理。恢复时先让数据库、Redis（如有）和 CLIProxyAPI 就绪，再启动 new-api，最后切换 HTTPS 入口。

## 1. 带走正确的分支

2026-12-14 核对时，发布分支是 **`main`（`22e56a858`）**，本地 `or-main` 跟踪上游 `or/main`（`75bc8dcf8`）。当时 `main` 多出 33 个提交，包含公开邮件暂停、Codex 模型目录、请求监控和后台生图等改动。以实际交接的完整提交号为准。

原机的 `main` 已跟踪自有仓库 `origin/main`，`or` 用于同步上游。先在 `new-api` 根目录核对 `git remote get-url origin`，确认是目标仓库后执行 `NEW_API_GIT=$(git remote get-url origin)`。若另建仓库，把该变量设为新私有仓库的 SSH 地址。确认自动发布任务不会推向上游镜像库。

先审查工作区和待推送历史，将需要带走的改动及本文提交到 `main`。若目标仓库已有对应提交，跳过最后的推送命令。

```bash
set -eu
git status --short --branch -uall
git log -1 --oneline main
git rev-list --left-right --count or/main...main
test "$(git branch --show-current)" = main
test -z "$(git status --porcelain)"
git rev-parse HEAD
git push "${NEW_API_GIT:?请指定自有仓库}" refs/heads/main:refs/heads/main
```

在云主机设置相同的 `NEW_API_GIT`，将 `NEW_API_SHA` 设为上面输出的完整提交号。以下初始化只做一次。云端示例把自有仓库命名为 `cloud`，已有检出若使用 `origin`，更新命令中相应替换即可。

```bash
set -eu
umask 077
mkdir -p ~/services/new-api/run/{data,logs}
cd ~/services/new-api
git clone --origin cloud --branch main "${NEW_API_GIT:?}" src
cd src
test "$(git rev-parse HEAD)" = "${NEW_API_SHA:?请指定交接提交号}"
git remote add or https://github.com/QuantumNous/new-api.git
docker network inspect ai-gateway >/dev/null 2>&1 || docker network create ai-gateway
```

## 2. 在云主机构建

使用专用的干净检出目录，不放配置、数据、备份或凭据。[构建脚本](./build-docker.sh) 会使用当前工作区。[Dockerfile](./Dockerfile) 构建前端和 Go 服务，保留 `web/bun.lock`、`VERSION`、`relaykit/`、`tokenkit/` 和 `pluginkit/`。可选的 [codex-ws-proxy](./cmd/codex-ws-proxy/README.md) 需要单独维护。

```bash
set -eu
cd ~/services/new-api/src
test "$(git branch --show-current)" = main
test -z "$(git status --porcelain --ignored)"
sha=$(git rev-parse HEAD)
test "$sha" = "${NEW_API_SHA:?请指定本次发布提交号}"
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
tag="${sha}-$(date -u +%Y%m%d%H%M%S)"
./build-docker.sh --platform "$platform" --tag "$tag" --no-export
docker image inspect "new-api:$tag" --format '{{.Id}} {{.Os}}/{{.Architecture}}'
printf 'NEW_API_IMAGE=new-api:%s\n' "$tag" > ../run/next.env
```

目标平台应为 `linux/amd64` 或 `linux/arm64`。`--no-export` 只将镜像载入当前 Docker。记录镜像 ID 和 `next.env` 中的标签。

若云端构建机与运行机分离，给构建脚本传入 `--image 私有仓库路径/new-api --tag "$tag" --platform 目标平台 --push`，跳过后两行本地镜像操作。运行机用 `docker pull 仓库路径@sha256:摘要` 拉取同一镜像，手动将 `run/next.env` 写为 `NEW_API_IMAGE=仓库路径@sha256:摘要`，再用 `docker image inspect` 记录本地镜像 ID。

## 3. 迁移配置和数据

先从旧部署的 Compose、挂载和密钥管理记录确认实际存储。仓库的 [docker-compose.yml](./docker-compose.yml) 默认使用 `calciumion/new-api:latest`、PostgreSQL 15 和 Redis，包含示例密码。不要直接用它启动定制版。若旧容器名为 `new-api`，可用以下命令只查看镜像和卷映射。

```bash
docker inspect --format '{{.Config.Image}} {{.Image}}{{range .Mounts}}{{println}}{{.Source}} -> {{.Destination}}{{end}}' new-api
```

| 核对项 | 迁移要求 |
| --- | --- |
| 主库 `SQL_DSN` | PostgreSQL 或 MySQL 需保留原引擎、库和账号权限。若使用仓库默认 Compose，PostgreSQL 数据在 `pg_data` 命名卷，单拷 `data/` 会漏掉用户、渠道和令牌。云端提前准备可通过私网访问的目标库，使用已获授权的快照或备份恢复。 |
| SQLite | `SQL_DSN` 为空或以 `local` 开头时会使用 SQLite。默认文件为 `/data/one-api.db`，自定义位置看 `SQLITE_PATH`。停写并关闭进程后复制整个目录，包括存在的 `-wal`、`-shm` 文件。确认目标库文件存在且非空。 |
| 日志和缓存 | 未配置 `LOG_SQL_DSN` 时日志与主库共用。独立日志库（含 ClickHouse）要单独迁移。核对 `REDIS_CONN_STRING` 的地址、认证、库号和需要保留的状态，演练使用独立实例。 |
| 文件和密钥 | `/data` 对应 `run/data/`，`/app/logs` 对应 `run/logs/`。保留原 `SESSION_SECRET` 和 `CRYPTO_SECRET`。后者未设置时沿用前者。若原值缺失，先确认会话和加密数据能否恢复。 |
| 外部依赖 | 核对站点地址、OAuth 回调、支付回调、上游出口白名单、对象存储及额外挂载。容器里的 `localhost` 指向容器自己，原 Compose 中的 `postgres` 和 `redis` 也只在相应网络内可解析。 |

在 `run/app.env` 按 [环境变量示例](./.env.example) 写入实际值，权限设为 `600`。下面以已有 PostgreSQL 和 HTTPS 入口为例，替换所有占位符。按原部署补齐可选项。使用 SQLite 时去掉 `SQL_DSN`，明确填写 `SQLITE_PATH=/data/one-api.db` 或实际路径。

```dotenv
SQL_DSN=postgresql://<账号>:<已编码密码>@<内网主机>:5432/new-api
SESSION_SECRET=<原会话密钥>
SESSION_COOKIE_SECURE=true
SESSION_COOKIE_TRUSTED_URL=https://api.example.com
NODE_TYPE=master
TZ=Asia/Shanghai
```

`SESSION_COOKIE_TRUSTED_URL` 只填控制台实际的 HTTPS 来源，多个用英文逗号分隔。按反向代理的实际来源设置 `TRUSTED_PROXIES`。不要提交 `app.env`、数据库或备份。生产 MySQL 的查询、备份和恢复需另行明确授权，本文不授予操作权限。

## 4. 配置云端实例

将以下内容保存为 `~/services/new-api/run/compose.yaml`。此文件只启动网关，外部数据库和 Redis 需提前就绪。示例假设反向代理在宿主机运行，安全组仅开放必要的 HTTPS 和受限运维入口。

```yaml
name: cloud-new-api
services:
  new-api:
    image: ${NEW_API_IMAGE:?请指定云端构建的镜像}
    pull_policy: never
    restart: unless-stopped
    stop_grace_period: 150s
    command: ["--log-dir", "/app/logs"]
    env_file:
      - path: ./app.env
        format: raw
    ports:
      - "127.0.0.1:3000:3000"
    volumes:
      - ./data:/data
      - ./logs:/app/logs
networks:
  default:
    external: true
    name: ai-gateway
```

`app.env` 用 `名称=原始值`，不要额外包引号。若原部署改过监听参数，确保容器内监听所有接口的 `3000` 端口，或同步修改映射。`run/.env` 只存镜像引用。

## 5. 停写、启动与验收

1. 先用隔离的数据副本演练，禁用真实外部回调和任务副作用。正式切换时暂停入口，等在途请求和批量写入结束，记录未完成的异步任务，停止旧实例及其他写入端。
2. 保留旧镜像、配置和最终一致备份。通过加密通道同步最后的数据，核对文件校验值和恢复结果。主节点启动会执行数据库迁移，禁止新旧主节点同时写入。

### 首次迁移文件

两端装有 rsync 时，在旧机把 `OLD_DATA` 设为实际挂载的宿主机目录，把 `CLOUD_HOST` 设为已核对的 SSH 目标（如 `deploy@cloud.example.com`）。仅对已停写的源和未启用的目标执行。先预览，确认路径后去掉 `--dry-run` 执行，再次预览应无文件内容差异。

```bash
rsync -a --checksum --dry-run --itemize-changes -e ssh \
  "${OLD_DATA:?请指定旧机数据目录}/" "${CLOUD_HOST:?}:services/new-api/run/data/"
```

文件日志可将源和目标分别改为实际日志目录及 `run/logs/`。本步骤不包含 PostgreSQL、MySQL、独立日志库和 Redis。不要用 rsync 直接复制运行中数据库的数据目录。

### 启动及后续更新

确认 `app.env` 指向已恢复的目标。迁移 SQLite 时，启动前还应在 `run/` 执行 `test -s data/one-api.db`（按实际路径替换）。文件不存在或为空时停止。

```bash
set -eu
cd ~/services/new-api/run
unset NEW_API_IMAGE
test -s app.env
test -s next.env
chmod 600 app.env
docker compose --env-file next.env config -q
docker image inspect "$(docker compose --env-file next.env config --images)" --format '{{.Id}}'
if test -s .env && ! cmp -s .env next.env; then cp .env previous.env; fi
cp next.env .env
docker compose up -d --no-build --pull never new-api
docker compose ps
docker inspect --format '{{.Image}}' "$(docker compose ps -q new-api)"
```

等启动完成，核对容器镜像 ID 与第 2 节一致。若启动异常，用 `docker compose logs --tail 100 new-api` 在本机排查，分享前脱敏。

```bash
set -euo pipefail
base=http://127.0.0.1:3000
curl -fsS "$base/api/status" | jq -e '.success == true and (.data.version | length > 0)'
curl -fsS "$base/api/setup" | jq -e '.success == true and .data.status == true'
read -rs -p '输入 new-api 测试令牌 ' key
printf 'Authorization: Bearer %s\n' "$key" | curl -fsS -H @- "$base/v1/models" | jq -e '.data | length > 0'
unset key
```

- 迁入已有系统时，`/api/setup` 返回未初始化就立即停止切流，检查连接串和挂载，**不要重新注册管理员**。用旧账号核对渠道、分组、历史记录和待处理任务。
- 联用 CLIProxyAPI 时，在 `run/` 执行 `docker compose exec -T new-api wget -qO- http://cli-proxy-api:8317/healthz`，应返回 `{"status":"ok"}`。OpenAI 兼容渠道的基础地址填 `http://cli-proxy-api:8317`，不追加 `/v1`。渠道密钥填 CLIProxyAPI 的 `access.api-keys` 中的一项，客户端仍用 new-api 令牌。
- 在切流前通过目标 HTTPS 域名验证登录、模型权限和一次授权的流式请求。反向代理关闭 SSE 缓冲并保留 WebSocket 升级头。按使用情况检查 `/v1/codex/models`、请求监控和后台生图。当前分支的 `/api/verification`、`/api/reset_password` 预期返回 `503` 和 `PUBLIC_EMAIL_PAUSED`。
- 验收后再切换反向代理或 DNS，观察错误率、响应延迟、任务处理和日志写入。保留原环境及快照直至回滚窗口结束。

## 6. 日常更新与回滚

**更新**时在 `src/` 执行 `git fetch cloud main` 和 `git merge --ff-only cloud/main`，核对 `git rev-parse HEAD` 并设置新的 `NEW_API_SHA`。同步上游时先执行 `git fetch or main`，在开发分支审查 `or/main` 的差异，合并、回归后发布定制 `main`。重复第 2、5 节，跳过首次文件迁移，只替换网关。不要用 `docker compose restart` 切换镜像。

若现有云主机沿用原来的 Compose，保留其项目名、网络、环境变量和卷。先保存原镜像引用，再将 `services.new-api.image` 改为本次标签或摘要。在原部署目录执行 `docker compose up -d --no-deps --no-build --pull never new-api`，按第 5 节验收，回退时换回原引用。不要同时启动第 4 节的第二套服务。

**回滚**前先暂停入口。仅当上一镜像兼容当前数据库结构、配置及密钥时，在 `run/` 执行以下命令并重做验收。失败版本尚未验收时不要重复覆盖 `previous.env`。

```bash
set -eu
cd ~/services/new-api/run
unset NEW_API_IMAGE
test -s previous.env
docker compose --env-file previous.env config -q
docker image inspect "$(docker compose --env-file previous.env config --images)" --format '{{.Id}}'
cp previous.env .env
docker compose up -d --no-build --pull never new-api
```

首次迁移没有 `previous.env`。若还没有新写入且旧数据保持独立，可停掉云端实例并恢复旧入口。若库结构不兼容或已有新写入，先保全新数据，在隔离库恢复快照并核对增量，再切回匹配的版本。禁止直接覆盖现库或执行 `docker compose down -v`。
