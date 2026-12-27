# scanalysis-relay + LicenseGate 独立中心服务器部署指南

本文档说明如何在独立中心服务器上部署 `scanalysis-relay`（行情中转与缓存服务）与 `LicenseGate`（API Key 签发与鉴权中心），并提供公网生产版（Caddy 自动 HTTPS）与本机联调版两套编排方案。

---

## 1. 目录与服务架构

| 服务名 | 作用 | 网络与端口策略 |
| --- | --- | --- |
| `caddy`（仅生产版） | 唯一公网入口，自动签发 TLS 证书并反向代理 | 暴露 `80/443`；`QUOTE_DOMAIN -> scanalysis-relay:8080`，`ADMIN_DOMAIN -> license-gate-web:5000`（`/api/* -> license-gate-api:3000`） |
| `scanalysis-relay` | 行情拉取、聚合缓存、ETag 与 LicenseGate 鉴权网关 | 生产版仅在 `internal` 网络；本机版映射 `0.0.0.0:8080:8080` |
| `license-gate-web` | 管理员发 Key 前端后台（Nginx + SvelteKit） | 生产版仅在 `internal` 网络；本机版映射 `127.0.0.1:5000:5000` |
| `license-gate-api` | LicenseGate 后端 API（tRPC + REST `/license/.../verify`） | **严禁映射任何宿主机/公网端口**，仅在 `internal` 私有网络运行 |
| `db` | MySQL 9.0.1 持久化数据库 | **严禁映射任何宿主机/公网端口**，仅在 `internal` 私有网络运行，配 `mysqladmin ping` 健康检查 |

---

## 2. 准备工作

1. 确保目录结构满足同级相对路径：
   ```text
   TSP/
   ├── license-gate-main/
   └── scanalysis-relay/
       ├── docker-compose.prod.yml
       ├── docker-compose.local.yml
       ├── Caddyfile
       ├── nginx.local.conf
       └── .env.example
   ```
2. 复制环境变量模板并按实际环境修改：
   ```bash
   cp .env.example .env
   # license-gate-web 构建时依赖 ../license-gate-main/.env，需同步一份
   cp .env ../license-gate-main/.env
   ```

---

## 3. 公网生产部署（`docker-compose.prod.yml`）

### 3.1 填写生产 `.env`

至少修改以下关键字段：
- `QUOTE_DOMAIN=quote.yourdomain.com`
- `ADMIN_DOMAIN=admin.yourdomain.com`
- `ACME_EMAIL=ops@yourdomain.com`
- `PUBLIC_FRONTEND_URL=https://admin.yourdomain.com`
- `PUBLIC_BACKEND_URL=https://admin.yourdomain.com/api`
- `LICENSE_GATE_NODE_ENV=production`
- `MYSQL_PASSWORD`、`MYSQL_ROOT_PASSWORD`、`JWT_SECRET`（强随机密码/密钥）
- `SMTP_*`（真实可用的发信 SMTP 配置）
- `PUBLIC_DISABLE_RECAPTCHA=true`、`PUBLIC_DISABLE_SIGN_UP=false`（首次注册阶段）
- `RELAY_UNIVERSE_SYMBOLS=/app/universe.txt`（可选，导出全市场标的清单每行一个代码或逗号分隔并挂载至容器，如 `-v ./universe.txt:/app/universe.txt:ro`）

同步 `.env` 到 `../license-gate-main/.env` 后启动：

```bash
docker compose -f docker-compose.prod.yml up -d --build
```

### 3.2 注册首个管理员并锁死注册（关键安全步骤）

1. 访问 `https://${ADMIN_DOMAIN}/auth/signup` 注册首个管理员账号（若未配置真实 SMTP，可在 MySQL 中手动激活验证状态：`docker compose -f docker-compose.prod.yml exec db mysql -u root -p"$MYSQL_ROOT_PASSWORD" -e "UPDATE ${MYSQL_DATABASE}.User SET isEmailVerified=1;"`）。
2. 登录后台后，获取管理员的 **Hex User ID**（可在个人设置/API 文档页或登录响应 `userId` 中查看），填入 `.env` 的 `LICENSE_GATE_USER_ID=`。
3. **锁死公开注册**：修改 `.env` 与 `../license-gate-main/.env` 中的：
   ```env
   PUBLIC_DISABLE_SIGN_UP=true
   ```
4. 重建并重启 `license-gate-api`、`license-gate-web` 与 `scanalysis-relay`：
   ```bash
   docker compose -f docker-compose.prod.yml up -d --build license-gate-api license-gate-web scanalysis-relay
   ```

### 3.3 管理员后台加固（IP 白名单 / BasicAuth）

在 `Caddyfile` 的 `{$ADMIN_DOMAIN}` 区块中已预置两项可选加固模板，按需取消注释并执行 `docker compose -f docker-compose.prod.yml exec caddy caddy reload --config /etc/caddy/Caddyfile`：

1. **IP 白名单**（推荐仅放行管理员办公网/堡垒机 IP）：
   ```caddyfile
   @blocked not remote_ip 203.0.113.10/32 198.51.100.0/24
   respond @blocked 403
   ```
2. **BasicAuth 二次口令**：
   先生成密码哈希：
   ```bash
   docker compose -f docker-compose.prod.yml exec caddy caddy hash-password --plaintext 'YourStrongAdminPass'
   ```
   将输出写入 `Caddyfile` 的 `basic_auth` 块并取消注释即可。

---

## 4. 本机模拟联调部署（`docker-compose.local.yml`）

本机无公网域名与 HTTPS 证书时，使用 `docker-compose.local.yml`：

1. 在 `.env` 中保持：
   ```env
   PUBLIC_FRONTEND_URL=http://127.0.0.1:5000
   PUBLIC_BACKEND_URL=http://127.0.0.1:5000/api
   LICENSE_GATE_NODE_ENV=development
   ```
2. 同步 `.env` 到 `../license-gate-main/.env` 后启动：
   ```bash
   docker compose -f docker-compose.local.yml up -d --build
   ```
3. 访问地址：
   - 管理后台：`http://127.0.0.1:5000`（仅本机回环可见）
   - 行情中转：`http://127.0.0.1:8080`（供容器内的 `stock-cycle-analysis` 通过 `http://host.docker.internal:8080` 或本机直接访问）

---

## 5. 客户端统一分发包打包（`--relay-url`）

在 `stock-market-analysis/plugins-build` 目录下执行：

```bash
# 公网生产版
python build_package.py --relay-url https://quote.yourdomain.com --manage-url https://admin.yourdomain.com

# 本机联调版（若 stock-cycle-analysis 运行在 Docker 容器内，relay-url 使用 http://host.docker.internal:8080）
python build_package.py --relay-url http://host.docker.internal:8080
```

生成的 `scanalysis-2.0.0.zip` 直接上传至 `stock-cycle-analysis`（「设置 → 数据源 → 导入插件」），在界面填入为该用户签发的独立 API Key 后即可启用。

---

## 6. 受控外部数据源插件更新源（免重启发版）

`scanalysis-relay` 内置只读插件更新分发接口（`GET /v1/plugins/{name}/latest` 与 `GET /v1/plugins/{name}/packages/{version}.zip`），复用 LicenseGate 鉴权但使用独立的 `PLUGIN_UPDATE_RPM` 限流器，不消耗用户的行情 RPM 配额。

### 6.1 准备发布目录

在 `scanalysis-relay` 目录下创建只读挂载目录（Docker Compose 默认将 `./releases` 只读挂载至容器内 `/data/releases`）：

```bash
mkdir -p ./releases/scanalysis/packages
```

目录结构要求：

```text
./releases/
└── scanalysis/
    ├── latest.json
    └── packages/
        └── 2.1.0.zip
```

### 6.2 原子发布新版本（无需重启容器）

1. **先上传 ZIP 包**（切勿先更新 `latest.json`，否则客户端检查更新时会触发 `503`）：
   ```bash
   cp /path/to/scanalysis-2.1.0.zip ./releases/scanalysis/packages/2.1.0.zip
   sha256sum ./releases/scanalysis/packages/2.1.0.zip
   stat -c%s ./releases/scanalysis/packages/2.1.0.zip
   ```
2. **写入临时清单并原子替换 `latest.json`**（同文件系统下 `mv` 为原子操作，`scanalysis-relay` 通过 `(mtime_ns, size)` 自动感知并即时生效）：
   ```bash
   cat <<'EOF' > ./releases/scanalysis/.latest.json.tmp
   {
     "schema": 1,
     "name": "scanalysis",
     "version": "2.1.0",
     "download_url": "/v1/plugins/scanalysis/packages/2.1.0.zip",
     "sha256": "<替换为64位小写sha256>",
     "size": 48120,
     "requires_app": ">=0.1.0",
     "requires_python": ">=3.11",
     "platforms": ["any"],
     "changelog": "修复若干问题并优化行情拉取稳定性",
     "published_at": "2026-12-27T10:00:00Z"
   }
   EOF
   mv -f ./releases/scanalysis/.latest.json.tmp ./releases/scanalysis/latest.json
   ```

### 6.3 紧急撤回 / 回滚

- **回滚到上一版本**：确认 `packages/<prev_version>.zip` 仍在目录中，将指向 `<prev_version>` 的清单写入 `.latest.json.tmp` 后执行 `mv -f ./releases/scanalysis/.latest.json.tmp ./releases/scanalysis/latest.json`。
- **紧急下线更新源**：移走或删除 `latest.json`（接口立即返回 `404`），或在 `.env` 中将 `PLUGIN_RELEASES_DIR=` 置空并重启 `scanalysis-relay`。
