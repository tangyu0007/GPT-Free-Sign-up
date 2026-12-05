# GPT-Free-Sign up

注册工作室的公开项目。网页、Python 兼容层、平台适配器和调用代码公开，
Rust 核心引擎以编译后的二进制随项目分发。

## 仓库和更新方式

本仓库是官方公开共享仓库：

<https://github.com/tangyu0007/GPT-Free-Sign-up>

公开仓库使用独立、干净的 Git 历史，由维护者从私有完整源码仓库经过构建、
边界检查和导出流程生成。这里不是 Rust 核心源码仓库，也不会包含 `.rs`、
`Cargo.toml`、`Cargo.lock`、私有构建脚本或私有仓库历史。

用户更新时可执行 `git pull --ff-only origin main`；维护者不得直接把私有分支
推送到本仓库。仓库关系、公开内容范围、二进制校验和发布规则见
`docs/REPOSITORIES_AND_RELEASES.md`。

## 运行方式

Windows 版引擎位于：

```text
rust-panel/target/release/registration-rust-panel.exe
```

PowerShell 启动示例：

```powershell
$env:RUST_PANEL_ROOT = (Get-Location).Path
$env:ACCOUNT_POSTGRES_DSN = "按实际 PostgreSQL 连接填写"
.\rust-panel\target\release\registration-rust-panel.exe
```

服务只监听回环地址，并应放在带身份验证的网关后面。默认本地地址为
`http://127.0.0.1:5086`。

## Rust 引擎接口

版本化运维接口位于 `/api/v1`：

- `/api/v1/capabilities`
- `/api/v1/health`
- `/api/v1/diagnostics`
- `/api/v1/jobs`
- `/api/v1/inventory`
- `/api/v1/overview`
- `/api/v1/openapi.json`

业务接口由同一个 Rust 服务提供，包括注册任务、账号检测与恢复、邮箱与
CDK、代理池、PLUS/已售库和平台任务。完整的只读运维契约见
`docs/RUST_ENGINE_API.md`。

## 源码边界

公开仓库不包含 Rust 源码、Cargo 清单、私有构建脚本或私有 Git 历史。
Rust 引擎二进制按 `rust-panel/BINARY_LICENSE.md` 分发。公开项目中的其他
源码采用根目录 `LICENSE` 所列的 MIT License。第三方组件保留各自许可。

本地配置、账号数据、邮箱导出、服务器凭据、数据库和日志不会进入仓库。
