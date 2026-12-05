# Rust Engine API

公开项目通过已经编译的私有 Rust 引擎提供 HTTP 服务。所有 `/api/v1`
接口支持 `GET` 和 `HEAD`，响应设置 `Cache-Control: no-store`。普通响应包含
`api_version: 1`，OpenAPI 文档使用 `x-api-version: 1`。

| 路径 | 功能 |
| --- | --- |
| `/api/v1/capabilities` | 引擎版本、能力清单、端点和运行配置开关 |
| `/api/v1/health` | HTTP 进程存活检查 |
| `/api/v1/diagnostics` | 数据库、配置、网页、调度器、原生库和熔断状态 |
| `/api/v1/jobs` | 注册、恢复、检测、邮箱、售后与平台任务忙闲状态 |
| `/api/v1/inventory` | 账号、邮箱和 CDK 的脱敏计数 |
| `/api/v1/overview` | 一次返回诊断、工作负载和库存摘要 |
| `/api/v1/openapi.json` | OpenAPI 3.1 自描述契约 |

正常状态码包括 `200`、依赖未就绪或有界读取超时使用 `503`、未知端点使用
`404`，不支持的方法使用 `405`。错误响应中的稳定错误码包括：

- `endpoint_not_found`
- `method_not_allowed`
- `maintenance`
- `snapshot_timed_out`

接口只公开状态、能力和计数，不返回密码、Cookie、Token、TOTP 密钥、邮箱
私有取件地址、CDK 卡密或任务私有参数。
