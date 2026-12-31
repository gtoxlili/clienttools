<h1 align="center"><img src="docs/mark.svg" width="38" alt=""> clienttools</h1>

<p align="center">
  <strong>让服务端的 Go Agent 调用用户当前窗口里的函数。</strong><br>
  客户端执行操作，Agent 在同一轮拿到结果，继续做决定。
</p>

<p align="center">
  <a href="#运行示例">运行示例</a> ·
  <a href="#接入自己的应用">接入自己的应用</a> ·
  <a href="docs/guide.md">接入指南</a> ·
  <a href="docs/protocol.md">协议</a> ·
  <a href="README.md">English</a>
</p>

服务器能读到保存好的设计稿。用户刚刚选中了哪一层，只有编辑器知道。**clienttools** 把工具调用送到发起这一轮的窗口，再把执行结果交回正在运行的 Agent。

> 我喜欢 Lagoon 这个蓝色。能在我选中的图层上试试吗？选一个尽量接近它、对比度达到 4.5:1 的冷色保存，告诉我实测结果。

[![Pressroom 实跑截图，浏览器试色两次并确认保存](docs/pressroom.png)](examples/studio)

这次实跑中，GPT-6 Luna 读取了浏览器里的选区，查询了 Go 服务端的色库。浏览器测得 Lagoon 的对比度只有 **2.17:1**，模型改试 Cobalt，读到 **6.93:1** 后提交。用户可以在编辑器里直接撤销这次修改。

## 运行示例

准备好 Go 1.26+、Node.js 22+ 和 npm，运行下面的命令。

```sh
git clone https://github.com/gtoxlili/clienttools.git
cd clienttools
npm --prefix web ci
npm --prefix web run demo
```

打开 [Pressroom](http://127.0.0.1:8787)，点选海报上的星球、太阳、文字或星环，选择色系，点击 **Run agent**。展开右侧的调用可以查看参数、回执和耗时。试色时切换图层，还能观察编辑器如何处理过期的修改。

默认的 **Local rules** 模式用确定性的 Go 逻辑挑选颜色，全程调用真实客户端，无需模型密钥或 Redis。

<details>
<summary><strong>让模型自主选择工具</strong></summary>

完成首次构建后，停止示例，在服务端环境中设置 `OPENAI_API_KEY`，再运行

```sh
CLIENTTOOLS_MODEL=gpt-6-luna go run ./examples/studio
```

此时可以自由输入目标。也可以通过 `OPENAI_BASE_URL` 指向兼容 Chat Completions 工具调用的服务。用户输入、工具定义和执行结果会发送到所选服务，可能产生费用。

[模型循环](examples/studio/model.go) · [浏览器实现](examples/studio/public/app.js) · [示例说明](examples/studio)

</details>

## 接入自己的应用

从 [Git 标签](https://github.com/gtoxlili/clienttools/tags)选择同一版本。第一条命令在 Go 模块中运行，第二条在前端项目中运行。

```sh
go get github.com/gtoxlili/clienttools@v0.1.0
pnpm add 'github:gtoxlili/clienttools#web-v0.1.0'
```

上面两条命令安装首版。`Drain`、`BatchFunc` 和配套的浏览器生命周期需要[本地联调版本](docs/guide.md#use-a-local-checkout)或包含这些能力的后续成对标签。

前端直接从 GitHub 安装已编译的 ESM 和 TypeScript 类型声明，无需运行依赖安装脚本。每次发布都会成对创建 Go 和 Web 标签。

### 1. 让发起请求的客户端声明能力

```ts
import { createClient } from "@gtoxlili/clienttools"

const client = createClient({
  read_selection: () => canvas.selectedIds(),
  focus: ({ id }: { id: string }) => canvas.focus(id),
}, {
  transport: "/client-tools",
  available: name => name === "read_selection" || canvas.canFocus(),
})

const stream = await startRun({ prompt, client: client.manifest() })
stream.on("client-tool", signal => void client.handle(signal))
stream.on("run-finished", () => client.close())
```

`startRun` 和 `stream` 代表应用已有的发起请求和订阅事件接口。

每轮创建一个新的客户端实例。流重连时复用原实例，真正结束时再关闭。客户端密钥只放在内存里，随经过认证的启动请求和领取、回执请求传输。不要让它进入消息历史、日志或可重放的事件流。

### 2. 在 Go 服务启动时定义可信工具

```go
import (
    ct "github.com/gtoxlili/clienttools"
    "github.com/gtoxlili/clienttools/cthttp"
)

broker, err := ct.New([]ct.Tool{{
    Name: "read_selection", Description: "Read the IDs of layers selected in this editor.",
}})
if err != nil { return err }
mux.Handle("/client-tools", cthttp.Handler(broker, authenticatedScope))
```

核心包不依赖 `net/http`。标准库服务用上面的 `cthttp.Handler`。使用 [Fiber 等 HTTP 框架](docs/guide.md#other-http-frameworks)时，在原有路由中调用 `cthttp.Exchange`，复用请求校验和状态码映射。[其他传输方式](docs/guide.md#other-transports)可以把单条 JSON 消息交给 `broker.ExchangeJSON`，或把已解码的 `ct.Command` 交给 `broker.Exchange`。

工具描述、入参规范和可选的成功回执规范由服务端提供。`authenticatedScope` 是宿主的认证回调，每次请求都要通过登录身份和会话归属重新计算作用域。建议把租户、用户、登录代次、会话等字段组成无歧义的键，避免直接信任请求体里的身份。

服务端只定义了 `read_selection`，所以即使客户端同时报告 `focus`，模型也看不到它。要启用视口操作，服务端还需声明对应工具和参数规范。

### 3. 在运行中注册与调用

```go
run, err := broker.Open(runCtx, scope, request.Client, func(ctx context.Context, s ct.Signal) error {
    return stream.Publish(ctx, "client-tool", s)
})
if err != nil { return err }
defer run.Close()

// 模型调用 read_selection 时
result, err := run.Call(ctx, "read_selection", nil)
```

每次请求模型前，把 `run.Tools()` 加到当前工具列表中。调用时将模型给出的参数作为 `json.RawMessage` 传给 `run.Call(ctx, name, args)`。把返回的 `Result` 序列化成工具结果。Go 的 `error` 用于本地诊断，即使它非空也应检查 `Result`。

初次可见的工具来自服务端目录、授权和客户端清单的交集。领取时服务端再次检查授权，执行前客户端再次判断可用性。回执会带回最新清单，较旧的并发回执不会覆盖新清单。示例中的提交工具只有在当前窗口存在预览时才出现。

可以直接对照[服务端入口](examples/studio/main.go)、[模型循环](examples/studio/model.go)、[工具契约](examples/studio/agent.go)和[客户端实现](examples/studio/public/app.js)。本地引用方法见[接入指南](docs/guide.md#use-a-local-checkout)。

## 复用应用已有的依赖

默认调用 `ct.New(tools)` 即可。已有统一的 JSON 库、Schema 校验器和 Redis 连接时，在创建实例时传入。

```go
storage := rueidisstore.New(redisClient)
defer storage.Close()

broker, err := ct.New(tools,
    ct.WithJSON(codec),
    ct.WithSchemaCompiler(compiler),
    ct.WithStore(storage),
)
```

- **JSON** 支持按实例替换编码、解码、完整文档校验和严格解码。可以嵌入 `ct.StandardJSON` 只覆盖部分方法。参见 [Sonic 接入示例](docs/guide.md#application-dependencies)。跨实例识别同一份回执时使用固定编码规则。
- **Schema** 在启动时为工具入参和声明的输出分别编译校验函数。自定义实现需要支持并发、保留数字精度并禁止加载外部资源。
- **Redis** 使用 go-redis 时选 `redisstore.New`，使用 rueidis 时选 `rueidisstore.New`。两种驱动可以共同处理同一轮调用。其他驱动可适配 [`rediscas.Driver`](store/rediscas/redis.go)，可选的订阅接口影响唤醒延迟，原子协调由同一套脚本保证。
- **Web** 可注入请求函数、JSON 编解码器、时钟和安全随机源，也可以接管整个 `Transport`。通过 `claimTimeoutMs` 设定本地领取超时，`retryReport` 可阻止对永久错误的回执重试。执行函数能从 `budgetMs` 读到扣除领取耗时后的剩余预算。详见 [Web SDK](web/README.md#host-dependencies)。

服务端默认使用系统安全随机源，可通过 `ct.WithRandom` 注入支持并发的密码学安全随机源。调用归属、一次性领取、回执不可更改和协调器时钟仍按统一协议执行。

## 一轮调用多个工具

需要逐条显示结果时，`run.BatchFunc(ctx, calls, finish)` 在调用方 goroutine 中按完成顺序串行调用 `finish(index, outcome)`，返回的切片仍按输入顺序排列。`Call.Context` 可以缩短单次调用的预算，`Outcome.ID` 可关联诊断事件。

默认情况下，独立调用可以并行。给工具的 `Access` 声明 `ct.Reads("cursor")` 或 `ct.Writes("cursor")` 后，多个读可以同时执行，写入会等待同一资源上更早的读写完成。排队中的写操作不会被后来者插队。还可以根据参数里的稳定资源 ID 动态计算读写范围。

```go
out := run.Batch(ctx, []ct.Call{
    {Name: "advance"},
    {Name: "read_position"},
    {Name: "read_zone"},
})
```

假设前两项分别写、读同一游标，最后一项读设备时区。时区可以先返回，位置查询会等移动结束。每项结果仍与原始下标对应，包括失败和取消。需要前一个结果的具体值时，等拿到回执再构造下一次调用。

- **并发范围**。默认在当前运行作用域内协调。`WithResourceScope` 可以让不同会话共同协调同一资源，同时保留各自的窗口归属。`WithMaxInFlight` 限制该范围内同时在途的调用数。
- **后端能力**。内存在同一存储对象内协调。共享 Redis 时，不同服务实例间可以共同排队、互斥、领取并交接回执。自定义存储的保证取决于它的一致性范围。没有唤醒接口时，等待方会定时重读。
- **语义依赖**。可选的 [System One 适配器](systemone/systemone.go) 支持 Jev 及其他实现同一判定协议的模型。它根据工具契约和参数判断交叠执行是否会改变观测或效果，只能增加先后约束。默认不请求外部判定服务。

判定模型与主 Agent 模型独立配置。在 Go 服务端指定网关和模型即可。

```go
import "github.com/gtoxlili/clienttools/systemone"

order, err := systemone.New(systemone.Config{
    BaseURL: "https://openrouter.ai/api/v1",
    Model:   os.Getenv("ORDER_MODEL"),
    APIKey:  os.Getenv("ORDER_API_KEY"),
})
if err != nil { return err }
broker, err := ct.New(tools, ct.WithOrderer(order))
```

`BaseURL` 包含版本和网关前缀，SDK 默认追加 `/decisions`。直连 TypeSafe 时使用 `BaseURL: "https://api.typesafe.ai/v1"` 和 `Path: "systemone"`。模型名按服务商提供的完整 ID 原样传递。启用后，工具名、描述和已校验参数会发送给指定的判定服务，可能产生费用。

通过 `systemone.Config.Transport` 传入已有的 `http.RoundTripper`，可以复用连接池、代理、证书或链路追踪。用 `Config.JSON` 指定编解码器，用 `Config.Timeout` 设置超时，默认五秒。适配器禁止重定向。已有自己的判定协议时，可以通过 `ct.WithOrderer` 传入判定函数。

模型可能多判或漏判依赖，必须互斥的操作仍要声明读写范围。单个判断缺失或不确定时，只约束相关调用对。整个判定服务出错时，仅当前批次改为按序执行，并发出 `ordering_fallback` 事件。详见[并发调度和故障边界](docs/concurrency.md)。

## 执行结果与边界

| 状态 | 可以确认的事实 |
| --- | --- |
| `ok` | 客户端确认完成，返回值通过了已声明的输出校验。 |
| `not_executed` | 没有发出执行许可，或客户端明确确认执行前已拒绝。 |
| `failed` | 客户端明确报告失败，可能存在部分效果。 |
| `unknown` | 操作可能已经发生，最终结果无法确认。 |

用户请求停止时，`broker.Drain(ctx, scope, run.ID(), grace)` 立即禁止新领取。已领取的调用可在宽限期和原回执期限中较早的一刻前交回结果。客户端 `client.drain()` 中断协作执行并保留回执通道。等在途调用收齐再关闭运行。撤权、销毁或代次替换时用 `broker.Stop` 或 `run.Close()` 立即封闭旧绑定。

默认领取窗口为 10 秒，领取后的回执窗口为 30 秒，运行最长有效 1 小时。调用上下文可以缩短等待。取消和替换会阻止后续领取，已经发出的许可无法强制撤回。客户端收到取消信号后通过 `AbortSignal` 协作停止。修改前仍需核对资源版本、当前身份和授权。

同一次调用至多发出一份许可，前提是协调器的已确认历史没有丢失或回滚。回执传输失败可以重发同一份回执，SDK 不会为重建回执再次执行原操作。新的模型调用有独立 ID。对于支付、发送、删除等操作，业务系统仍需处理幂等、授权和结果核对。

单进程默认使用内存。多实例可以共用 [Redis](docs/guide.md#multiple-replicas)，也可以实现 [Store](store/store.go) 的一致读取和原子条件写入。Redis 只协调调用，应用仍负责发布事件、恢复消息流和保存 Agent 执行状态。

用户需要长时间考虑的审批、选材和补充信息，适合由应用持久化后再恢复工作流。clienttools 处理能够在本轮内完成的客户端操作。

[协议与故障语义](docs/protocol.md) · [生态对照](docs/design.md) · [运行测试](CONTRIBUTING.md)

## 许可

本项目采用 [MIT + NO ANTHROPIC License（MITNA-1.0）](LICENSE)，属于源码可用项目。协议对 Anthropic 及特定处理场景设有排除条款，也规定了衍生作品与再分发的义务。使用前请阅读完整协议。
