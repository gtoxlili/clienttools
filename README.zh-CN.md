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
import ct "github.com/gtoxlili/clienttools"

broker, err := ct.New([]ct.Tool{{
    Name: "read_selection", Description: "Read the IDs of layers selected in this editor.",
}})
if err != nil { return err }
mux.Handle("/client-tools", broker.Handler(authenticatedScope))
```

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

## 执行结果与边界

| 状态 | 可以确认的事实 |
| --- | --- |
| `ok` | 客户端确认完成，返回值通过了已声明的输出校验。 |
| `not_executed` | 没有发出执行许可，或客户端明确确认执行前已拒绝。 |
| `failed` | 客户端明确报告失败，可能存在部分效果。 |
| `unknown` | 操作可能已经发生，最终结果无法确认。 |

默认领取窗口为 10 秒，领取后的回执窗口为 30 秒，运行最长有效 1 小时。调用上下文可以缩短等待。取消和替换会阻止后续领取，已经发出的许可无法强制撤回。客户端收到取消信号后通过 `AbortSignal` 协作停止。修改前仍需核对资源版本、当前身份和授权。

同一次调用至多发出一份许可，前提是协调器的已确认历史没有丢失或回滚。回执传输失败可以重发同一份回执，SDK 不会为重建回执再次执行原操作。新的模型调用有独立 ID。对于支付、发送、删除等操作，业务系统仍需处理幂等、授权和结果核对。

单进程默认使用内存。多实例可以共用 [Redis](docs/guide.md#multiple-replicas)，也可以实现 [Store](store/store.go) 的一致读取和原子条件写入。Redis 只协调调用，应用仍负责发布事件、恢复消息流和保存 Agent 执行状态。

用户需要长时间考虑的审批、选材和补充信息，适合由应用持久化后再恢复工作流。clienttools 处理能够在本轮内完成的客户端操作。

[协议与故障语义](docs/protocol.md) · [生态对照](docs/design.md) · [运行测试](CONTRIBUTING.md)

## 许可

本项目采用 [MIT + NO ANTHROPIC License（MITNA-1.0）](LICENSE)，属于源码可用项目。协议对 Anthropic 及特定处理场景设有排除条款，也规定了衍生作品与再分发的义务。使用前请阅读完整协议。
