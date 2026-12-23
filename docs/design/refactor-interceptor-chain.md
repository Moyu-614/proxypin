# 拦截器链重构方案

> 基线：`0b06a63`（ProxyPin 1.4.2，Flutter/Dart，Apache-2.0）
> 范围：`lib/network` 代理引擎的拦截器链，不涉及 UI 与品牌改名
> 目标：让"新增一个功能 = 新增一个 Interceptor 并注册"，链路可测试、可编排、可插拔

---

## 一、现状解剖

### 1.1 请求怎么穿过链

入口在 `lib/network/bin/server.dart:109-139`，`_start()` 里硬编码了 8 个拦截器：

```dart
List<Interceptor> interceptors = [
  Hosts(), RequestMapInterceptor.instance, RequestRewriteInterceptor.instance,
  ScriptInterceptor(), RequestBlockInterceptor(), RequestBreakpointInterceptor.instance,
  NetworkConditionInterceptor.instance, ReportServerInterceptor(),
];
interceptors.sort((a, b) => a.priority.compareTo(b.priority));
```

实际执行在 `lib/network/handle/http_proxy_handle.dart`，分四段：

| 阶段 | 位置 | 语义 |
|---|---|---|
| ① `onRequest` 循环 | `forward()` L123-133 | 依次调用，任一返回 `null` → 关闭连接并终止 |
| ② `execute` 循环 | `forward()` L136-144 | 依次调用，任一返回非空 `HttpResponse` → 直接回写客户端并短路（Mock/映射用） |
| ③ 转发上游 | `forward()` L146-162 | 先链外调 `RequestRewriteInterceptor.instance.getRedirectRule()` 判重定向，再写远端 |
| ④ `onResponse` 循环 | `HttpResponseProxyHandler._channelRead()` L391-402 | 依次调用，任一返回 `null` → 关闭连接；全部通过后 `listener.onResponse` 再写回客户端 |

另有 `preConnect`（`_getRemoteChannel()` L289）和 `onError`（`exceptionCaught()` L57）两个钩子。

### 1.2 现有优先级

| 拦截器 | priority | 钩子 |
|---|---|---|
| `Hosts` | -1000 | `preConnect` |
| `RequestMapInterceptor` | 0（默认） | `execute` 返回映射响应 |
| `RequestRewriteInterceptor` | 0（默认） | `onRequest` + 链外 `getRedirectRule` |
| `RequestBreakpointInterceptor` | 0（默认） | `onRequest`/`onResponse`，`ExpiringCache<String, Completer>` 挂起等待 UI |
| `ScriptInterceptor` | 10 | `onRequest`/`onResponse` 跑 JS |
| `RequestBlockInterceptor` | 1000 | `onRequest`/`onResponse` 返回 null |
| `ReportServerInterceptor` | 1000 | — |
| `NetworkConditionInterceptor` | 1100 | — |

### 1.3 七个具体问题

1. **链是硬编码的**：增删拦截器要改 `server.dart`，且拦截器实例化方式不统一（有的 `new`，有的 `.instance` 单例）。
2. **`priority` 是魔法数字**：`-1000 / 0 / 10 / 1000 / 1100` 散落在 6 个文件里；`RequestBlockInterceptor` 与 `ReportServerInterceptor` 同为 1000，而 Dart 的 `List.sort` 不保证稳定排序，两者先后未定义。
3. **接口没有上下文**：`Interceptor` 的 5 个钩子只收 `HttpRequest`/`HttpResponse`，拿不到连接、配置快照、请求级状态，拦截器只能各自去 `await XxxManager.instance` 取全局单例 → 难单测、难并发隔离。
4. **越链调用**：重定向判断被拆成两处（`RequestRewriteInterceptor.onRequest` 里一套、`forward()` L146 又调一次 `getRedirectRule`），改重写规则要同时看两个地方。
5. **`null` 承载三种语义**：`onRequest` 返回 null = 中止、`onResponse` 返回 null = 关连接、`execute` 返回 null = 继续，没有显式结果类型。
6. **错误策略不统一**：脚本异常在 `ScriptInterceptor.onResponse` 内部 catch 成 `status=-1` 的伪响应；其他异常走 `exceptionCaught` → 全链 `onError`。无超时保护，一个拦截器卡住整条连接就挂着。
7. **配置存储重复十份**：每个 manager 各自一个 `getApplicationSupportDirectory()/xxx.json`，各自写 `_load()` / `flushConfig()`，没有版本号与迁移。

测试现状：`test/` 下 86 个测试文件，只有 `request_rewrite_interceptor_test.dart` 直接测了拦截器，链本身零覆盖。

---

## 二、目标设计

```
HttpProxyChannelHandler
        │  只负责编解码与 IO
        ▼
InterceptorPipeline  ──────►  InterceptorRegistry
  dispatchRequest()              注册表：Stage → [Interceptor]
  dispatchResponse()             启停开关、顺序、内置/自定义
  dispatchPreConnect()
        │
        ▼
Interceptor（接口不变味，只加 Context 与显式 Outcome）
  preConnect / onRequest / execute / onResponse / onError
```

核心变化四条：

1. **抽出 `InterceptorPipeline`**：把 `forward()` 里的三个循环和 `_channelRead()` 里的响应循环整体搬进来，`HttpProxyChannelHandler` 只保留 IO 与协议细节。链从此可脱离 Socket 单测。
2. **显式结果类型**：`InterceptorOutcome`（`continueWith(request)` / `respond(response)` / `abort(reason)`），取代 `null` 的隐式语义；现有拦截器通过适配层零改动兼容。
3. **`Stage` 枚举代替 priority**：`preConnect → hostResolve → requestRewrite → mockResponse → script → block → breakpoint → forward → responseTransform → observe`，同 Stage 内按注册顺序稳定执行（`List.sort` 换为显式 `stage.index` 桶排序）。
4. **`InterceptorContext`**：请求级上下文（requestId、channel、配置快照、`scratch` 共享 Map、logger、deadline），拦截器不再直接摸单例。

---

## 三、核心骨架（示意代码）

### 3.1 接口与结果类型 `lib/network/pipeline/interceptor.dart`

```dart
enum Stage {
  preConnect(0), hostResolve(100), requestRewrite(200), mockResponse(300),
  script(400), block(500), breakpoint(600), forward(700),
  responseTransform(800), observe(900);

  const Stage(this.order);
  final int order;
}

sealed class InterceptorOutcome {
  const InterceptorOutcome();
  factory InterceptorOutcome.continueWith(HttpRequest r) => _Continue(r);
  factory InterceptorOutcome.respond(HttpResponse r) => _Respond(r);
  factory InterceptorOutcome.abort(String reason) => _Abort(reason);
}

class InterceptorContext {
  final String requestId;
  final Channel? channel;
  final Map<String, Object?> scratch = {}; // 请求级共享状态
  final DateTime deadline;
  InterceptorContext({required this.requestId, this.channel, required this.deadline});
}

abstract class Interceptor {
  Stage get stage;
  String get name => runtimeType.toString();
  bool get enabled => true;
  bool get failOpen => true; // 抛异常时放行还是拦截

  Future<HostAndPort> preConnect(InterceptorContext ctx, HostAndPort host) async => host;
  Future<InterceptorOutcome> onRequest(InterceptorContext ctx, HttpRequest request) async =>
      InterceptorOutcome.continueWith(request);
  Future<HttpResponse?> execute(InterceptorContext ctx, HttpRequest request) async => null;
  Future<InterceptorOutcome> onResponse(InterceptorContext ctx, HttpRequest request, HttpResponse response) async =>
      InterceptorOutcome.respond(response);
  Future<void> onError(InterceptorContext ctx, HttpRequest? request, Object error, StackTrace trace) async {}
}
```

### 3.2 管线 `lib/network/pipeline/interceptor_pipeline.dart`

```dart
class InterceptorPipeline {
  final List<Interceptor> _chain; // 构造时按 stage.order 稳定排序并过滤 enabled
  InterceptorPipeline(List<Interceptor> chain)
      : _chain = [...chain.where((e) => e.enabled)]..sort((a, b) => a.stage.order.compareTo(b.stage.order));

  Future<RequestDispatchResult> dispatchRequest(InterceptorContext ctx, HttpRequest request) async {
    var req = request;
    for (final it in _chain) {
      final outcome = await _guard(ctx, it, () => it.onRequest(ctx, req));
      switch (outcome) {
        case _Continue(:final request): req = request;
        case _Respond(:final response): return RequestDispatchResult.responded(response);
        case _Abort(:final reason): return RequestDispatchResult.aborted(reason);
      }
    }
    for (final it in _chain) {
      final resp = await _guard(ctx, it, () => it.execute(ctx, req));
      if (resp != null) return RequestDispatchResult.responded(resp);
    }
    return RequestDispatchResult.forward(req);
  }
  // dispatchResponse 同构，略
}
```

`_guard` 负责三件事：单拦截器超时（默认 5s，`breakpoint` 显式豁免）、异常按 `failOpen` 决定放行或中止、`onError` 回调。`forward()` 与 `_channelRead()` 改为调用 `pipeline.dispatchRequest/dispatchResponse`，其余代码不动。

### 3.3 注册表 `lib/network/pipeline/interceptor_registry.dart`

```dart
class InterceptorRegistry {
  final Map<Stage, List<Interceptor>> _byStage = {};

  void register(Interceptor it, {bool atFront = false}) {
    final list = _byStage.putIfAbsent(it.stage, () => []);
    atFront ? list.insert(0, it) : list.add(it);
  }

  InterceptorPipeline build() => InterceptorPipeline([
        for (final s in Stage.values) ...?_byStage[s],
      ]);

  /// 内置 8 个，等价迁移自 server.dart 的硬编码列表
  /// （stage 由各拦截器自己 override 声明，见 3.1）
  static InterceptorRegistry defaultRegistry() => InterceptorRegistry()
    ..register(Hosts())
    ..register(RequestMapInterceptor.instance)
    ..register(RequestRewriteInterceptor.instance)
    ..register(ScriptInterceptor())
    ..register(RequestBlockInterceptor())
    ..register(RequestBreakpointInterceptor.instance)
    ..register(NetworkConditionInterceptor.instance)
    ..register(ReportServerInterceptor());
}
```

`server.dart` 里那 8 行列表换成 `InterceptorRegistry.defaultRegistry().build()`；注册顺序即同 Stage 内的稳定顺序，1000 并列的歧义随之消失。

### 3.4 目录落位

```
lib/network/pipeline/
  interceptor.dart          # Stage / Outcome / Context / 接口
  interceptor_pipeline.dart # 链执行、超时、错误策略
  interceptor_registry.dart # 注册表
  adapters.dart             # 旧 priority 拦截器 → 新接口的适配（迁移期用）
lib/network/components/     # 现有 8 个拦截器原地不动，逐个迁入 pipeline/builtin/
```

---

## 四、分阶段迁移路线

每个阶段独立可编译、可回滚，上一阶段验收通过再进下一阶段。

| 阶段 | 内容 | 涉及文件 | 验收 |
|---|---|---|---|
| **P0 固化行为** | 新增 `test/interceptor_pipeline_test.dart`，用假拦截器覆盖：`onRequest` 返 null 断链、`execute` 返响应短路、`onResponse` 返 null 关连接、同优先级顺序、`preConnect` 改写目标、异常走 `onError`。不改生产代码。 | `test/` 新增 1 文件 | `flutter test` 全绿 |
| **P1 抽管线** | 新建 `pipeline/interceptor.dart` 与 `interceptor_pipeline.dart`；把 `forward()` 三段循环与 `_channelRead()` 响应循环搬进管线；旧拦截器经 `adapters.dart` 适配（旧 `priority` 映射到 `Stage`）。**行为零变化**。 | `handle/http_proxy_handle.dart`、`pipeline/*` | P0 测试 + 既有 86 个测试全绿；diff 不触及任何 `components/*` |
| **P2 注册表化** | `InterceptorRegistry` 替换 `server.dart` 硬编码；`Stage` 取代 priority；修掉 1000 并列；`server.dart` 只剩 `registry.build()`。 | `bin/server.dart`、`pipeline/interceptor_registry.dart` | 启动后抓包功能与重构前逐项对比一致 |
| **P3 上下文与容错** | 引入 `InterceptorContext`（请求级 `scratch`、deadline）；`_guard` 加 5s 超时（breakpoint 豁免）与 `failOpen`；`ScriptInterceptor` 的异常处理改走统一 `onError`，不再伪造 `status=-1` 响应。 | `pipeline/*`、`components/script.dart` | 注入慢拦截器不再拖死连接；脚本报错仍可见于 UI |
| **P4 收口与扩展示例** | 把越链的 `getRedirectRule` 收回 `RequestRewriteInterceptor.onRequest`（重定向作为 `respond` 之外的显式动作）；manager 配置存储抽 `ConfigStore` 基类（版本号 + 原子写）；用新模板落一个示例拦截器 `HeaderInjectInterceptor` 验证扩展性。 | `components/request_rewrite.dart`、`manager/*`、`pipeline/builtin/` | 示例拦截器仅新增 1 文件 + 1 行注册即可生效 |

**新增功能模板**（P4 之后）：

```dart
// 1. 写一个拦截器
class HeaderInjectInterceptor extends Interceptor {
  @override
  Stage get stage => Stage.requestRewrite; // 决定在链上的位置
  @override
  Future<InterceptorOutcome> onRequest(InterceptorContext ctx, HttpRequest request) async {
    request.headers.set('X-Debug', '1');
    return InterceptorOutcome.continueWith(request);
  }
}

// 2. 注册（一行）
registry.register(HeaderInjectInterceptor());
```

需要可配置时再加一个 `XxxManager`（继承 `ConfigStore`）与一个 UI 开关页，链本身不用动。

---

## 五、风险与红线

- **断点与多窗口**：`RequestBreakpointInterceptor` 靠 `ExpiringCache<String, Completer>` 挂起，`ui/component/multi_window.dart` 与 `ui/mobile/debug/breakpoint_executor.dart` 直接引用它。P1 适配层必须保留 `instance` 单例身份，P3 的超时豁免要显式配给它，否则断点会被 5s 超时打断。
- **H2 响应早于请求关联**：`_channelRead()` 在 `request == null` 时直接透传、不走链，这条旁路必须原样保留。
- **`execute` 语义**：现有 `RequestMapInterceptor` 依赖 `execute` 返回响应短路，P1 不要顺手改成 `onRequest`，语义合并留到 P4 单独做。
- **流式协议**：`relay_handle`、`websocket_handle`、`sse_handle` 不走这条链，重构范围外，别误伤。
- **许可证**：所有新文件沿用 Apache-2.0 文件头；改动过的原文件按 2.0 要求在文件头注明"已修改"。

---

## 六、建议的第一刀

从 **P0 + P1** 开始，两天内能拿到一个"行为不变但链可单测"的版本，这是后面所有注入功能的地基。先做 P0 的测试文件，把现有 6 种链行为钉死，再动 `http_proxy_handle.dart`。
