# VerdorMobile（Flutter 三端）插件接入契约指引

> 适用端面：iOS / Android / HarmonyOS NEXT · 契约来源：`zephyr.core.v1.PluginService` & `NoticeService`

## 核心约束（承接 `spec/0005`）

1. **纯 Protobuf 消费，严禁下发 `.wasm` 或执行动态脚本**：所有插件代码留在 `VerdorDaemon` 宿主执行，移动端只通过 `package:grpc` 调用 `PluginService` 与订阅 `NoticeService`。
2. **语义主题 Token 映射原生 `ThemeData` / `ColorScheme`**：
   - 使用 [`semantic_tokens.json`](./semantic_tokens.json) 将 `tone` (`default | primary | muted | destructive | amber`) 与 `surface` (`base | card | elevated`) 映射至 `shadcn_ui` / `forui` 原生组件主题；
   - 保留各平台原生滚动阻尼、返回手势与全屏推入 Sheet（忽略桌面 `defaultWidthRatio`）。
3. **双指纹缓存与增量 Patch**：
   - 本地 SQLite 缓存 `(plugin_id, view_id, layout_hash, data_rev, document, state_json)`；
   - 切前台/重连时携带 `(known_layout_hash, known_data_rev)` 调用 `GetPluginView`，命中 `not_modified == true` 直接复用零重渲染；
   - 订阅 `NoticeService` 的 `PluginViewPatchedNotice` 与 `PluginUiEffectNotice` 做 Keyed 局部刷新。
4. **纯 `ui.iframe@v1` 诚实降级**：
   - 若插件声明 `mobile_fallback == "declarative"` 且提供 `ui.sdui@v1`，则自动渲染声明式视图；
   - 否则诚实展示插件概要、状态与已注册 AI 工具快捷触发列表。

## 生成 Dart gRPC Stub 与 Golden 验证

```bash
./flutter_codegen.sh /path/to/VerdorMobile/lib/gen/zephyr/core/v1
```

在 Flutter 单元测试中加载 [`sdui_golden_view.json`](./sdui_golden_view.json)、[`sdui_golden_patches.json`](./sdui_golden_patches.json) 与 [`link_card_golden.json`](./link_card_golden.json)，验证安全白名单表达式求值（零 `eval`）、`ViewPatch` 合并与 `LinkCard` 模板渲染与 Desktop / RustTUI 完全一致。
