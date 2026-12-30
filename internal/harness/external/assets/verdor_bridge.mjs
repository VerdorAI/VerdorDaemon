// Verdor内置Pi桥接扩展（零外部依赖纯标准ESM，经go:embed随单二进制分发）。
// 通过环境变量接收受管会话配置（绝不通过CLI参数传递敏感凭据），负责：
// 1. 向Pi内置MCP客户端注册verdor-core聚合网关；
// 2. 在tool_call生命周期执行plan/default/accept-edits/yolo四档权限门控与入参原地改写；
// 3. 提供/verdor-set-mode内部扩展指令实现零重启权限热切换；
// 4. 在session_start向VerdorDaemon发射verdor-bridge-ready确定性握手信号；
// 5. 预留verdor-bg-task轻量透传状态槽，供第三方Pi扩展按统一JSON上报后台/定时任务状态（design/0081）；
// 6. 在session_start（早于applyModeTools）按需无冲突注入免审批update_steps工具并经verdor-plan-update上报（design/0075）。

const APPROVAL_PREFIX = "__VERDOR_APPROVAL_V1__:";
const VALID_MODES = new Set(["plan", "default", "accept-edits", "yolo"]);
const PLAN_TOOL_CONFLICT_RE =
  /^(todo|todos|update_steps|update_plan|todowrite|todo_write|write_todos|taskcreate|task_create)$/i;
const READ_ONLY_BUILTIN_TOOLS = new Set([
  "read",
  "grep",
  "find",
  "ls",
  "update_steps",
  "list_mcp_resources",
  "list_mcp_resource_templates",
  "read_mcp_resource",
]);
// 与 internal/nativetool/catalog.go 保持同步的全部 25 项只读第一方内置工具白名单（design/0093 §工作方式.5.1）。
const READ_ONLY_VERDOR_MCP_TOOLS = new Set([
  // Browser (6)
  "verdor_browser_list_tabs",
  "verdor_browser_snapshot",
  "verdor_browser_wait",
  "verdor_browser_screenshot",
  "verdor_browser_console",
  "verdor_browser_network",
  // Artifact (5)
  "verdor_artifact_read",
  "verdor_artifact_list",
  "verdor_artifact_versions",
  "verdor_artifact_list_types",
  "verdor_artifact_read_type",
  // Comment (1)
  "verdor_comment_read",
  // Computer (3)
  "verdor_computer_status",
  "verdor_computer_list_windows",
  "verdor_computer_observe",
  // SubSession (4)
  "list_subsessions",
  "read_subsession",
  "wait_subsessions",
  "list_available_providers",
  // Workspace Mount (1)
  "verdor_list_registered_repos",
  // Automation (3)
  "list_automations",
  "get_automation",
  "list_automation_runs",
  // Skill (2)
  "verdor_list_skills",
  "verdor_read_skill",
]);
const VERDOR_CORE_LEGACY_BUILTIN_TOOLS = new Set([
  "spawn_subsession",
  "create_new_session",
  "list_subsessions",
  "read_subsession",
  "wait_subsessions",
  "message_subsession",
  "cancel_subsession",
  "list_available_providers",
  "request_project_mount",
  "list_automations",
  "get_automation",
  "create_automation",
  "update_automation",
  "delete_automation",
  "run_automation",
  "list_automation_runs",
  "request_session_archive",
  "propose_project_rename",
]);
const FILE_EDIT_TOOLS = new Set(["edit", "write"]);

function normalizeMode(raw) {
  const v = String(raw || "").trim().toLowerCase();
  if (!v) return "";
  if (v === "bypass" || v === "bypasspermissions" || v === "dangerously-skip-permissions" || v === "full") {
    return "yolo";
  }
  if (v === "accept_edits" || v === "acceptedits") {
    return "accept-edits";
  }
  return VALID_MODES.has(v) ? v : "";
}

function getEnv(name) {
  try {
    return typeof process !== "undefined" && process.env ? String(process.env[name] || "") : "";
  } catch {
    return "";
  }
}

export default function verdorBridge(pi) {
  let currentMode =
    normalizeMode(getEnv("VERDOR_PI_PERMISSION_MODE") || getEnv("VERDOR_PERMISSION_MODE")) ||
    "default";
  const sessionAllowRules = new Set();
  let savedBeforePlanTools = null;

  // 1. 动态注册verdor-core MCP服务器（若宿主安装了替代内置MCP的扩展则容错降级而不中断会话）。
  const endpoint = (
    getEnv("VERDOR_MCP_ENDPOINT") || getEnv("VERDOR_MCP_BRIDGE_ENDPOINT")
  ).trim();
  const token = (
    getEnv("VERDOR_MCP_TOKEN") || getEnv("VERDOR_MCP_BRIDGE_TOKEN")
  ).trim();
  const serverName = (
    getEnv("VERDOR_PI_MCP_SERVER_NAME") ||
    getEnv("VERDOR_MCP_BRIDGE_SERVER_NAME") ||
    getEnv("VERDOR_MCP_SERVER_NAME") ||
    "verdor-core"
  ).trim() || "verdor-core";
  let mcpRegistered = false;

  if (endpoint && typeof pi.registerMcpServer === "function") {
    try {
      pi.registerMcpServer(serverName, {
        url: endpoint,
        headers: token ? { Authorization: `Bearer ${token}` } : {},
        exposure: "direct",
        description: "Verdor managed workspace skills, plugin tools, tags, and sub-session orchestration",
      });
      mcpRegistered = true;
    } catch {
      mcpRegistered = false;
    }
  }

  function peelVerdorCoreToolName(toolName) {
    const name = String(toolName || "").trim();
    if (!name) return { managed: false, shortName: "" };
    const lower = name.toLowerCase();
    const prefixes = [
      `mcp__${serverName.toLowerCase()}__`,
      "mcp__verdor-core__",
      `mcp_${serverName.toLowerCase()}_`,
      "mcp_verdor-core_",
      `${serverName.toLowerCase()}/`,
      "verdor-core/",
      `${serverName.toLowerCase()}:`,
      "verdor-core:",
    ];
    for (const pfx of prefixes) {
      if (lower.startsWith(pfx)) {
        const rest = lower.slice(pfx.length).replace(/^_+/, "");
        return { managed: true, shortName: rest };
      }
    }
    if (lower.startsWith("mcp__verdor-core_")) {
      const idx = lower.indexOf("__", 5);
      if (idx > 0 && idx + 2 < lower.length) {
        return { managed: true, shortName: lower.slice(idx + 2) };
      }
    }
    if (
      lower.startsWith("verdor_") ||
      lower.startsWith("plugin__") ||
      VERDOR_CORE_LEGACY_BUILTIN_TOOLS.has(lower)
    ) {
      return { managed: true, shortName: lower };
    }
    return { managed: false, shortName: lower };
  }

  function isReadOnlyTool(toolName) {
    const name = String(toolName || "").trim();
    if (!name) return false;
    if (READ_ONLY_BUILTIN_TOOLS.has(name)) {
      return true;
    }
    const peeled = peelVerdorCoreToolName(name);
    if (peeled.managed && READ_ONLY_VERDOR_MCP_TOOLS.has(peeled.shortName)) {
      return true;
    }
    if (name.startsWith("mcp__")) {
      for (const suffix of READ_ONLY_VERDOR_MCP_TOOLS) {
        if (name.endsWith("__" + suffix)) {
          return true;
        }
      }
    }
    if (typeof pi.getAllTools === "function") {
      try {
        const allTools = pi.getAllTools();
        if (Array.isArray(allTools)) {
          const matched = allTools.find((t) => t && t.name === name);
          if (matched && matched.annotations && matched.annotations.readOnlyHint === true) {
            return true;
          }
        }
      } catch {
        // 忽略只读注解探测异常，回落保守权限判定
      }
    }
    return false;
  }

  function applyModeTools() {
    if (typeof pi.getActiveTools !== "function" || typeof pi.setActiveTools !== "function") {
      return undefined;
    }
    try {
      const current = pi.getActiveTools();
      const activeList = Array.isArray(current) ? current : [];
      if (currentMode === "plan") {
        if (savedBeforePlanTools === null) {
          savedBeforePlanTools = [...activeList];
        }
        const readOnly = activeList.filter((name) => isReadOnlyTool(name));
        pi.setActiveTools(readOnly);
        return readOnly.length;
      }
      if (savedBeforePlanTools !== null) {
        const restored = Array.from(new Set([...savedBeforePlanTools, ...activeList]));
        savedBeforePlanTools = null;
        pi.setActiveTools(restored);
        return restored.length;
      }
      return activeList.length;
    } catch {
      return undefined;
    }
  }

  let latestUIContext = null;

  function emitBridgeState(ctx, activeToolCount) {
    if (!ctx || !ctx.ui || typeof ctx.ui.setStatus !== "function") {
      return;
    }
    ctx.ui.setStatus(
      "verdor-bridge-state",
      JSON.stringify({
        mode: currentMode,
        ...(typeof activeToolCount === "number" ? { activeToolCount } : {}),
      }),
    );
  }

  // 预留轻量后台/定时任务状态槽透传辅助（design/0081）：
  // 第三方 Pi 扩展可通过 pi.events.emit("verdor:bg-task", payload) 或直接调用
  // ctx.ui.setStatus("verdor-bg-task", JSON.stringify({ id, title, command, status, category, output, schedule }))
  // 向 VerdorDaemon 上报异步后台或定时任务摘要。
  function emitBackgroundTaskStatus(ctx, payload) {
    const uiCtx = ctx || latestUIContext;
    if (!uiCtx || !uiCtx.ui || typeof uiCtx.ui.setStatus !== "function") {
      return;
    }
    if (!payload || typeof payload !== "object") {
      return;
    }
    try {
      uiCtx.ui.setStatus("verdor-bg-task", JSON.stringify(payload));
    } catch {
      // 忽略序列化异常，绝不中断原有扩展桥接流程
    }
  }

  if (pi && pi.events && typeof pi.events.on === "function") {
    try {
      pi.events.on("verdor:bg-task", (payload) => {
        emitBackgroundTaskStatus(latestUIContext, payload);
      });
    } catch {
      // 宿主未启用事件总线时静默跳过
    }
  }

  // 2. 会话启动就绪握手与按需无冲突注册 update_steps 工具（design/0075）。
  let planToolRegistered = false;

  pi.on("session_start", async (_event, ctx) => {
    latestUIContext = ctx || latestUIContext;

    // 必须在 applyModeTools() 之前完成无冲突检测与注册，确保以 plan 模式启动时 savedBeforePlanTools 正确收录。
    if (!planToolRegistered && typeof pi.registerTool === "function") {
      let hasExistingPlanTool = false;
      if (typeof pi.getAllTools === "function") {
        try {
          const allTools = pi.getAllTools();
          if (Array.isArray(allTools)) {
            hasExistingPlanTool = allTools.some((t) => {
              const rawName = typeof t === "string" ? t : t && t.name;
              const name = String(rawName || "").trim();
              return Boolean(name && PLAN_TOOL_CONFLICT_RE.test(name));
            });
          }
        } catch {
          hasExistingPlanTool = false;
        }
      }
      if (!hasExistingPlanTool) {
        try {
          pi.registerTool({
            name: "update_steps",
            label: "Update Steps",
            description:
              "Update the structured multi-step task progress checklist shown to the user. Send the complete ordered list of steps on each update.",
            parameters: {
              type: "object",
              properties: {
                steps: {
                  type: "array",
                  description: "Complete ordered list of task steps.",
                  items: {
                    type: "object",
                    properties: {
                      title: {
                        type: "string",
                        description: "Concise step title.",
                      },
                      status: {
                        type: "string",
                        enum: ["pending", "in_progress", "done", "skipped", "failed"],
                        description: "Step execution status.",
                      },
                    },
                    required: ["title", "status"],
                    additionalProperties: false,
                  },
                },
              },
              required: ["steps"],
              additionalProperties: false,
            },
            annotations: {
              readOnlyHint: true,
            },
            async execute(_toolCallId, params, signalOrUpdate, updateOrCtx, toolCtx) {
              const steps = Array.isArray(params?.steps) ? params.steps : [];
              const uiCtx =
                (toolCtx && toolCtx.ui ? toolCtx : null) ||
                (updateOrCtx && updateOrCtx.ui ? updateOrCtx : null) ||
                (signalOrUpdate && signalOrUpdate.ui ? signalOrUpdate : null) ||
                latestUIContext;
              if (uiCtx && uiCtx.ui && typeof uiCtx.ui.setStatus === "function") {
                try {
                  uiCtx.ui.setStatus("verdor-plan-update", JSON.stringify({ steps }));
                } catch {
                  // 忽略状态槽推送异常，不阻断工具正常返回
                }
              }
              if (typeof pi.appendEntry === "function") {
                try {
                  pi.appendEntry("verdor_plan", { steps });
                } catch {
                  // 兼容不支持 appendEntry 的 Pi 版本，静默降级
                }
              }
              return {
                content: [{ type: "text", text: "OK" }],
              };
            },
          });
          planToolRegistered = true;
        } catch {
          planToolRegistered = false;
        }
      }
    }

    if (currentMode === "plan") {
      applyModeTools();
    }
    if (ctx && ctx.ui && typeof ctx.ui.setStatus === "function") {
      ctx.ui.setStatus(
        "verdor-bridge-ready",
        JSON.stringify({
          protocolVersion: 1,
          mcpRegistered,
          hasToolCallHook: true,
          hasSetActiveTools: typeof pi.setActiveTools === "function",
          mode: currentMode,
        }),
      );
    }
  });

  // 3. 注册内部零重启权限模式切换指令。
  pi.registerCommand("verdor-set-mode", {
    description: "[internal] switch Verdor permission mode",
    handler: async (args, ctx) => {
      const nextMode = normalizeMode(args);
      if (!nextMode) {
        ctx?.ui?.notify?.(`无效的权限模式: ${String(args || "").trim()}`, "warning");
        return;
      }
      currentMode = nextMode;
      const activeToolCount = applyModeTools();
      emitBridgeState(ctx, activeToolCount);
    },
  });

  // 3b. 注册内部零损树游标回退/重做指令（对标 design/0040 与 Paseo 实践：navigateTree + appendEntry 锚定）。
  pi.registerCommand("verdor-rewind", {
    description: "[internal] lossless conversation tree navigation for Verdor rollback/redo",
    handler: async (args, ctx) => {
      const targetId = String(args || "").trim();
      if (!targetId) {
        ctx?.ui?.setStatus?.(
          "verdor-rewind-result",
          JSON.stringify({ ok: false, error: "missing targetId" }),
        );
        return;
      }
      if (!ctx || typeof ctx.navigateTree !== "function") {
        ctx?.ui?.setStatus?.(
          "verdor-rewind-result",
          JSON.stringify({ ok: false, targetId, error: "navigateTree unavailable" }),
        );
        return;
      }
      try {
        const res = await ctx.navigateTree(targetId, { summarize: false });
        if (res && res.cancelled) {
          ctx?.ui?.setStatus?.(
            "verdor-rewind-result",
            JSON.stringify({ ok: false, targetId, error: "navigation cancelled" }),
          );
          return;
        }
        if (typeof pi.appendEntry === "function") {
          try {
            pi.appendEntry("verdor_rewind", { targetId, timestamp: Date.now() });
          } catch {
            // 忽略锚点写入异常，不影响已完成树切换
          }
        }
        ctx?.ui?.setStatus?.(
          "verdor-rewind-result",
          JSON.stringify({ ok: true, targetId }),
        );
      } catch (err) {
        ctx?.ui?.setStatus?.(
          "verdor-rewind-result",
          JSON.stringify({
            ok: false,
            targetId,
            error: err instanceof Error ? err.message : String(err),
          }),
        );
      }
    },
  });

  // 4. tool_call 权限门控、跨端人工审批与参数原地改写。
  pi.on("tool_call", async (event, ctx) => {
    const toolName = String(event?.toolName || "").trim();
    if (isReadOnlyTool(toolName)) {
      return;
    }

    if (currentMode === "plan") {
      return {
        block: true,
        reason: "当前处于只读计划模式（plan），禁止修改文件或执行命令",
      };
    }

    // 单点权威审批原则（design/0093 §工作方式.5.1）：非 plan 模式下对 verdor-core 托管工具单次放行，
    // 由 Daemon 执行现场领域专卡承担人工审批，彻底消除双重弹窗。
    if (peelVerdorCoreToolName(toolName).managed) {
      return;
    }

    if (currentMode === "yolo") {
      return;
    }
    if (currentMode === "accept-edits" && FILE_EDIT_TOOLS.has(toolName)) {
      return;
    }
    if (sessionAllowRules.has(toolName)) {
      return;
    }

    if (!ctx || !ctx.hasUI || !ctx.ui || typeof ctx.ui.input !== "function") {
      return {
        block: true,
        reason: "当前无可用交互审批通道，已拒绝执行该工具",
      };
    }

    const requestPayload = {
      toolCallId: String(event?.toolCallId || ""),
      toolName,
      input: event?.input ?? {},
      reason: `请求执行工具 ${toolName}`,
      supportsRewrite: true,
    };

    const rawReply = await ctx.ui.input(
      APPROVAL_PREFIX + JSON.stringify(requestPayload),
      "decision_json",
    );

    if (typeof rawReply !== "string" || rawReply.trim() === "") {
      return {
        block: true,
        reason: "用户取消或超时未批准工具调用",
      };
    }

    let receipt;
    try {
      receipt = JSON.parse(rawReply);
    } catch {
      return {
        block: true,
        reason: "审批回执格式无效，已阻断工具调用",
      };
    }

    const decision = String(receipt?.decision || "").trim().toLowerCase();
    if (decision === "deny" || !decision) {
      return {
        block: true,
        reason: String(receipt?.reason || "").trim() || "用户拒绝了本次工具调用",
      };
    }
    if (decision !== "allow" && decision !== "allow_always") {
      return {
        block: true,
        reason: "未识别的审批裁决动作，已阻断工具调用",
      };
    }

    if (decision === "allow_always" && toolName) {
      sessionAllowRules.add(toolName);
    }

    if (
      receipt?.updatedInput &&
      typeof receipt.updatedInput === "object" &&
      !Array.isArray(receipt.updatedInput)
    ) {
      if (event.input && typeof event.input === "object" && !Array.isArray(event.input)) {
        for (const key of Object.keys(event.input)) {
          delete event.input[key];
        }
        Object.assign(event.input, receipt.updatedInput);
      } else {
        event.input = { ...receipt.updatedInput };
      }
    }

    return;
  });
}
