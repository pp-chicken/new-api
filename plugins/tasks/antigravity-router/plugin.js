const LEVELS = ["none", "minimal", "low", "medium", "high", "xhigh", "max", "thinking"];
const LOW_TO_HIGH = ["low", "medium", "high"];
const LOW_TO_XHIGH = ["low", "medium", "high", "xhigh"];
const MINIMAL_TO_HIGH = ["minimal", "low", "medium", "high"];

// 对应 CLIProxyAPI 模型目录中的 antigravity 条目，渠道可以独立编辑这份清单。
const DEFAULT_MODELS = [
  { id: "claude-opus-4-6-thinking" },
  { id: "claude-sonnet-4-6", levels: ["thinking"] },
  { id: "claude-opus-5-5-high", levels: LOW_TO_HIGH },
  { id: "claude-sonnet-5-5-high", levels: LOW_TO_HIGH },
  { id: "gemini-4-argon-high", levels: LOW_TO_HIGH },
  { id: "gemini-4-carbon-high", levels: LOW_TO_HIGH },
  { id: "gemini-4-hydrogen-xhigh", levels: LOW_TO_XHIGH },
  { id: "gemini-4-neon-xhigh", levels: LOW_TO_XHIGH },
  { id: "gemini-3.8-flash-high", levels: LOW_TO_HIGH },
  { id: "gemini-3.8-flash-tiered", levels: LOW_TO_HIGH },
  { id: "gemini-3-flash", levels: MINIMAL_TO_HIGH },
  { id: "gemini-3.1-flash-image", levels: ["minimal", "high"] },
  { id: "gpt-oss-120b-medium" },
  { id: "gemini-3.1-flash-lite", levels: MINIMAL_TO_HIGH },
  { id: "gemini-3.5-flash-lite", levels: MINIMAL_TO_HIGH },
];

export const meta = {
  apiVersion: 1,
  key: "antigravity-router",
  name: { en: "Antigravity model router", zh: "Antigravity 模型路由" },
  description: {
    en: "Routes native Gemini requests to the configured Antigravity model and thinking level",
    zh: "按型号和推理档位将 Gemini 原生请求转发到配置的 Antigravity 模型",
  },
  version: "1.0.0",
  author: { name: "本地维护者" },
  models: [
    "claude-opus-4-6", "claude-opus-4-6-thinking", "claude-sonnet-4-6",
    "claude-opus-5-5", "claude-opus-5-5-high", "claude-sonnet-5-5", "claude-sonnet-5-5-high",
    "gemini-4-argon", "gemini-4-argon-high", "gemini-4-carbon", "gemini-4-carbon-high",
    "gemini-4-hydrogen", "gemini-4-hydrogen-xhigh", "gemini-4-neon", "gemini-4-neon-xhigh",
    "gemini-3.8-flash", "gemini-3.8-flash-high", "gemini-3.8-flash-tiered", "gemini-3-flash",
    "gemini-3.1-flash-image", "gpt-oss-120b", "gpt-oss-120b-medium",
    "gemini-3.1-flash-lite", "gemini-3.1-flash-lite-preview", "gemini-3.5-flash-lite",
  ],
  relay: [{
    incoming_path: "/v1beta/models/{model}:generateContent",
    upstream_path: "/v1beta/models/{model}:generateContent",
    converter: "none",
    pass_through_body_enabled: true,
  }],
  channelConfig: {
    type: "object",
    properties: {
      upstreamModels: {
        type: "array",
        title: { en: "Upstream models", zh: "上游模型清单" },
        description: {
          en: "List the models served by this channel and add their client names to the channel’s supported models",
          zh: "填写此渠道可用的上游型号，并将客户端使用的名称加入渠道支持模型",
        },
        default: DEFAULT_MODELS,
        maxItems: 256,
        uniqueItems: true,
        items: {
          type: "object",
          title: { en: "Model", zh: "模型" },
          required: ["id"],
          properties: {
            id: {
              type: "string",
              title: { en: "Upstream model ID", zh: "上游模型 ID" },
              pattern: "^(gemini|claude|gpt-oss)-[a-z0-9]+([.-][a-z0-9]+)*$",
              maxLength: 128,
            },
            levels: {
              type: "array",
              title: { en: "Supported thinking levels", zh: "支持的推理档位" },
              description: {
                en: "Additional levels this ID accepts alongside its own suffix",
                zh: "此 ID 除自身后缀外还可以承接的档位",
              },
              uniqueItems: true,
              items: { type: "string", title: { en: "Level", zh: "档位" }, enum: LEVELS },
            },
          },
        },
      },
    },
  },
};

function splitModel(id) {
  const dash = id.lastIndexOf("-");
  const suffix = id.slice(dash + 1);
  const level = LEVELS.includes(suffix) ? suffix : "";
  let base = level ? id.slice(0, dash) : id;
  if (base === "gemini-3.1-flash-lite-preview") base = "gemini-3.1-flash-lite";
  return { base, level };
}

function field(object, camelCase) {
  if (!object || typeof object !== "object") return undefined;
  if (object[camelCase] !== undefined) return object[camelCase];
  const name = camelCase.toLowerCase();
  const key = Object.keys(object).find(k => k.replace(/_/g, "").toLowerCase() === name);
  return key === undefined ? undefined : object[key];
}

function structuredLevel(body) {
  const thinking = field(field(body, "generationConfig"), "thinkingConfig");
  const raw = field(thinking, "thinkingLevel");
  if (raw == null) return "";
  const level = typeof raw === "string" ? raw.trim().toLowerCase() : null;
  if (level === "" || level === "thinking_level_unspecified") return "";
  if (!LEVELS.includes(level)) throw new Error("Antigravity 路由：无法识别请求中的 thinkingLevel");
  return level;
}

// 设置块可以独占一个 part，也可以紧跟 USER_REQUEST 和 ADDITIONAL_METADATA。
// 逐个消费完整的顶层块，避免将用户引文或 SYSTEM_MESSAGE 中嵌套的标记用作设置。
function lastSettingsBlock(text) {
  if (typeof text !== "string" || !text.includes("<USER_SETTINGS_CHANGE>")) return null;
  let rest = text.trim();
  let block = null;
  while (rest) {
    const element = /^<([A-Z][A-Z0-9_]*)>([\s\S]*?)<\/\1>(?=\s|$)/.exec(rest);
    if (!element) return null;
    if (element[1] === "USER_SETTINGS_CHANGE") block = element[2];
    rest = rest.slice(element[0].length).trimStart();
  }
  return block;
}

function settingsLevel(contents, base) {
  if (!Array.isArray(contents)) return "";
  for (let i = contents.length - 1; i >= 0; i--) {
    const content = contents[i];
    if (!content || (content.role && content.role !== "user") || !Array.isArray(content.parts)) continue;
    for (let j = content.parts.length - 1; j >= 0; j--) {
      const block = lastSettingsBlock(content.parts[j]?.text);
      if (block === null) continue;
      const change = /\bmodel selection\b[^\r\n<>]*?\bfrom\s+[^\r\n<>]+?\s+to\s+([\w .-]+?)\s*\(([a-z]+)\)/i.exec(block);
      if (!change) return "";
      let displayID = change[1].trim().toLowerCase().replace(/\s+/g, "-");
      if (displayID.startsWith("claude-")) displayID = displayID.replace(/(\d)\.(\d+)/, "$1-$2");
      const level = change[2].toLowerCase();
      return splitModel(displayID).base === base && LEVELS.includes(level) ? level : "";
    }
  }
  return "";
}

function upstreamModel(model, body, catalog) {
  const { base, level: suffix } = splitModel(model);
  let candidates = catalog.filter(entry => splitModel(entry.id).base === base);
  const exact = candidates.find(entry => entry.id === model);
  if (suffix && exact) return exact.id;
  if (!candidates.length) throw new Error("Antigravity 路由：上游清单中没有型号 " + model);

  const level = suffix || structuredLevel(body) || settingsLevel(body?.contents, base);
  if (level) {
    const matchingSuffix = candidates.filter(entry => splitModel(entry.id).level === level);
    candidates = matchingSuffix.length ? matchingSuffix : candidates.filter(entry => entry.levels?.includes(level));
  } else {
    const sameName = exact || candidates.find(entry => entry.id === base);
    if (sameName) return sameName.id;
  }
  const ids = [...new Set(candidates.map(entry => entry.id))];
  if (ids.length === 1) return ids[0];
  const target = level ? model + " (" + level + ")" : model;
  if (!ids.length) throw new Error("Antigravity 路由：上游清单没有支持该档位的模型 " + target);
  throw new Error("Antigravity 路由：" + target + " 匹配到多个上游模型：" + ids.join(", "));
}

export function prepareRequest(ctx, req) {
  const route = /^\/v1beta\/models\/([a-z0-9][a-z0-9.-]*):(generateContent|streamGenerateContent)$/i.exec(req.path);
  if (!route) throw new Error("Antigravity 路由：无法识别 Gemini 生成路径");
  const target = upstreamModel(route[1].toLowerCase(), req.body, ctx.config.upstreamModels ?? DEFAULT_MODELS);
  const action = route[2] === "streamGenerateContent" ? ":streamGenerateContent?alt=sse" : ":generateContent";
  return { path: "/v1beta/models/" + target + action };
}
