// t37_egress.mjs — zen-free fork 的插件侧出口选择器（供 provider.mjs:839 接线）
//
// 设计目标：不改 mihomo，仅用 mihomo 已存在的 per-FB mixed listener
// （18950–18972）作为请求级 proxy，实现“选健康出口 / 换出口重试”。
//
// 关键修正（reviewer 2026-11-18）：
//  1) **超时只卡 TTFB（首包头），绝不卡 body 流**。早期版本把
//     AbortSignal.timeout(5000) 挂在整个 fetch 上，会杀掉所有 >5s 的响应
//     （住宅基线 TTFT p50≈9.9s、p90≈31s、glm 长尾 86s）。现在用 AbortController
//     只做首包头超时，fetch resolve（拿到 headers）后立刻 clearTimeout；
//     body 阶段只继承调用方 request.signal。
//  2) **换端口 ≠ 换出口 IP**：FB-18950 与 FB-18951 可能 now 都是 [韩国]₃（同一物理节点）。
//     因此重试时尽量用 mihomo API 读每个 FB 组的 `now`，只换到 `now` 不同的端口；
//     读不到就退化为运行时 429 冷却 + 轮转，不假设“换端口必换 IP”。
//  3) 不再默认硬编码端口黑名单（18967 会漂移成台湾好节点）。默认只按运行时 429/错误冷却；
//     可用 env `MAGPIE_ZEN_EGRESS_EXCLUDE` 显式排除。
//
// 接入方式（在 fork 的 provider.mjs 里）：
//   import { createEgress } from "./t37_egress.mjs";
//   const egress = createEgress();
//   const response = await egress.fetch(url, { method:"POST", headers, body, signal, redirect:"error" });
//
// 说明：
// - Bun fetch 支持 `proxy` 选项（string 或 {url, headers, respectNoProxy}）。
// - 不要设置 `Connection: close`（fetch 规范 forbidden header）；换端口本身就是换连接。
// - 流式响应一旦开始返回 headers，就不再重试（避免半截输出/重复 token）。

const DEFAULT_HOST = process.env.MAGPIE_ZEN_EGRESS_HOST || "172.17.0.1";
// 18980 是宿主 0.0.0.0 上的机房池入口（1995 节点 round-robin），容器内经默认网关 172.31.0.1 访问
const PF_HOST = process.env.MAGPIE_ZEN_PF_HOST || "172.31.0.1";
// 19500–19522（家宽口迁移后新段，原 18950–18972 已随 mihomo 重编排消失）+ 7890 聚合口；交给运行时健康分
// 机房 pf 19100–19221 只绑 127.0.0.1，bridge 网络的 magpie 够不到，不能放进候选集
const DEFAULT_PORTS = (process.env.MAGPIE_ZEN_EGRESS_PORTS ||
  "18980,19500,19501,19502,19503,19504,19505,19506,19507,19508,19509,19510,19511,19512,19513,19514,19515,19516,19517,19518,19519,19520,19521,19522,7890")
  .split(",").map((s) => Number(s.trim())).filter(Boolean);

const HARD_EXCLUDE = new Set(
  (process.env.MAGPIE_ZEN_EGRESS_EXCLUDE || "")
    .split(",").map((s) => Number(s.trim())).filter(Boolean),
);

// 只卡首包头；默认 45s（agent 长会话卡住时快速换 IP，正常首字 <15s），0=关闭。绝不用于 body 阶段。
const TTFB_MS = Number(process.env.MAGPIE_ZEN_TTFB_MS || 45000);

const RETRY_STATUS = new Set([429, 502, 503, 504]);
const COOLDOWN_429 = 10 * 60 * 1000;
// 18980 是 1995 节点轮换池：每次 keepalive:false 的新连接落到不同 IP。
// 对它的单次失败只归咎于当时那一个 IP，绝不归咎整个池 → 不累加 fail、不封池。
const POOL_PORT = 18980;
const POOL_RETRIES = Math.max(4, Math.min(256, Number(process.env.MAGPIE_ZEN_POOL_RETRIES || 128)));
const COOLDOWN_POOL = 0;      // 池入口永不冷却；下一发永远可以再抽一个新 IP
const COOLDOWN_ERR = 60 * 1000;

// t58: 池内并发抽数——一个 wave 同时抽 WAVE_SIZE 个新 IP（各自新连接/新 session）， t70: 默认 8→16——同预算下轮数减半、墙钟减半，赶在调用方 ~120s 超时前出结果。
// 任一拿到干净 200 立即胜出并取消其余。串行抽 128 个 IP 要 8min+，会被调用方 ~300s 超时记成 499。
const WAVE_SIZE = Math.max(1, Math.min(16, Number(process.env.MAGPIE_ZEN_WAVE || 16)));
// t58: 单请求墙钟上限：必须在调用方取消（~300s）之前给出确定答案（200 或 429），把 499 变回可控 429。
const DEADLINE_MS = Math.max(30000, Number(process.env.MAGPIE_ZEN_DEADLINE_MS || 240000));

// 可选：用 mihomo 只读 API 读每个 FB 组的 now（当前物理节点），避免换端口却换到同一 IP。
const MIHOMO_API = process.env.MAGPIE_MIHOMO_API || "http://172.17.0.1:9090";
const MIHOMO_SECRET = process.env.MAGPIE_MIHOMO_SECRET || "";
const NOW_TTL = 30 * 1000;

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }
function portToGroup(port) { return `FB-${port}`; }

// SOFT429：上游有时用 HTTP 200 + text/event-stream 返回 FreeUsageLimitError
// （Zen 对无 env 块/被拒工具名会“立即”返回 429；但网关链路也可能把它包成 200 SSE）。
// 在把响应交给 AI SDK 之前只 peek 第一段，若发现限额错误且尚未吐出任何内容 token，
// 丢弃该响应并换口重试——此时用户还没收到 token，不会重复输出。
// Parse protocol fields instead of searching arbitrary text: a normal answer may
// legitimately mention "free usage limit" and must not be retried.
function parsePayload(text) {
  // SSE frames carry JSON after `data:`; inspect each buffered frame rather
  // than searching arbitrary text (which may be ordinary answer content).
  const lines = String(text || "").split(/\r?\n/);
  for (let i = lines.length - 1; i >= 0; i--) {
    const line = lines[i].trim();
    if (!line) continue;
    const data = line.startsWith("data:") ? line.slice(5).trim() : line;
    if (data === "[DONE]") return { done: true };
    try { return JSON.parse(data); } catch {}
  }
  return null;
}
function classifyPayload(text) {
  let soft = false, content = false;
  for (const raw of String(text || "").split(/\r?\n/)) {
    const line = raw.trim();
    if (!line) continue;
    const data = line.startsWith("data:") ? line.slice(5).trim() : line;
    if (data === "[DONE]") { content = true; continue; }
    let obj;
    try { obj = JSON.parse(data); } catch { continue; }
    const err = obj?.error;
    if (err && typeof err === "object") {
      const type = String(err.type || err.code || "").toLowerCase();
      const msg = String(err.message || "").toLowerCase();
      if (type === "freeusagelimiterror" || type.includes("freeusagelimiterror") ||
          (type === "api_error" && /free\s*usage\s*limit/.test(msg))) soft = true;
    }
    const delta = obj?.choices?.[0]?.delta;
    if ((typeof delta?.content === "string" && delta.content.length > 0) ||
        (typeof delta?.reasoning === "string" && delta.reasoning.length > 0) ||
        (Array.isArray(delta?.tool_calls) && delta.tool_calls.length > 0) ||
        (delta?.function_call && typeof delta.function_call === "object")) content = true;
    if (/(?:output_text\.delta|content_block_delta|function_call_arguments\.delta)$/.test(String(obj.type || ""))) content = true;
  }
  return { soft, content };
}
function looksSoft429(text) { return classifyPayload(text).soft; }
function looksLikeContent(text) { return classifyPayload(text).content; }
function cleanHeaders(res) {
  const h = new Headers(res.headers);
  h.delete("content-length");
  h.delete("content-encoding");
  return h;
}
async function inspectFirstPayload(res, { maxBytes = 16384, signal } = {}) {
  if (signal?.aborted) throw signal.reason || new DOMException("Aborted", "AbortError");
  const ct = (res.headers.get("content-type") || "").toLowerCase();
  if (!ct.includes("text/event-stream")) {
    const buf = await res.arrayBuffer();
    const text = new TextDecoder().decode(buf);
    if (looksSoft429(text)) return { soft: true };
    return { soft: false, res: new Response(buf, { status: res.status, statusText: res.statusText, headers: cleanHeaders(res) }) };
  }
  const reader = res.body?.getReader();
  if (!reader) return { soft: false, res };
  const chunks = [];
  let total = 0;
  let text = "";
  const dec = new TextDecoder();
  // 只 peek 第一段；若上游迟迟不吐第一段，保持原流（不额外制造超时）。
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      chunks.push(value);
      total += value.byteLength;
      text += dec.decode(value, { stream: true });
      const classification = classifyPayload(text);
      // Once any output (including tool calls) is observed, retrying would
      // duplicate a partial response even if a later frame mentions a limit.
      if (classification.soft && !classification.content) {
        try { await reader.cancel(); } catch {}
        return { soft: true };
      }
      if (classification.content || total >= maxBytes) break;
    }
  } catch (e) {
    if (signal?.aborted) throw signal.reason || e;
    // peek 失败时按原样返回已缓存前缀，避免影响正常流
  }
  let pending = chunks.slice();
  let reading = false;
  const stream = new ReadableStream({
    async pull(controller) {
      if (reading) return;
      reading = true;
      try {
        if (pending.length) controller.enqueue(pending.shift());
        else {
          const { done, value } = await reader.read();
          if (done) controller.close();
          else controller.enqueue(value);
        }
      } catch (e) { controller.error(e); }
      finally { reading = false; }
    },
    async cancel(reason) {
      pending = [];
      try { await reader.cancel(reason); } catch {}
    },
  });
  return { soft: false, res: new Response(stream, { status: res.status, statusText: res.statusText, headers: cleanHeaders(res) }) };
}

export function createEgress(opts = {}) {
  const host = opts.host || DEFAULT_HOST;
  const pfHost = opts.pfHost || PF_HOST;
  const hostFor = (port) => (Number(port) === 18980 ? pfHost : host);
  const fetchImpl = opts.fetchImpl || ((...args) => fetch(...args)); // 测试可注入；生产用全局 fetch
  const configuredPoolRetries = Number.isFinite(opts.poolRetries) ? opts.poolRetries : POOL_RETRIES;
  const waveSize = Math.max(1, Math.min(16, Number.isFinite(opts.waveSize) ? opts.waveSize : WAVE_SIZE));
  const deadlineMs = Math.max(5000, Number.isFinite(opts.deadlineMs) ? opts.deadlineMs : DEADLINE_MS);
  const enableNow = opts.enableNow !== false && !!MIHOMO_SECRET; // 没 secret 就关掉，避免 401 噪声
  const ports = (opts.ports || DEFAULT_PORTS).filter((p) => !HARD_EXCLUDE.has(p));
  const state = new Map(ports.map((p) => [p, { fail: 0, cool: 0, last: 0, lastFailAt: 0, ok: true, ewma: 0, now: null, nowAt: 0 }]));
  async function resolveNow(port, force = false) {
    const s = state.get(port);
    if (!enableNow || !s) return null;
    const now = Date.now();
    if (!force && s.nowAt && now - s.nowAt < NOW_TTL) return s.now;
    try {
      const res = await fetch(`${MIHOMO_API}/proxies/${portToGroup(port)}`, {
        headers: MIHOMO_SECRET ? { authorization: `Bearer ${MIHOMO_SECRET}` } : {},
        signal: AbortSignal.timeout(1500),
        proxy: false,   // 控制面直连，别被容器 HTTP_PROXY 再代理一层
      });
      if (!res.ok) return s.now;
      const j = await res.json();
      s.now = j.now || null; s.nowAt = now;
      return s.now;
    } catch { return s.now; }
  }

  function pick(excludeNow = null, excludePool = false) {
    const now = Date.now();
    // 池入口：仅在调用方明确预算耗尽时排除；否则永不因失败/冷却被排除（它是 1995 IP 轮换池）
    const alive = ports.filter((p) => (p === POOL_PORT) ? !excludePool : (state.get(p).cool <= now));
    const pool = alive.length ? alive : ports; // 全冷却兜底：宁可重试刚冷却的口，也不能返回 undefined
    // Deterministic configured order: healthy 18980 remains preferred.
    const score = (p) => {
      const s = state.get(p);
      return [excludeNow && s.now === excludeNow ? 1 : 0, s.fail];
    };
    // Keep configured order as the deterministic tie-breaker: 18980 remains
    // first while healthy, instead of rr selecting a different sorted slot on
    // every call. Failed entries naturally fall behind healthy ports.
    let chosen = pool[0];
    for (const p of pool) {
      const a = score(p), b = score(chosen);
      if (a[0] < b[0] || (a[0] === b[0] && a[1] < b[1])) chosen = p;
    }
    return chosen; // defensive: pool is non-empty by construction
  }

  function mark(port, kind, ms) {
    const s = state.get(port);
    if (!s) return; // 防御：未知端口（如兜底返回值异常）不应抛错中断整个请求
    s.last = Date.now();
    if (kind === "ok") { s.fail = 0; s.ok = true; if (ms) s.ewma = s.ewma ? s.ewma * 0.7 + ms * 0.3 : ms; return; }
    if (port === POOL_PORT) {
      // 1995 节点轮换池：一次失败 = 当时那一个 IP 失败，与入口无关。
      // 不累加 fail、不冷却，保证下一发/下一次重试仍以它为首选抽新 IP。
      s.fail = 0; s.cool = Date.now() + COOLDOWN_POOL;
    } else {
      s.fail += 1;
      s.cool = Date.now() + (kind === "429" ? COOLDOWN_429 : COOLDOWN_ERR);
    }
    s.ok = false; s.lastFailAt = Date.now();
  }

  // agent 单会话多轮会固定 session 头；上游按 (IP, session) 双因子限流，
  // 因此每个请求都换一个合法 ses_ ID，覆盖四个 session 头。IP 轮换照旧。
  const SESSION_ALPH = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
  // 2026-11-20 实测（oc-free/t59 定性）：上游按 identifier.ts 结构校验 ses_ id——
  // 12 hex 必须是 (Date.now()*0x1000 + per-ms counter) 位反转后的 48bit 值（counter 小）；
  // 纯随机 hex 一律被 429 FreeUsageLimitError 拒（与额度无关）。合法 ses+随机/无 msg 头 → 200。
  let _sesStamp = 0, _sesCounter = 0;
  function freshSession() {
    const now = Date.now();
    if (now !== _sesStamp) { _sesStamp = now; _sesCounter = 0; }
    _sesCounter++;
    const current = BigInt(now) * 0x1000n + BigInt(_sesCounter);
    const value = (~current) & 0xffffffffffffn;
    const rnd = crypto.getRandomValues(new Uint8Array(14));
    let tail = "";
    for (const b of rnd) tail += SESSION_ALPH[b % 62];
    return "ses_" + value.toString(16).padStart(12, "0") + tail;
  }
  function freshProject() {
    // 40-hex，形状与 projectID(directory)=sha1("directory:<path>") 一致
    const b = crypto.getRandomValues(new Uint8Array(20));
    let out = "";
    for (const x of b) out += x.toString(16).padStart(2, "0");
    return out;
  }
  function freshWorkspaceDir() {
    // t61: 上游免费额度按 workspace（body env 块的 Working directory）记日配额；
    // 实测恒定目录当日打穿后全 429，随机目录 8/10~9/10 200（W-C/W-B 探针）。
    // 每次上游尝试换一个随机目录 = 等效每个请求来自全新 workspace。
    const b = crypto.getRandomValues(new Uint8Array(8));
    let out = "";
    for (const x of b) out += x.toString(16).padStart(2, "0");
    return "/home/user" + out;
  }
  function rewriteWorkspace(body, dir) {
    // body 是 JSON 序列化后的字符串；env 行形如 `Working directory: /path\n`，
    // 路径字符不含 `"` 与 `\`，故 [^"\\]* 安全停在转义边界。
    if (typeof body !== "string") return body;
    if (!body.includes("Working directory: ")) return body;
    // t61-r1 (review): 同时改写 Workspace root folder 行——生产 provider 注入的 env 块恒有
    // `Workspace root folder: <真实目录>`；只改 WD 会留下恒定 workspace 标识（与 t60 失败同构）。
    // 改写后 dir==root + "Is directory a git repo: no" 恰是真实非 git OpenCode 客户端形状。
    return body.replace(/(?:Working directory|Workspace root folder): [^"\\]*/g, (m) => m.slice(0, m.indexOf(":")) + ": " + dir);
  }
  function projectFor(dir) {
    // 与 provider.mjs projectID 完全一致：sha1("directory:<dir>")
    try {
      return new Bun.CryptoHasher("sha1").update("directory:" + dir).digest("hex");
    } catch {
      return freshProject();
    }
  }
  function withFreshSession(init) {
    const rotateSes = opts.rotateSession !== false;
    const rotateWs = opts.rotateWorkspace !== false;
    const rotateProj = opts.rotateProject !== false;
    if (!rotateSes && !rotateWs && !rotateProj) return init;
    const h = new Headers(init.headers || {});
    if (rotateSes) {
      const s = freshSession();
      h.set("x-opencode-session", s);
      h.set("x-opencode-session-id", s);
      h.set("x-session-affinity", s);
      h.set("x-session-id", s);
    }
    const ws = freshWorkspaceDir();
    if (rotateProj) h.set("x-opencode-project", rotateWs ? projectFor(ws) : freshProject());
    let body = init.body;
    if (rotateWs) body = rewriteWorkspace(body, ws);
    return body === init.body ? { ...init, headers: h } : { ...init, headers: h, body };
  }
  async function fetchOnce(url, init, port) {
    const t0 = Date.now();
    // 组合 signal：调用方 signal（管整个流）+ TTFB 定时器（只管首包头）
    const ttfb = new AbortController();
    const signal = init.signal ? AbortSignal.any([init.signal, ttfb.signal]) : ttfb.signal;
    let timer = null;
    if (TTFB_MS > 0) timer = setTimeout(() => ttfb.abort(new Error(`TTFB timeout ${TTFB_MS}ms`)), TTFB_MS);
    try {
      const freshInit = withFreshSession(init);
      const res = await fetchImpl(url, {
        ...freshInit,
        proxy: { url: `http://${hostFor(port)}:${port}`, respectNoProxy: false },
        keepalive: false,
        signal,
      });
      // headers 已到 → 取消 TTFB 定时器；body 阶段只受 init.signal 影响
      if (timer) { clearTimeout(timer); timer = null; }
      return { res, ms: Date.now() - t0, port };
    } catch (e) {
      if (timer) clearTimeout(timer);
      throw e;
    }
  }

  // t58 单次抽样：发一次请求并完整分类（干净200 / 429 / soft429 / transport / canceled）。
  // waveCtl 触发 = 本 wave 已有胜出者：静默丢弃该次尝试（不是调用方取消，不终止请求）。
  async function attemptOnce(url, init, port, ownCtl, flag) {
    const t0 = Date.now();
    // t58v2：每次尝试独立 controller——胜出者绝不能被“杀兄弟”的 abort 波及
    // （共享 waveCtl 时，胜出者自己的 fetch signal 也含它，响应体会被中途掐断）
    const sig = init.signal ? AbortSignal.any([init.signal, ownCtl.signal]) : ownCtl.signal;
    const attemptInit = { ...init, signal: sig };
    try {
      const { res, ms } = await fetchOnce(url, attemptInit, port);
      if (RETRY_STATUS.has(res.status)) {
        mark(port, res.status === 429 ? "429" : "5xx", ms);
        try { await res.body?.cancel(); } catch {}
        return { ok: false, status: res.status, soft: false, ms, port, errLayer: "http" };
      }
      let finalRes = res;
      if (res.status === 200 && res.body) {
        const checked = await inspectFirstPayload(res, { signal: init.signal });
        if (checked.soft) {
          mark(port, "429", ms);
          try { await res.body?.cancel(); } catch {}
          return { ok: false, status: 200, soft: true, ms, port, errLayer: "sse" };
        }
        finalRes = checked.res || res;
        // t62 僵尸流护栏：peek 期间被兄弟 abort（wave 已有胜出者）时，
        // 底层 reader 已死、inspectFirstPayload 会吞错包出死流——绝不能当 ok 返回。
        if (ownCtl.signal.aborted) {
          try { await finalRes?.body?.cancel(); } catch {}
          try { await res.body?.cancel(); } catch {}
          return { ok: false, canceled: true, ms: Date.now() - t0, port };
        }
      }
      mark(port, "ok", ms);
      return { ok: true, res: finalRes, ms, port };
    } catch (e) {
      if (init.signal?.aborted) throw e;                 // 调用方取消：终态，直接上抛
      if (ownCtl.signal.aborted) return { ok: false, canceled: true, ms: Date.now() - t0, port };
      mark(port, "err");
      return { ok: false, status: null, soft: false, ms: Date.now() - t0, port, errLayer: e?.name === "AbortError" ? "abort" : "transport", err: e };
    } finally {
      // t62 竞态护栏：本尝试一旦退出（任何路径），其 controller 不得再被兄弟 abort——
      // fetch signal = any(init.signal, ownCtl.signal) 管整个响应体生命周期，
      // 事后 abort 会把已返回的胜出者流中途掐死（= connection lost mid-reply）。
      if (flag) flag.done = true;
    }
  }

  const synthetic429 = (why) => new Response(
    JSON.stringify({ error: { type: "FreeUsageLimitError", message: "Free usage limit reached (" + why + ")" } }),
    { status: 429, headers: { "content-type": "application/json" } },
  );

  async function doFetch(url, init = {}, { tries = 3, onEvent, diagnostics = false } = {}) {
    const diag = true; // 安全白名单字段日志：attempt/wave/port/status/soft/retry/ms/keepalive/errorLayer
    const emit = (ev) => {
      const safe = { attempt: ev.attempt, wave: ev.wave, port: ev.port, status: ev.status,
        soft: ev.soft === true, retry: ev.retry === true, ms: ev.ms,
        connection: { keepalive: false }, errorLayer: ev.errorLayer };
      if (diag) {
        try { onEvent?.(safe); } catch {}
        try { console.error("[t37-egress]", JSON.stringify(safe)); } catch {}
      }
    };
    const poolRetries = configuredPoolRetries;
    const start = Date.now();
    const deadlineHit = () => Date.now() - start >= deadlineMs;
    let saw429 = false; let lastErr = null;
    let attemptNo = 0;

    // ---- 阶段一：池内 wave racing（18980，每 wave 并发抽 waveSize 个新 IP）----
    let waveIdx = 0;
    while (attemptNo < poolRetries && !deadlineHit()) {
      const k = Math.min(waveSize, poolRetries - attemptNo);
      const ctrls = Array.from({ length: k }, () => new AbortController());
      // t62：done 标记在 attemptOnce 退出前同步置位；abort 兄弟只杀"尚未返回"的尝试
      const flags = Array.from({ length: k }, () => ({ done: false }));
      const outcomes = await Promise.all(Array.from({ length: k }, (_, j) =>
        attemptOnce(url, init, POOL_PORT, ctrls[j], flags[j]).then((o) => {
          if (o.ok) for (let m = 0; m < k; m++) if (m !== j && !flags[m].done) { try { ctrls[m].abort(); } catch {} }
          return o;
        })
      ));
      const winner = outcomes.find((o) => o && o.ok);
      if (winner) {
        // t62：两个尝试都 ok（同时返回）时，落选者的活流必须显式 cancel 释放连接
        for (const o of outcomes) {
          if (o && o.ok && o !== winner) { try { await o.res?.body?.cancel(); } catch {} }
        }
        emit({ attempt: attemptNo + 1, wave: waveIdx + 1, port: winner.port, status: 200, retry: false, soft: false, ms: winner.ms });
        return winner.res;
      }
      for (const o of outcomes) {
        if (!o || o.canceled) continue;
        attemptNo += 1;
        if (o.errLayer === "http" && o.status === 429) saw429 = true;
        if (o.errLayer === "sse") saw429 = true;
        if (o.err) lastErr = o.err;
        emit({ attempt: attemptNo, wave: waveIdx + 1, port: o.port, status: o.status ?? null, retry: true, soft: o.soft === true, ms: o.ms, errorLayer: o.errLayer });
      }
      waveIdx += 1;
      if (attemptNo < poolRetries && !deadlineHit()) {
        await sleep(Math.min(800, 150 * 2 ** Math.min(waveIdx, 4)) + Math.random() * 100);
      }
    }

    // ---- 阶段二：住宅口串行 fallback（预算耗尽/接近时限才走；保留 mark 冷却语义）----
    for (let i = 0; i < 16 && !deadlineHit(); i++) {
      const port = pick(null, true);  // 池预算已用尽：排除池入口
      const started = Date.now();
      try {
        const { res, ms } = await fetchOnce(url, init, port);
        if (RETRY_STATUS.has(res.status)) {
          mark(port, res.status === 429 ? "429" : "5xx", ms);
          if (res.status === 429) saw429 = true;
          try { await res.body?.cancel(); } catch {}
          emit({ attempt: attemptNo + i + 1, port, status: res.status, retry: true, soft: false, ms, errorLayer: "http" });
        } else {
          let finalRes = res;
          if (res.status === 200 && res.body) {
            const checked = await inspectFirstPayload(res, { signal: init.signal });
            if (checked.soft) {
              mark(port, "429", ms);
              saw429 = true;
              try { await res.body?.cancel(); } catch {}
              emit({ attempt: attemptNo + i + 1, port, status: 200, soft: true, retry: true, ms, errorLayer: "sse" });
              continue;
            }
            finalRes = checked.res || res;
          }
          mark(port, "ok", ms);
          emit({ attempt: attemptNo + i + 1, port, status: res.status, retry: false, soft: false, ms });
          return finalRes;
        }
      } catch (e) {
        if (init.signal?.aborted) throw e;
        mark(port, "err");
        emit({ attempt: attemptNo + i + 1, port, status: null, retry: false, soft: false, ms: Date.now() - started, errorLayer: e?.name === "AbortError" ? "abort" : "transport" });
        lastErr = e;
      }
      if (i < 7 && !deadlineHit()) await sleep(Math.min(800, 150 * 2 ** i) + Math.random() * 100);
    }

    // ---- 预算/时限用尽：给调用方确定答案，绝不悬挂到被 300s 超时记 499 ----
    if (saw429) return synthetic429(waveIdx > 0 || attemptNo >= poolRetries ? "egress budget/deadline exhausted" : "all egress refused");
    if (lastErr) throw lastErr;
    return synthetic429("egress exhausted");
  }

  // 可选：启动/定期探测（只证明拨号/TLS 通，不预测 429）
  async function probe(port, { timeout = 2000 } = {}) {
    try {
      const res = await fetchImpl("https://opencode.ai/", {
        method: "GET",
        proxy: { url: `http://${hostFor(port)}:${port}`, respectNoProxy: false },
        keepalive: false,
        signal: AbortSignal.timeout(timeout),
      });
      return res.status >= 200 && res.status < 400;
    } catch { return false; }
  }

  return { fetch: doFetch, pick, mark, probe, resolveNow, ports, state };
}
