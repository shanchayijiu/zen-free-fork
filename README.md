# opencode-zen-free-auth fork (self-maintained)

Fork of [@magpie-community/opencode-zen-free-auth](https://www.npmjs.com/package/@magpie-community/opencode-zen-free-auth) v0.1.28 (plus selected parts of v0.1.32), self-maintained for the magpie gateway. Original plugin © its upstream authors (see UPSTREAM-README.md / LICENSE).

Zen's free tier is only served to requests that look like OpenCode's own client. Upstream changes its gates without notice, so this fork tracks them with measured fixes.

## Fork additions over upstream 0.1.28

| Fix | File | What it does |
| --- | --- | --- |
| egress layer (t37) | `t37_egress.mjs` | Replaces the single upstream `fetch` with a multi-port egress: wave racing (16 concurrent attempts per wave, first clean 200 wins), IP-pool port 18980 first, home-broadband ports 19500-19522 serial fallback (16), budget 128 attempts, 240s deadline, keepalive:false (new TCP ⇒ new exit IP per attempt) |
| structured session IDs (t59) | `t37_egress.mjs` | `freshSession()` generates `ses_` IDs in identifier.ts semantics (bit-inverted 48-bit `~(now*0x1000+counter)`), matching what Zen started validating on 2026-11-20 |
| workspace rotation (t61) | `t37_egress.mjs` | Rewrites the env-block `Working directory:` / `Workspace root folder:` lines to a fresh random dir per attempt and sets `x-opencode-project` to the matching sha1 — Zen meters its daily allowance per workspace, so a constant dir gets exhausted |
| wave race guard (t62) | `t37_egress.mjs` | Per-attempt AbortController + done-flags: only not-yet-settled attempts get aborted; the winning response stream can no longer be killed by a late sibling (fixed `connection lost mid-reply`) |
| lane concurrency | `provider.mjs` | `maxConcurrency: 32` (auth export) — the original 2 saturated instantly under concurrent agents |
| tool-name gate | `provider.mjs` | `REFUSED_TOGETHER` additions: `cordis_inspect_list`+`cordis_inspect_query` pair rename; plus the v0.1.32 pairs (`exec_command`+`write_stdin`→`stdin_write`, `collaboration__spawn_agent`+`collaboration__wait_agent`→`agent_hold`) |
| limit notice (t72, from 0.1.32) | `provider.mjs` | `limitSaid()` annotates 429 replies with the upstream's official free-tier explanation |
| per-account model list cache (t72, from 0.1.32) | `opencode2.mjs` | LRU-32 cache of model lists so a dead provider endpoint doesn't resurrect delisted models |

Not ported from 0.1.32: the directory-resolution enhancement (no benefit for this fork's randomized paths) and the version bump.

## Deploy (magpie)

```sh
# copy this dir to the magpie host, e.g. /config/magpie/local-plugins/zen-free-fork-0.1.28
docker exec -i magpie sh -c 'cat > /config/magpie/local-plugins/zen-free-fork-0.1.28/provider.mjs' < provider.mjs   # ditto for the other files
magpie plugin off /config/magpie/local-plugins/zen-free-fork-0.1.28
magpie plugin on  /config/magpie/local-plugins/zen-free-fork-0.1.28
```

Requires a local mihomo (or any mixed-port proxy) exposing an IP-rotation pool on `172.31.0.1:18980` and home ports on `172.17.0.1:19500-19522`; edit `DEFAULT_PORTS` in `t37_egress.mjs` to match your setup. See the t37/t59/t61/t62/t70/t71 change notes in the egress file header comments.

## Notes

- Zen's gates move; expect to re-bisect when upstream tightens (watch for `FreeUsageLimitError` shapes and Cloudflare "Just a moment..." 403s).
- This fork is deployed against a self-managed proxy pool; no credentials are included in this repo (the plugin's shared `public` credential is injected by the gateway at runtime).
