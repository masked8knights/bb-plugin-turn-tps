import fs from "node:fs";
import path from "node:path";
import os from "node:os";

export interface UsageEvent {
  seq: number;
  type: string;
  createdAt: number;
  scope: { kind: string; turnId?: string };
  data: unknown;
}

export interface Turn {
  startedAt?: number;
  completedAt?: number;
  tokens: number;
  hasUsage: boolean;
  // Model streaming time only: agentMessage + reasoning item start->completed.
  genMs: number;
}

export interface IngestState {
  afterSeq: number;
  turns: Map<string, Turn>;
  // item id -> startedAt, kept per thread so ids cannot leak between threads.
  itemStartedAt: Map<string, number>;
  providerThreadId?: string;
}

// Output speed above this is treated as incomplete timing data rather than a
// real generation rate. Frontier models stream well below it; the old
// cumulative-token accounting produced rates in the thousands.
const MAX_PLAUSIBLE_TPS = 400;

export interface CalculatedTurnStat {
  threadId: string;
  turnId: string;
  durationMs: number;
  durationFormatted: string;
  tokens: number;
  tps: number;
  label: string;
  badgeText: string;
  tooltip: string;
}

export function createState(): IngestState {
  return {
    afterSeq: 0,
    turns: new Map<string, Turn>(),
    itemStartedAt: new Map<string, number>(),
    providerThreadId: undefined,
  };
}

export function ingest(state: IngestState, events: UsageEvent[]): void {
  for (const e of events) {
    if (e.seq <= state.afterSeq) continue;
    state.afterSeq = e.seq;

    if (e.data && typeof e.data === "object" && "providerThreadId" in e.data) {
      const pid = e.data.providerThreadId;
      if (typeof pid === "string" && pid.length > 0) {
        state.providerThreadId = pid;
      }
    }

    const id = e.scope.kind === "turn" ? e.scope.turnId : undefined;
    const turn = id ? state.turns.get(id) ?? { tokens: 0, hasUsage: false, genMs: 0 } : undefined;
    if (id && turn) state.turns.set(id, turn);
    if (turn && e.type === "turn/started") turn.startedAt ??= e.createdAt;
    if (turn && e.type === "turn/completed") turn.completedAt = e.createdAt;
    if (e.type === "item/started" || e.type === "item/completed") {
      const raw = e.data as { item?: { type?: unknown; id?: unknown } } | null;
      const item = raw && typeof raw === "object" && raw.item && typeof raw.item === "object" ? raw.item : null;
      if (turn && item && (item.type === "agentMessage" || item.type === "reasoning") && typeof item.id === "string") {
        if (e.type === "item/started") {
          state.itemStartedAt.set(item.id, e.createdAt);
        } else {
          const startedAtMs = state.itemStartedAt.get(item.id);
          if (startedAtMs !== undefined) {
            turn.genMs += Math.max(0, e.createdAt - startedAtMs);
            state.itemStartedAt.delete(item.id);
          }
        }
      }
      continue;
    }

    if (e.type !== "thread/tokenUsage/updated") continue;

    if (!e.data || typeof e.data !== "object" || !("tokenUsage" in e.data)) continue;
    const usageObj = e.data.tokenUsage;
    if (!usageObj || typeof usageObj !== "object") continue;

    // `last` is the output of the request that just finished. `total` is a
    // cumulative provider counter that spans turns and resets across provider
    // restarts, so differencing it attributes unrelated requests to a turn.
    let last: number | undefined;
    if ("last" in usageObj && usageObj.last && typeof usageObj.last === "object" && "outputTokens" in usageObj.last) {
      const val = (usageObj.last as { outputTokens?: unknown }).outputTokens;
      if (typeof val === "number" && Number.isFinite(val) && val >= 0) {
        last = val;
      }
    }

    if (last === undefined) continue;

    if (turn) { turn.tokens += last; turn.hasUsage = true; }
  }
}

const sessionFileCache = new Map<string, string>();

export function getOmpSessionFile(providerThreadId: string): string | null {
  const cached = sessionFileCache.get(providerThreadId);
  if (cached && fs.existsSync(cached)) return cached;

  // The provider-pi bridge writes its own session file per provider thread;
  // prefer it over the ~/.omp scan, which never matches bridged sessions.
  const bridgePath = path.join(os.homedir(), ".bb", "plugins", "provider-pi", "bridge-data", "sessions", `${providerThreadId}.jsonl`);
  if (fs.existsSync(bridgePath)) {
    sessionFileCache.set(providerThreadId, bridgePath);
    return bridgePath;
  }

  const sessionsDir = process.env.PI_CODING_AGENT_DIR
    ? path.join(process.env.PI_CODING_AGENT_DIR, "sessions")
    : path.join(os.homedir(), ".omp", "agent", "sessions");

  if (!fs.existsSync(sessionsDir)) return null;

  try {
    const subdirs = fs.readdirSync(sessionsDir, { withFileTypes: true });
    for (const dirent of subdirs) {
      if (!dirent.isDirectory()) continue;
      const subpath = path.join(sessionsDir, dirent.name);
      const files = fs.readdirSync(subpath);
      for (const file of files) {
        if (file.endsWith(`_${providerThreadId}.jsonl`)) {
          const resolved = path.join(subpath, file);
          sessionFileCache.set(providerThreadId, resolved);
          return resolved;
        }
      }
    }
  } catch {
    return null;
  }
  return null;
}

export interface OmpTurnStat {
  outputTokens: number;
  durationMs: number;
}

export function getOmpSessionTurns(providerThreadId: string): OmpTurnStat[] | null {
  const sessionFile = getOmpSessionFile(providerThreadId);
  if (!sessionFile) return null;

  try {
    const content = fs.readFileSync(sessionFile, "utf8");
    const turns: OmpTurnStat[] = [];
    let currentTurn: OmpTurnStat | null = null;
    const lines = content.split("\n");
    for (const line of lines) {
      if (!line.trim()) continue;
      try {
        const entry = JSON.parse(line) as unknown;
        if (!entry || typeof entry !== "object" || !("type" in entry) || entry.type !== "message") continue;
        if (!("message" in entry) || !entry.message || typeof entry.message !== "object") continue;
        const msg = entry.message;
        if (!("role" in msg) || typeof msg.role !== "string") continue;

        if (msg.role === "user") {
          if (currentTurn !== null) turns.push(currentTurn);
          currentTurn = { outputTokens: 0, durationMs: 0 };
        } else if (msg.role === "assistant" && currentTurn !== null) {
          if ("usage" in msg && msg.usage && typeof msg.usage === "object" && "output" in msg.usage) {
            const out = msg.usage.output;
            if (typeof out === "number" && Number.isFinite(out) && out > 0) {
              currentTurn.outputTokens += out;
            }
          }
          if ("duration" in msg && typeof msg.duration === "number" && Number.isFinite(msg.duration) && msg.duration > 0) {
            currentTurn.durationMs += msg.duration;
          }
        }
      } catch {
        // Ignore partial/invalid line
      }
    }
    if (currentTurn !== null) turns.push(currentTurn);
    return turns;
  } catch {
    return null;
  }
}

export function turnStats(state: IngestState, threadId: string): CalculatedTurnStat[] {
  const ompTurns = state.providerThreadId ? getOmpSessionTurns(state.providerThreadId) : null;
  const turnEntries = Array.from(state.turns.entries());
  const completedTurnCount = turnEntries.filter(([, turn]) => turn.completedAt !== undefined).length;
  // Pairing pi session turns by position is only safe when the session has one
  // turn per completed thread turn; otherwise it can borrow another turn's
  // token count.
  const alignedOmpTurns = ompTurns && ompTurns.length === completedTurnCount ? ompTurns : null;

  return turnEntries.map(([turnId, turn], turnIndex) => {
    if (turn.startedAt === undefined || turn.completedAt === undefined) return null;
    const completedBefore = turnEntries
      .slice(0, turnIndex)
      .filter(([, earlier]) => earlier.completedAt !== undefined).length;

    if (turn.hasUsage) {
      const durationMs = turn.completedAt - turn.startedAt;
      if (durationMs <= 0) return null;
      const seconds = durationMs / 1000;
      const durationFormatted = seconds < 60 ? `${seconds.toFixed(1)}s` : `${Math.floor(seconds / 60)}m ${(seconds % 60).toFixed(1)}s`;

      // Prefer the pi bridge session's own output total: bb's tokenUsage only
      // reflects the last request for bridged providers.
      const piTurn = alignedOmpTurns ? alignedOmpTurns[completedBefore] ?? null : null;
      const tokens = piTurn && piTurn.outputTokens > 0 ? piTurn.outputTokens : turn.tokens;

      // Generation speed: model streaming time only. Fall back to the wall
      // clock when no item timings (or session durations) were seen, and when
      // the measured window implies an impossible rate.
      const genMs = turn.genMs > 0 ? turn.genMs : piTurn?.durationMs ?? 0;
      if (genMs > 0) {
        const measuredTps = Number(((tokens * 1000) / genMs).toFixed(1));
        if (measuredTps <= MAX_PLAUSIBLE_TPS) {
          const genSeconds = genMs / 1000;
          const genFormatted = genSeconds < 60 ? `${genSeconds.toFixed(1)}s` : `${Math.floor(genSeconds / 60)}m ${(genSeconds % 60).toFixed(1)}s`;
          return {
            threadId, turnId, durationMs, durationFormatted, tokens, tps: measuredTps,
            label: `${measuredTps} tps`,
            badgeText: `${measuredTps} tps · ${tokens.toLocaleString()} output tok in ${genFormatted} streaming`,
            tooltip: `Generation speed: ${tokens.toLocaleString()} output tokens over ${genFormatted} of model streaming time. Tool waits and command runs are excluded. Full turn took ${durationFormatted}.`,
          };
        }
      }

      const tps = Number((tokens / (durationMs / 1000)).toFixed(1));
      // Even the wall-clock rate can be implausible when the token count is
      // inflated; showing nothing is better than a made-up number.
      if (tps > MAX_PLAUSIBLE_TPS) return null;
      return {
        threadId, turnId, durationMs, durationFormatted, tokens, tps,
        label: `${tps} tps`,
        badgeText: `${tps} tps · ${tokens.toLocaleString()} output tok in ${durationFormatted}`,
        tooltip: `Streaming timings for this turn were missing or implausible, so this is ${tokens.toLocaleString()} output tokens over the full ${durationFormatted} turn, including tool waits.`,
      };
    }

    if (alignedOmpTurns && completedBefore < alignedOmpTurns.length) {
      const ompTurn = alignedOmpTurns[completedBefore];
      if (ompTurn.outputTokens > 0 && ompTurn.durationMs > 0) {
        const durationMs = Math.round(ompTurn.durationMs);
        const tps = Number(((ompTurn.outputTokens * 1000) / ompTurn.durationMs).toFixed(1));
        const seconds = ompTurn.durationMs / 1000;
        const durationFormatted = seconds < 60 ? `${seconds.toFixed(1)}s` : `${Math.floor(seconds / 60)}m ${(seconds % 60).toFixed(1)}s`;
        return {
          threadId, turnId, durationMs, durationFormatted, tokens: ompTurn.outputTokens, tps,
          label: `${tps} tps`,
          badgeText: `${tps} tps · ${ompTurn.outputTokens.toLocaleString()} output tok in ${durationFormatted}`,
          tooltip: `OMP native generation speed: ${ompTurn.outputTokens.toLocaleString()} output tokens in ${durationFormatted} = ${tps} tok/s.`,
        };
      }
    }

    return null;
  }).filter((turn): turn is NonNullable<typeof turn> => turn !== null);
}
