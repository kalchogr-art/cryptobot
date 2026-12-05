// LIVE COPY V2.3 Stage18: consolidated source; all other project imports preserved.
import { serveLiveCopyDashboard } from './livecopy';
import { runLiveCopyAlerts } from "./livecopy-alerts";
export { LiveCopyControllerStage7 } from './livecopy';
import { TraderWatch } from './livecopy';
export { TraderWatch } from './livecopy';
import { runSwingEarlyCycle } from "./swing-hunter/swing-early-scanner";
import { runSwingEarlyExitCycle } from "./swing-hunter/swing-early-exit";
import { runSwingShortLive, monitorSwingShortLive, runSwingLiveCandidatesAudit } from "./hyperliquid/execution";
import { handleSwingHunterRequest } from "./swing-hunter/index";
import { swingFilterCron } from "./swing-hunter/swing-filter-cache";
import { scanAndLog as swingScanAndLog, settleSignals as swingSettleSignals } from "./swing-hunter/signal-logger";
            import { updateMLShadowLearning, getMLShadowStatus } from "./ml/shadow-learning";
            import { getHyperliquidAccountReadOnly } from "./hyperliquid/account";
            import { getHyperliquidSigningDiagnostic } from "./hyperliquid/signing-diagnostic";
            import { buildHyperliquidExecutionCandidate, monitorHyperliquidExecutionLifecycle, executeProgressiveWsTrigger, getHyperliquidOrderWireAudit, getHyperliquidLifecycleDiagnostic } from "./hyperliquid/execution";
            export { ProgressiveMonitor } from "./hyperliquid/progressive-monitor";

            // ============================================================
            // CRYPTOBOT V1.2 — MICROSTRUCTURE ENGINE
            // READ ONLY / NO TRADING
            //
            // Coins: BTC / ETH / SOL / XRP / BNB / DOGE / AVAX / LINK / SUI / HYPE
            //
            // FIXES / FEATURES:
            // - Closed candles used for historical volume/volatility/trend
            // - Live candle kept separately for live momentum
            // - 1m + 5m chart engine
            // - L2 top-5 / top-10 / distance-weighted order-book imbalance
            // - Spread / bid / ask liquidity
            // - Current Open Interest / Funding / Premium
            // - Combined MARKET LONG / SHORT score
            //
            // IMPORTANT:
            // - OI level is exposed, but OI CHANGE is not scored yet.
            //   We need stored historical snapshots for that.
            // - Funding is used only as a small contextual factor.
            // - Scores are strength/alignment scores, NOT profit probabilities.
            // - NO WALLET / NO PRIVATE KEY / NO ORDERS.
            //
            // Endpoints:
            // /
            // /health
            // /market
            // /candles?coin=BTC&interval=1m&limit=60
            // /book?coin=BTC
            // /chart?coin=BTC
            // /charts
            // /signal?coin=BTC
            // /signals
            // /debug-hyperliquid
            // ============================================================

            const VERSION = "V1.11.64 SWING TOP50 SNAPSHOT NOT NULL FIX";
            const HYPERLIQUID_INFO = "https://api.hyperliquid.xyz/info";

            const TRACKED_COINS = ["BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "AVAX", "LINK", "SUI", "HYPE", "ADA", "LTC", "BCH", "AAVE", "UNI", "NEAR", "OP", "ARB", "WIF", "TRX"] as const;
            // SWING-only universe. Legacy TRACKED_COINS remains unchanged for FAST and other modules.
            // Durable 24h snapshot in SWING_DB: worker isolates do not guarantee in-memory persistence.
            const SWING_UNIVERSE_TTL_MS = 24 * 60 * 60_000;
            const SWING_UNIVERSE_FALLBACK = [...TRACKED_COINS] as string[];
            async function getSwingDynamicUniverse(env: Env): Promise<{coins: string[]; source: string; refreshed_at: number | null}> {
              const d = (env as any).SWING_DB;
              if (!d?.prepare) return {coins: SWING_UNIVERSE_FALLBACK, source: "FALLBACK_NO_SWING_DB", refreshed_at: null};
              await d.prepare(`CREATE TABLE IF NOT EXISTS swing_dynamic_universe_cache
                (cache_key TEXT PRIMARY KEY, coins_json TEXT NOT NULL, refreshed_at INTEGER NOT NULL)`).run();
              const row: any = await d.prepare(`SELECT coins_json, refreshed_at FROM swing_dynamic_universe_cache
                WHERE cache_key='native_top50' LIMIT 1`).first();
              let cached: string[] = [];
              try {
                const x = JSON.parse(String(row?.coins_json ?? '[]'));
                if (Array.isArray(x)) cached = x.filter((c: unknown) => typeof c === 'string' && /^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$/.test(c));
              } catch { /* bad cache: fetch again */ }
              const refreshed = Number(row?.refreshed_at || 0);
              if (cached.length && Date.now() - refreshed < SWING_UNIVERSE_TTL_MS)
                return {coins: cached.slice(0, 50), source: "D1_24H_CACHE", refreshed_at: refreshed};
              try {
                const response: any = await hyperliquid({type: 'metaAndAssetCtxs'});
                const [meta, ctxs] = response;
                if (!Array.isArray(meta?.universe) || !Array.isArray(ctxs)) throw new Error('INVALID_MARKET_METADATA');
                const eligible = meta.universe.map((a: any, i: number) => {
                  const c = ctxs[i];
                  const volume = Number(c?.dayNtlVlm), mark = Number(c?.markPx), oi = Number(c?.openInterest);
                  const name = String(a?.name ?? '');
                  if (a?.isDelisted || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$/.test(name)) return null;
                  if (!(volume >= 1_000_000 && mark > 0 && oi >= 0 && mark * oi >= 1_000_000 && Number(a?.maxLeverage) >= 5)) return null;
                  return {name, volume};
                }).filter((x: any) => x !== null).sort((a: any, b: any) => b.volume - a.volume);
                const coins: string[] = [...new Set<string>(eligible.slice(0, 50).map((x: any) => x.name))];
                if (!coins.length) throw new Error('EMPTY_ELIGIBLE_UNIVERSE');
                const now = Date.now();
                await d.prepare(`INSERT INTO swing_dynamic_universe_cache(cache_key,coins_json,refreshed_at)
                  VALUES('native_top50',?,?) ON CONFLICT(cache_key) DO UPDATE SET
                  coins_json=excluded.coins_json,refreshed_at=excluded.refreshed_at`).bind(JSON.stringify(coins),now).run();
                return {coins, source: 'HYPERLIQUID_REFRESH', refreshed_at: now};
              } catch (error: any) {
                console.log('SWING_DYNAMIC_UNIVERSE_REFRESH_FAILED', String(error?.message ?? error));
                return cached.length
                  ? {coins: cached.slice(0, 50), source: 'STALE_CACHE', refreshed_at: refreshed}
                  : {coins: SWING_UNIVERSE_FALLBACK, source: 'FALLBACK_20', refreshed_at: null};
              }
            }

            const ALLOWED_INTERVALS = ["1m", "3m", "5m", "15m", "30m", "1h", "4h"] as const;

            const INTERVAL_MS: Record<string, number> = {
              "1m": 60_000,
              "3m": 180_000,
              "5m": 300_000,
              "15m": 900_000,
              "30m": 1_800_000,
              "1h": 3_600_000,
              "4h": 14_400_000,
            };

            type AnyObj = Record<string, any>;

            type Env = {
              // Optional. Add with:
              // npx wrangler secret put X_API_BEARER_TOKEN
              X_API_BEARER_TOKEN?: string;

              // Cloudflare D1 binding. Recommended binding name: DB
              DB?: any;

              // V2.9 DRY-RUN real-time progressive WebSocket monitor.
              // Durable Object binding; it has no signing/exchange capability.
              PROGRESSIVE_MONITOR?: any;
              TRADER_WATCH?: any;
              TRADER_WATCH_TOKEN?: string;

              // Existing LIVE COPY bindings, also used by Telegram alerts.
              LIVE_COPY_CONTROLLER?: any;
              LIVE_COPY_ADMIN_TOKEN?: string;

              // Public Hyperliquid account address used by READ ONLY account module.
              HYPERLIQUID_ACCOUNT_ADDRESS?: string;

              // Encrypted Cloudflare Secret. NEVER put its value in source code.
              HYPERLIQUID_API_PRIVATE_KEY?: string;

              // Telegram notifications. Keep both as encrypted Cloudflare Secrets.
              TELEGRAM_BOT_TOKEN?: string;
              TELEGRAM_CHAT_ID?: string;

              // V1.11.55 — D1 Research Export (Cloudflare API).
              // Store tokens as encrypted Worker secrets; never hard-code them.
              CLOUDFLARE_ACCOUNT_ID?: string;
              D1_DATABASE_ID?: string;
              D1_EXPORT_API_TOKEN?: string;
              RESEARCH_EXPORT_KEY?: string;
            };

            type Candle = {
              coin?: string;
              interval?: string;
              open_time: number | null;
              close_time: number | null;
              open: number | null;
              high: number | null;
              low: number | null;
              close: number | null;
              volume: number | null;
              trades?: number | null;
            };

            // ============================================================
            // RESPONSE / HELPERS
            // ============================================================

            function json(data: any, status = 200): Response {
              return new Response(JSON.stringify(data, null, 2), {
                status,
                headers: {
                  "content-type": "application/json; charset=UTF-8",
                  "access-control-allow-origin": "*",
                  "cache-control": "no-store",
                },
              });
            }

            function num(value: any): number | null {
              const n = Number(value);
              return Number.isFinite(n) ? n : null;
            }

            function clamp(value: number, min = 0, max = 100): number {
              return Math.max(min, Math.min(max, value));
            }

            function clampSigned(value: number, min = -100, max = 100): number {
              return Math.max(min, Math.min(max, value));
            }

            function round(value: number, decimals = 2): number {
              const p = 10 ** decimals;
              return Math.round(value * p) / p;
            }

            function average(values: number[]): number {
              return values.length
                ? values.reduce((a, b) => a + b, 0) / values.length
                : 0;
            }

            function validCoin(coin: string): boolean {
              return (TRACKED_COINS as readonly string[]).includes(coin.toUpperCase());
            }

            function sideLabel(signed: number, neutralBand = 5): string {
              if (signed > neutralBand) return "LONG";
              if (signed < -neutralBand) return "SHORT";
              return "NEUTRAL";
            }

            // ============================================================
            // HYPERLIQUID
            // ============================================================

            async function hyperliquid(payload: AnyObj): Promise<any> {
              const response = await fetch(HYPERLIQUID_INFO, {
                method: "POST",
                headers: { "content-type": "application/json" },
                body: JSON.stringify(payload),
              });

              const text = await response.text();
              let data: any;

              try {
                data = JSON.parse(text);
              } catch {
                throw new Error("HYPERLIQUID_INVALID_JSON: " + text.slice(0, 500));
              }

              if (!response.ok) {
                throw new Error(
                  `HYPERLIQUID_HTTP_${response.status}: ${text.slice(0, 500)}`
                );
              }

              return data;
            }

            // V5.3.1: share the same read-only market snapshot across consumers
            // inside one Worker isolate. No stale order/position data is cached.
            let allMidsCache: { value: any; expires: number } | null = null;
            let allMidsPending: Promise<any> | null = null;
            async function getAllMids() {
              const now = Date.now();
              if (allMidsCache && now < allMidsCache.expires) return allMidsCache.value;
              if (allMidsPending) return allMidsPending;
              allMidsPending = hyperliquid({ type: "allMids" })
                .then((value: any) => {
                  allMidsCache = { value, expires: Date.now() + 1500 };
                  return value;
                })
                .finally(() => { allMidsPending = null; });
              return allMidsPending;
            }

            // V1.9.29 — short-lived shared cache. All coins processed in the same
            // cron burst reuse one metaAndAssetCtxs request instead of requesting
            // the same world snapshot once per coin. Strategy math is unchanged.
            let metaCtxCache: { value: any; expires: number } | null = null;
            let metaCtxPending: Promise<any> | null = null;

            async function getMetaAndContexts() {
              const now = Date.now();
              if (metaCtxCache && now < metaCtxCache.expires) return metaCtxCache.value;
              if (metaCtxPending) return metaCtxPending;
              metaCtxPending = hyperliquid({ type: "metaAndAssetCtxs" })
                .then((value:any) => {
                  metaCtxCache = { value, expires: Date.now() + 1500 };
                  return value;
                })
                .finally(() => { metaCtxPending = null; });
              return metaCtxPending;
            }

            async function getAssetContext(coin: string) {
              const metaCtx = await getMetaAndContexts();

              const meta = Array.isArray(metaCtx) ? metaCtx[0] : null;
              const contexts = Array.isArray(metaCtx) ? metaCtx[1] : null;
              const universe = Array.isArray(meta?.universe) ? meta.universe : [];

              const index = universe.findIndex(
                (x: any) => String(x?.name ?? "").toUpperCase() === coin
              );

              const ctx =
                index >= 0 && Array.isArray(contexts)
                  ? contexts[index]
                  : null;

              return {
                found: index >= 0,
                context: ctx,
                index,
              };
            }

            // ============================================================
            // MARKET
            // ============================================================

            async function getMarket() {
              const [mids, metaCtx] = await Promise.all([
                getAllMids(),
                getMetaAndContexts(),
              ]);

              const meta = Array.isArray(metaCtx) ? metaCtx[0] : null;
              const contexts = Array.isArray(metaCtx) ? metaCtx[1] : null;
              const universe = Array.isArray(meta?.universe) ? meta.universe : [];

              const coins = TRACKED_COINS.map((coin) => {
                const index = universe.findIndex(
                  (x: any) => String(x?.name ?? "").toUpperCase() === coin
                );

                const ctx =
                  index >= 0 && Array.isArray(contexts)
                    ? contexts[index]
                    : null;

                const mid = num(mids?.[coin]);
                const previous = num(ctx?.prevDayPx);

                let change24h: number | null = null;

                if (mid !== null && previous !== null && previous !== 0) {
                  change24h = ((mid - previous) / previous) * 100;
                }

                return {
                  coin,
                  found: index >= 0,
                  mid,
                  mark_price: num(ctx?.markPx),
                  oracle_price: num(ctx?.oraclePx),
                  funding: num(ctx?.funding),
                  open_interest: num(ctx?.openInterest),
                  day_volume: num(ctx?.dayNtlVlm),
                  previous_day_price: previous,
                  change_24h_pct:
                    change24h === null ? null : round(change24h, 3),
                  premium: num(ctx?.premium),
                };
              });

              return {
                source: "HYPERLIQUID",
                market: "PERPETUALS",
                timestamp: Date.now(),
                datetime: new Date().toISOString(),
                coins,
              };
            }

            // ============================================================
            // CANDLES
            // ============================================================

            async function getCandles(
              coin: string,
              interval: string,
              limit: number
            ) {
              const now = Date.now();
              const step = INTERVAL_MS[interval];

              if (!step) throw new Error("INVALID_INTERVAL");

              const startTime = now - step * Math.max(limit + 8, 25);

              const raw = await hyperliquid({
                type: "candleSnapshot",
                req: {
                  coin,
                  interval,
                  startTime,
                  endTime: now,
                },
              });

              const candles: Candle[] = Array.isArray(raw)
                ? raw.slice(-limit).map((c: any) => ({
                    coin: c?.s ?? coin,
                    interval: c?.i ?? interval,
                    open_time: num(c?.t),
                    close_time: num(c?.T),
                    open: num(c?.o),
                    high: num(c?.h),
                    low: num(c?.l),
                    close: num(c?.c),
                    volume: num(c?.v),
                    trades: num(c?.n),
                  }))
                : [];

              return {
                source: "HYPERLIQUID",
                coin,
                interval,
                requested_limit: limit,
                returned: candles.length,
                timestamp: now,
                candles,
              };
            }

            function splitCandles(candles: Candle[], interval: string) {
              const now = Date.now();
              const step = INTERVAL_MS[interval];

              const sorted = [...candles].sort(
                (a, b) => (a.open_time ?? 0) - (b.open_time ?? 0)
              );

              if (!sorted.length) {
                return {
                  closed: [] as Candle[],
                  live: null as Candle | null,
                };
              }

              const last = sorted[sorted.length - 1];
              const openTime = last.open_time ?? 0;

              // Hyperliquid's latest candle is normally the current in-progress candle.
              // Use interval boundary as the robust test instead of trusting close_time.
              const isLive = step > 0 && openTime + step > now;

              return {
                closed: isLive ? sorted.slice(0, -1) : sorted,
                live: isLive ? last : null,
              };
            }

            function usableCandles(candles: Candle[]) {
              return candles.filter(
                (c) =>
                  c.open !== null &&
                  c.high !== null &&
                  c.low !== null &&
                  c.close !== null
              );
            }

            // ============================================================
            // CHART COMPONENTS
            // ============================================================

            function calculateMomentum(candles: Candle[]) {
              const usable = usableCandles(candles);

              if (usable.length < 6) {
                return { pct: 0, direction: 0, strength: 0 };
              }

              const recent = usable.slice(-6);
              const first = recent[0].close as number;
              const last = recent[recent.length - 1].close as number;

              if (first === 0) {
                return { pct: 0, direction: 0, strength: 0 };
              }

              const pct = ((last - first) / first) * 100;

              const ranges = recent.map((c) => {
                const close = c.close as number;
                if (!close) return 0;
                return (((c.high as number) - (c.low as number)) / close) * 100;
              });

              const normalRange = Math.max(average(ranges), 0.01);
              const strength = clamp((Math.abs(pct) / (normalRange * 3)) * 100);

              return {
                pct: round(pct, 4),
                direction: pct > 0 ? 1 : pct < 0 ? -1 : 0,
                strength: round(strength),
              };
            }

            function calculateLiveMomentum(
              live: Candle | null,
              closed: Candle[]
            ) {
              if (
                !live ||
                live.close === null ||
                live.open === null ||
                !closed.length
              ) {
                return {
                  available: false,
                  pct_from_open: 0,
                  pct_from_prev_close: 0,
                  direction: 0,
                  strength: 0,
                };
              }

              const prevClose = closed[closed.length - 1]?.close;

              if (prevClose === null || prevClose === undefined || prevClose === 0) {
                return {
                  available: false,
                  pct_from_open: 0,
                  pct_from_prev_close: 0,
                  direction: 0,
                  strength: 0,
                };
              }

              const fromOpen =
                live.open !== 0
                  ? (((live.close as number) - (live.open as number)) /
                      (live.open as number)) *
                    100
                  : 0;

              const fromPrev =
                (((live.close as number) - prevClose) / prevClose) * 100;

              const recentRanges = usableCandles(closed)
                .slice(-10)
                .map((c) => {
                  const close = c.close as number;
                  return close
                    ? (((c.high as number) - (c.low as number)) / close) * 100
                    : 0;
                });

              const baseline = Math.max(average(recentRanges), 0.01);
              const strength = clamp((Math.abs(fromPrev) / baseline) * 50);

              return {
                available: true,
                pct_from_open: round(fromOpen, 4),
                pct_from_prev_close: round(fromPrev, 4),
                direction: fromPrev > 0 ? 1 : fromPrev < 0 ? -1 : 0,
                strength: round(strength),
              };
            }

            function calculateTrend(candles: Candle[]) {
              const usable = usableCandles(candles);

              if (usable.length < 20) {
                return {
                  direction: 0,
                  strength: 0,
                  fast_avg: null,
                  slow_avg: null,
                  distance_pct: 0,
                };
              }

              const closes = usable.map((c) => c.close as number);
              const fast = average(closes.slice(-5));
              const slow = average(closes.slice(-20));

              if (!slow) {
                return {
                  direction: 0,
                  strength: 0,
                  fast_avg: round(fast, 6),
                  slow_avg: round(slow, 6),
                  distance_pct: 0,
                };
              }

              const distancePct = ((fast - slow) / slow) * 100;

              const ranges = usable.slice(-20).map((c) => {
                const close = c.close as number;
                return close
                  ? (((c.high as number) - (c.low as number)) / close) * 100
                  : 0;
              });

              const normalRange = Math.max(average(ranges), 0.01);

              const strength = clamp(
                (Math.abs(distancePct) / (normalRange * 1.5)) * 100
              );

              return {
                direction: distancePct > 0 ? 1 : distancePct < 0 ? -1 : 0,
                strength: round(strength),
                fast_avg: round(fast, 6),
                slow_avg: round(slow, 6),
                distance_pct: round(distancePct, 4),
              };
            }

            function calculateVolumeClosed(candles: Candle[]) {
              const usable = candles.filter((c) => c.volume !== null);

              if (usable.length < 11) {
                return {
                  ratio: 1,
                  strength: 0,
                  latest_closed: null,
                  average_previous_10: null,
                };
              }

              const latest = usable[usable.length - 1].volume as number;
              const previous = usable
                .slice(-11, -1)
                .map((c) => c.volume as number);

              const avg = average(previous);

              if (avg <= 0) {
                return {
                  ratio: 1,
                  strength: 0,
                  latest_closed: latest,
                  average_previous_10: avg,
                };
              }

              const ratio = latest / avg;

              return {
                ratio: round(ratio, 3),
                strength: round(clamp((ratio - 1) * 50)),
                latest_closed: latest,
                average_previous_10: round(avg, 6),
              };
            }

            function calculateVolatilityClosed(candles: Candle[]) {
              const usable = usableCandles(candles);

              if (usable.length < 11) {
                return {
                  ratio: 1,
                  strength: 0,
                  latest_closed_range_pct: 0,
                  normal_range_pct: 0,
                };
              }

              const ranges = usable.map((c) => {
                const close = c.close as number;
                return close
                  ? (((c.high as number) - (c.low as number)) / close) * 100
                  : 0;
              });

              const latest = ranges[ranges.length - 1];
              const baseline = average(ranges.slice(-11, -1));

              if (baseline <= 0) {
                return {
                  ratio: 1,
                  strength: 0,
                  latest_closed_range_pct: round(latest, 4),
                  normal_range_pct: 0,
                };
              }

              const ratio = latest / baseline;

              return {
                ratio: round(ratio, 3),
                strength: round(clamp((ratio - 1) * 50)),
                latest_closed_range_pct: round(latest, 4),
                normal_range_pct: round(baseline, 4),
              };
            }

            function calculateTimeframe(
              candles: Candle[],
              interval: string
            ) {
              const { closed, live } = splitCandles(candles, interval);

              const momentum = calculateMomentum(closed);
              const liveMomentum = calculateLiveMomentum(live, closed);
              const trend = calculateTrend(closed);
              const volume = calculateVolumeClosed(closed);
              const volatility = calculateVolatilityClosed(closed);

              const historicalDirectional =
                momentum.direction * momentum.strength * 0.50 +
                trend.direction * trend.strength * 0.40;

              const liveDirectional =
                liveMomentum.direction * liveMomentum.strength * 0.10;

              const directionalRaw = historicalDirectional + liveDirectional;

              const direction =
                directionalRaw > 5 ? 1 : directionalRaw < -5 ? -1 : 0;

              const directionalStrength = Math.abs(directionalRaw);

              const confirmation =
                volume.strength * 0.60 +
                volatility.strength * 0.40;

              let totalStrength = directionalStrength;

              if (direction !== 0) {
                totalStrength = clamp(
                  directionalStrength * 0.80 +
                  confirmation * 0.20
                );
              }

              return {
                interval,
                candle_handling: {
                  closed_candles: closed.length,
                  live_candle_present: !!live,
                  historical_metrics_use_closed_only: true,
                },
                momentum,
                live_momentum: liveMomentum,
                trend,
                volume,
                volatility,
                direction:
                  direction > 0
                    ? "BULLISH"
                    : direction < 0
                    ? "BEARISH"
                    : "NEUTRAL",
                directional_raw: round(directionalRaw),
                confirmation: round(confirmation),
                long_score: direction > 0 ? round(totalStrength) : 0,
                short_score: direction < 0 ? round(totalStrength) : 0,
              };
            }

            function combineTimeframes(oneMinute: any, fiveMinute: any) {
              let longScore =
                oneMinute.long_score * 0.60 +
                fiveMinute.long_score * 0.40;

              let shortScore =
                oneMinute.short_score * 0.60 +
                fiveMinute.short_score * 0.40;

              let agreement = "MIXED";

              if (
                oneMinute.direction === "BULLISH" &&
                fiveMinute.direction === "BULLISH"
              ) {
                agreement = "BULLISH_CONFIRMATION";
                longScore = clamp(longScore * 1.10);
              } else if (
                oneMinute.direction === "BEARISH" &&
                fiveMinute.direction === "BEARISH"
              ) {
                agreement = "BEARISH_CONFIRMATION";
                shortScore = clamp(shortScore * 1.10);
              } else if (
                oneMinute.direction === "NEUTRAL" &&
                fiveMinute.direction === "NEUTRAL"
              ) {
                agreement = "NEUTRAL";
              } else if (
                oneMinute.direction !== "NEUTRAL" &&
                fiveMinute.direction !== "NEUTRAL" &&
                oneMinute.direction !== fiveMinute.direction
              ) {
                agreement = "TIMEFRAME_CONFLICT";
                longScore *= 0.70;
                shortScore *= 0.70;
              }

              longScore = clamp(longScore);
              shortScore = clamp(shortScore);

              const difference = longScore - shortScore;
              const strongest = Math.max(longScore, shortScore);

              let status = "NO_TRADE";

              if (strongest >= 80 && Math.abs(difference) >= 20) {
                status = "STRONG";
              } else if (strongest >= 65 && Math.abs(difference) >= 15) {
                status = "WATCH";
              } else if (strongest >= 50) {
                status = "WEAK";
              }

              return {
                long_score: round(longScore),
                short_score: round(shortScore),
                difference: round(difference),
                bias:
                  difference >= 10
                    ? "LONG"
                    : difference <= -10
                    ? "SHORT"
                    : "NEUTRAL",
                status,
                timeframe_agreement: agreement,
              };
            }

            async function buildChart(coin: string) {
              const started = Date.now();

              const [candles1m, candles5m, mids] = await Promise.all([
                getCandles(coin, "1m", 45),
                getCandles(coin, "5m", 45),
                getAllMids(),
              ]);

              const oneMinute = calculateTimeframe(candles1m.candles, "1m");
              const fiveMinute = calculateTimeframe(candles5m.candles, "5m");

              return {
                source: "HYPERLIQUID",
                coin,
                price: num(mids?.[coin]),
                timestamp: Date.now(),
                datetime: new Date().toISOString(),
                processing_ms: Date.now() - started,
                candles: {
                  "1m": candles1m.returned,
                  "5m": candles5m.returned,
                },
                timeframe_1m: oneMinute,
                timeframe_5m: fiveMinute,
                chart: {
                  ...combineTimeframes(oneMinute, fiveMinute),
                  meaning:
                    "Chart strength/alignment score, not probability of profit",
                },
              };
            }

            // ============================================================
            // L2 ORDER BOOK / MICROSTRUCTURE
            // ============================================================

            function normalizeBookLevel(x: any) {
              const price = num(x?.px);
              const size = num(x?.sz);

              return {
                price,
                size,
                orders: num(x?.n),
                notional:
                  price !== null && size !== null
                    ? price * size
                    : 0,
              };
            }

            function sumNotional(levels: any[], count: number): number {
              return levels
                .slice(0, count)
                .reduce(
                  (sum, x) =>
                    sum +
                    (Number.isFinite(x.notional) ? x.notional : 0),
                  0
                );
            }

            function imbalance(bid: number, ask: number): number {
              const total = bid + ask;
              if (total <= 0) return 0;
              return (bid - ask) / total;
            }

            function weightedLiquidity(
              levels: any[],
              mid: number,
              count: number
            ): number {
              if (!mid) return 0;

              return levels.slice(0, count).reduce((sum, x) => {
                if (
                  x.price === null ||
                  x.size === null ||
                  x.price <= 0 ||
                  x.size <= 0
                ) {
                  return sum;
                }

                const distancePct = Math.abs(x.price - mid) / mid;

                // Strongly favor liquidity closest to the current mid.
                // Small floor avoids division explosion.
                const weight = 1 / Math.max(distancePct, 0.00001);

                return sum + x.notional * weight;
              }, 0);
            }

            async function getBook(coin: string) {
              const data = await hyperliquid({
                type: "l2Book",
                coin,
              });

              const rawBids = Array.isArray(data?.levels?.[0])
                ? data.levels[0]
                : [];

              const rawAsks = Array.isArray(data?.levels?.[1])
                ? data.levels[1]
                : [];

              const bids = rawBids.map(normalizeBookLevel);
              const asks = rawAsks.map(normalizeBookLevel);

              const bestBid = bids[0]?.price ?? null;
              const bestAsk = asks[0]?.price ?? null;

              const mid =
                bestBid !== null && bestAsk !== null
                  ? (bestBid + bestAsk) / 2
                  : null;

              const spread =
                bestBid !== null && bestAsk !== null
                  ? bestAsk - bestBid
                  : null;

              const spreadPct =
                spread !== null && mid !== null && mid !== 0
                  ? (spread / mid) * 100
                  : null;

              const bid5 = sumNotional(bids, 5);
              const ask5 = sumNotional(asks, 5);

              const bid10 = sumNotional(bids, 10);
              const ask10 = sumNotional(asks, 10);

              const top5Imbalance = imbalance(bid5, ask5);
              const top10Imbalance = imbalance(bid10, ask10);

              let weightedBid = 0;
              let weightedAsk = 0;

              if (mid !== null) {
                weightedBid = weightedLiquidity(bids, mid, 10);
                weightedAsk = weightedLiquidity(asks, mid, 10);
              }

              const weightedImbalance = imbalance(weightedBid, weightedAsk);

              // Final order-flow imbalance:
              // closest 5 levels matter most.
              const finalImbalance = clampSigned(
                (
                  top5Imbalance * 0.45 +
                  top10Imbalance * 0.25 +
                  weightedImbalance * 0.30
                ) * 100
              );

              const strength = clamp(Math.abs(finalImbalance));

              return {
                source: "HYPERLIQUID",
                coin,
                timestamp: data?.time ?? Date.now(),
                best_bid: bestBid,
                best_ask: bestAsk,
                mid,
                spread:
                  spread === null ? null : round(spread, 8),
                spread_pct:
                  spreadPct === null ? null : round(spreadPct, 6),

                liquidity: {
                  top5: {
                    bid_notional: round(bid5, 2),
                    ask_notional: round(ask5, 2),
                    imbalance: round(top5Imbalance * 100),
                  },
                  top10: {
                    bid_notional: round(bid10, 2),
                    ask_notional: round(ask10, 2),
                    imbalance: round(top10Imbalance * 100),
                  },
                  weighted_top10: {
                    bid: round(weightedBid, 2),
                    ask: round(weightedAsk, 2),
                    imbalance: round(weightedImbalance * 100),
                  },
                },

                order_flow: {
                  signed_score: round(finalImbalance),
                  direction: sideLabel(finalImbalance),
                  strength: round(strength),
                  long_score: finalImbalance > 0 ? round(strength) : 0,
                  short_score: finalImbalance < 0 ? round(strength) : 0,
                },

                levels: {
                  bids,
                  asks,
                },
              };
            }

            // ============================================================
            // DERIVATIVES CONTEXT
            // ============================================================

            function buildDerivatives(ctx: any) {
              const funding = num(ctx?.funding);
              const openInterest = num(ctx?.openInterest);
              const premium = num(ctx?.premium);
              const mark = num(ctx?.markPx);
              const oracle = num(ctx?.oraclePx);

              // Funding is intentionally low-weight context.
              // Positive funding = longs pay shorts -> slight contrarian SHORT pressure.
              // Negative funding = shorts pay longs -> slight contrarian LONG pressure.
              let fundingSigned = 0;

              if (funding !== null) {
                // 0.01% funding (0.0001) -> contextual score ~25.
                fundingSigned = clampSigned((-funding / 0.0001) * 25);
              }

              let premiumSigned = 0;

              if (premium !== null) {
                // Positive premium = futures trading above reference -> modest LONG pressure.
                premiumSigned = clampSigned((premium / 0.001) * 20);
              }

              const contextualSigned =
                fundingSigned * 0.60 +
                premiumSigned * 0.40;

              return {
                open_interest: openInterest,
                open_interest_change: null,
                open_interest_change_status:
                  "WAITING_FOR_HISTORICAL_SNAPSHOTS",

                funding,
                funding_context: {
                  signed_score: round(fundingSigned),
                  interpretation:
                    fundingSigned > 5
                      ? "LONG_CONTRARIAN_SUPPORT"
                      : fundingSigned < -5
                      ? "SHORT_CONTRARIAN_SUPPORT"
                      : "NEUTRAL",
                },

                premium,
                premium_context: {
                  signed_score: round(premiumSigned),
                },

                mark_price: mark,
                oracle_price: oracle,

                contextual_signed_score: round(contextualSigned),
                direction: sideLabel(contextualSigned),
                strength: round(clamp(Math.abs(contextualSigned))),
              };
            }


            // ============================================================
            // V1.4 SNAPSHOT HISTORY + OI CHANGE
            // D1 READ/WRITE ONLY FOR MARKET SNAPSHOTS — NO TRADING
            // ============================================================

            type SnapshotRow = {
              coin: string;
              ts: number;
              price: number;
              order_flow_signed: number;
              open_interest: number | null;
              funding: number | null;
              premium: number | null;
              chart_signed: number;
            };

            function dbReady(env?: Env): boolean {
              return !!env?.DB;
            }

            async function ensureSnapshotTable(env: Env): Promise<void> {
              if (!env.DB) return;

              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS market_snapshots (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  coin TEXT NOT NULL,
                  ts INTEGER NOT NULL,
                  datetime TEXT NOT NULL,
                  price REAL NOT NULL,
                  chart_signed REAL NOT NULL,
                  order_flow_signed REAL NOT NULL,
                  open_interest REAL,
                  funding REAL,
                  premium REAL,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_market_snapshots_coin_ts
                ON market_snapshots (coin, ts DESC)
              `).run();
            }

            async function saveSnapshot(
              env: Env,
              signal: any
            ): Promise<boolean> {
              if (!env.DB) return false;

              await ensureSnapshotTable(env);

              await env.DB.prepare(`
                INSERT INTO market_snapshots (
                  coin, ts, datetime, price,
                  chart_signed, order_flow_signed,
                  open_interest, funding, premium
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
              `).bind(
                signal.coin,
                signal.timestamp,
                signal.datetime,
                Number(signal.price ?? 0),
                Number(
                  signal.chart?.final?.long_score ?? 0
                ) - Number(
                  signal.chart?.final?.short_score ?? 0
                ),
                Number(
                  signal.microstructure?.order_flow?.signed_score ?? 0
                ),
                signal.derivatives?.open_interest ?? null,
                signal.derivatives?.funding ?? null,
                signal.derivatives?.premium ?? null
              ).run();

              return true;
            }

            // SWING TOP50 price-only snapshot extension. Existing FAST 20 remain unchanged.
            // No signal building, order calls, or fabricated indicator values.
            async function saveSwingDynamicPriceSnapshots(env: Env): Promise<any> {
              if (!(env as any).DB?.prepare || !(env as any).SWING_DB?.prepare)
                return {status: "SKIPPED_MISSING_DB_BINDING"};
              const universe = await getSwingDynamicUniverse(env);
              const legacy = new Set<string>(TRACKED_COINS as readonly string[]);
              const extra = [...new Set(universe.coins)]
                .filter(coin => !legacy.has(coin) && /^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$/.test(coin));
              if (!extra.length) return {status: "OK", extra: 0, inserted: 0, source: universe.source};
              const mids = await getAllMids();
              const now = Date.now();
              const datetime = new Date(now).toISOString();
              const valid = extra.map(coin => ({coin, price: Number(mids?.[coin])}))
                .filter(x => Number.isFinite(x.price) && x.price > 0);
              // Required chart/order-flow columns use 0 (NOT NULL schema); these are placeholders, NOT measured indicators.
              // Never call saveSnapshot/buildSignal for these price-only observations.
              if (valid.length) {
                const statements = valid.map(x => env.DB.prepare(`
                  INSERT INTO market_snapshots
                    (coin, ts, datetime, price, chart_signed, order_flow_signed, open_interest, funding, premium)
                  VALUES (?, ?, ?, ?, 0, 0, NULL, NULL, NULL)
                `).bind(x.coin, now, datetime, x.price));
                await env.DB.batch(statements);
              }
              return {
                status: "OK", source: universe.source, universe_count: universe.coins.length,
                extra: extra.length, inserted: valid.length,
                missing_prices: extra.filter(coin => !valid.some(x => x.coin === coin))
              };
            }

            async function getRecentSnapshots(
              env: Env,
              coin: string,
              minutes = 20,
              limit = 120
            ): Promise<SnapshotRow[]> {
              if (!env.DB) return [];

              await ensureSnapshotTable(env);

              const since = Date.now() - minutes * 60_000;

              const result = await env.DB.prepare(`
                SELECT
                  coin, ts, price, chart_signed,
                  order_flow_signed, open_interest,
                  funding, premium
                FROM market_snapshots
                WHERE coin = ? AND ts >= ?
                ORDER BY ts ASC
                LIMIT ?
              `).bind(
                coin,
                since,
                Math.max(1, Math.min(limit, 500))
              ).all();

              return (result?.results ?? []) as SnapshotRow[];
            }

            function nearestSnapshot(
              rows: SnapshotRow[],
              targetTs: number,
              toleranceMs: number
            ): SnapshotRow | null {
              let best: SnapshotRow | null = null;
              let bestDistance = Infinity;

              for (const row of rows) {
                const d = Math.abs(Number(row.ts) - targetTs);
                if (d <= toleranceMs && d < bestDistance) {
                  best = row;
                  bestDistance = d;
                }
              }

              return best;
            }

            function pctChange(
              current: number | null,
              previous: number | null
            ): number | null {
              if (
                current === null ||
                previous === null ||
                !Number.isFinite(current) ||
                !Number.isFinite(previous) ||
                previous === 0
              ) {
                return null;
              }

              return ((current - previous) / Math.abs(previous)) * 100;
            }

            function buildOiChangeWindow(
              current: {
                ts: number;
                price: number;
                oi: number | null;
              },
              rows: SnapshotRow[],
              minutes: number
            ) {
              const previous = nearestSnapshot(
                rows,
                current.ts - minutes * 60_000,
                90_000
              );

              if (!previous) {
                return {
                  available: false,
                  minutes,
                  reason: "NO_SNAPSHOT_NEAR_TARGET",
                };
              }

              const oiPct = pctChange(
                current.oi,
                previous.open_interest
              );

              const pricePct = pctChange(
                current.price,
                previous.price
              );

              if (oiPct === null || pricePct === null) {
                return {
                  available: false,
                  minutes,
                  reason: "MISSING_OI_OR_PRICE",
                };
              }

              // OI is context, not direction by itself.
              // Rising OI + rising price => LONG confirmation.
              // Rising OI + falling price => SHORT confirmation.
              // Falling OI => deleveraging; deliberately lower score.
              const oiMagnitude = clamp(
                Math.abs(oiPct) / 0.20 * 100
              );

              const priceMagnitude = clamp(
                Math.abs(pricePct) / 0.20 * 100
              );

              let signed = 0;
              let interpretation = "NEUTRAL";

              if (oiPct > 0.01 && pricePct > 0.01) {
                signed =
                  Math.min(oiMagnitude, priceMagnitude) * 0.85;
                interpretation = "RISING_OI_RISING_PRICE";
              } else if (oiPct > 0.01 && pricePct < -0.01) {
                signed =
                  -Math.min(oiMagnitude, priceMagnitude) * 0.85;
                interpretation = "RISING_OI_FALLING_PRICE";
              } else if (oiPct < -0.01 && pricePct > 0.01) {
                signed = priceMagnitude * 0.25;
                interpretation = "FALLING_OI_RISING_PRICE_DELEVERAGING";
              } else if (oiPct < -0.01 && pricePct < -0.01) {
                signed = -priceMagnitude * 0.25;
                interpretation = "FALLING_OI_FALLING_PRICE_DELEVERAGING";
              }

              return {
                available: true,
                minutes,
                previous_ts: previous.ts,
                previous_price: round(previous.price),
                previous_open_interest:
                  previous.open_interest === null
                    ? null
                    : round(previous.open_interest, 6),
                price_change_pct: round(pricePct, 4),
                open_interest_change_pct: round(oiPct, 4),
                signed_score: round(clampSigned(signed)),
                interpretation,
              };
            }

            function buildOrderFlowPersistence(
              rows: SnapshotRow[],
              currentSigned: number
            ) {
              const values = [
                ...rows.slice(-9).map(
                  (x) => Number(x.order_flow_signed ?? 0)
                ),
                currentSigned,
              ].filter(Number.isFinite);

              if (values.length < 3) {
                return {
                  available: false,
                  samples: values.length,
                  signed_score: round(currentSigned),
                  reason: "NEED_AT_LEAST_3_SNAPSHOTS",
                };
              }

              const avg =
                values.reduce((a, b) => a + b, 0) /
                values.length;

              const sameDirection = values.filter(
                (x) =>
                  Math.sign(x) === Math.sign(avg) &&
                  Math.abs(x) >= 10
              ).length;

              const persistence = sameDirection / values.length;

              // Persistence prevents a single L2 wall from dominating.
              const signed =
                avg * (0.50 + persistence * 0.50);

              return {
                available: true,
                samples: values.length,
                average_signed: round(avg),
                persistence_ratio: round(persistence, 4),
                current_signed: round(currentSigned),
                signed_score: round(clampSigned(signed)),
                direction: sideLabel(signed, 10),
              };
            }

            async function buildHistoryContext(
              env: Env | undefined,
              coin: string,
              current: {
                ts: number;
                price: number;
                oi: number | null;
                orderFlowSigned: number;
              }
            ) {
              if (!env?.DB) {
                return {
                  storage: "D1_NOT_BOUND",
                  snapshots: 0,
                  order_flow_persistence: {
                    available: false,
                    signed_score: round(current.orderFlowSigned),
                  },
                  oi_change: {
                    available: false,
                    signed_score: 0,
                    status: "WAITING_FOR_D1_BINDING",
                  },
                };
              }

              const rows = await getRecentSnapshots(
                env,
                coin,
                20,
                120
              );

              const flow = buildOrderFlowPersistence(
                rows,
                current.orderFlowSigned
              );

              const w1 = buildOiChangeWindow(
                { ts: current.ts, price: current.price, oi: current.oi },
                rows,
                1
              );
              const w5 = buildOiChangeWindow(
                { ts: current.ts, price: current.price, oi: current.oi },
                rows,
                5
              );
              const w15 = buildOiChangeWindow(
                { ts: current.ts, price: current.price, oi: current.oi },
                rows,
                15
              );

              const available = [w1, w5, w15].filter(
                (x: any) => x.available
              );

              let oiSigned = 0;

              if (available.length) {
                const weighted = [
                  { value: w1, weight: 0.25 },
                  { value: w5, weight: 0.45 },
                  { value: w15, weight: 0.30 },
                ].filter((x: any) => x.value.available);

                const weightSum = weighted.reduce(
                  (sum: number, x: any) => sum + x.weight,
                  0
                );

                oiSigned =
                  weighted.reduce(
                    (sum: number, x: any) =>
                      sum +
                      Number(x.value.signed_score ?? 0) *
                        x.weight,
                    0
                  ) / weightSum;
              }

              return {
                storage: "D1",
                snapshots: rows.length,
                order_flow_persistence: flow,
                oi_change: {
                  available: available.length > 0,
                  signed_score: round(clampSigned(oiSigned)),
                  windows: {
                    "1m": w1,
                    "5m": w5,
                    "15m": w15,
                  },
                  status:
                    available.length > 0
                      ? "ACTIVE"
                      : "COLLECTING_HISTORY",
                },
              };
            }





// ============================================================
// V1.11.7 PRE-MOVE DETECTOR — RESEARCH/SHADOW ONLY
// Goal: detect pressure building BEFORE the existing FAST >=65 crossing.
// IMPORTANT: this module never calls Hyperliquid execution and does not alter
// LIMIT_PULLBACK_V1. It is deliberately isolated until real micro-live testing.
// ============================================================
const PREMOVE = {
  BUILDING_SCORE: 50,
  ARMED_SCORE: 70,
  TRIGGER_SCORE: 70,
  MAX_1M_MOVE_PCT: 0.15,
  MAX_3M_MOVE_PCT: 0.25,
  MIN_TRIGGER_1M_MOVE_PCT: 0.015,
  MAX_COMPRESSION_RANGE_PCT: 0.30,
};

function pmPct(a:number,b:number){ return Number.isFinite(a)&&Number.isFinite(b)&&b!==0 ? (a/b-1)*100 : 0; }
function pmSignedNorm(v:number, scale:number){ return clampSigned((v/scale)*100); }

async function ensurePreMoveTables(env:Env){
  if(!env.DB) return;
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS pre_move_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    coin TEXT NOT NULL, ts INTEGER NOT NULL, datetime TEXT NOT NULL,
    side TEXT NOT NULL, state TEXT NOT NULL, pre_move_score REAL NOT NULL,
    price REAL NOT NULL, fast_score REAL,
    order_flow REAL, order_flow_velocity REAL, order_flow_acceleration REAL,
    obi_shift_score REAL, oi_velocity_pct REAL, oi_acceleration_pct REAL,
    compression_range_pct REAL, move_1m_pct REAL, move_3m_pct REAL,
    late_move_guard INTEGER NOT NULL DEFAULT 0,
    trigger_reason TEXT, fast65_seen INTEGER NOT NULL DEFAULT 0,
    captured_before_fast_pct REAL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(coin, ts)
  )`).run();
  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_premove_coin_ts ON pre_move_observations(coin,ts DESC)`).run();
  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_premove_state_ts ON pre_move_observations(state,ts DESC)`).run();
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS pre_move_fast65_audits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    crossing_id INTEGER NOT NULL UNIQUE,
    episode_id INTEGER,
    coin TEXT NOT NULL,
    fast65_side TEXT NOT NULL,
    fast65_ts INTEGER NOT NULL,
    fast65_datetime TEXT NOT NULL,
    fast65_price REAL NOT NULL,
    fast65_score REAL NOT NULL,
    lookback_minutes INTEGER NOT NULL DEFAULT 5,
    pre_move_found INTEGER NOT NULL DEFAULT 0,
    pre_move_observation_id INTEGER,
    pre_move_ts INTEGER,
    pre_move_datetime TEXT,
    pre_move_side TEXT,
    pre_move_state TEXT,
    pre_move_score REAL,
    pre_move_price REAL,
    lead_seconds REAL,
    direction_match INTEGER,
    move_pre_to_fast_pct REAL,
    captured_before_fast_pct REAL,
    comparison_status TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  )`).run();
  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_premove_fast65_coin_ts ON pre_move_fast65_audits(coin,fast65_ts DESC)`).run();

  // V1.11.59: obsolete pre_move_test_cohort initialization removed.
  // Existing D1 table/data are retained; active PRE-MOVE forward cohort is separate.

  // V1.11.16 — dedicated 3-minute forward tracker. It does NOT depend on market_snapshots.
  // Every PRE-MOVE TRIGGERED can have its own concurrent tracker, including many signals per coin.
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS pre_move_forward_v2 (
    trigger_id INTEGER PRIMARY KEY, coin TEXT NOT NULL, side TEXT NOT NULL,
    trigger_ts INTEGER NOT NULL, trigger_datetime TEXT NOT NULL, reference_price REAL NOT NULL,
    pre_move_score REAL NOT NULL, fast_score REAL, status TEXT NOT NULL DEFAULT 'TRACKING',
    completed_at INTEGER, return_1m REAL, return_2m REAL, return_3m REAL,
    mfe_3m_pct REAL, mae_3m_pct REAL, first_plus_0_10_min REAL, first_plus_0_20_min REAL,
    first_plus_0_30_min REAL, first_minus_0_20_min REAL, outcome_3m TEXT,
    tick_count INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  )`).run();
  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_pmfwd_v2_status_coin ON pre_move_forward_v2(status,coin,trigger_ts)`).run();
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN insufficient_reason TEXT`).run(); }catch{}
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN last_tick_age_sec REAL`).run(); }catch{}
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS pre_move_forward_ticks_v2 (
    id INTEGER PRIMARY KEY AUTOINCREMENT, trigger_id INTEGER NOT NULL, ts INTEGER NOT NULL,
    price REAL NOT NULL, age_sec REAL NOT NULL, directional_return_pct REAL NOT NULL,
    UNIQUE(trigger_id,ts)
  )`).run();
  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_pmfwd_ticks_v2_trigger_ts ON pre_move_forward_ticks_v2(trigger_id,ts)`).run();
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS pre_move_forward_cohort_v2 (
    id INTEGER PRIMARY KEY CHECK(id=1), started_at INTEGER NOT NULL, started_datetime TEXT NOT NULL,
    start_trigger_id INTEGER NOT NULL, target_completed INTEGER NOT NULL DEFAULT 100
  )`).run();
  // D1 READ FIX: the cohort is initialized ONCE. Do not scan PRE-MOVE history
  // on every per-coin CRON call after id=1 has already been created.
  // The NOT EXISTS guard is evaluated before the correlated scalar lookup.
  // Existing started_at/start_trigger_id and all research data remain unchanged.
  await env.DB.prepare(`INSERT OR IGNORE INTO pre_move_forward_cohort_v2
    (id,started_at,started_datetime,start_trigger_id,target_completed)
    SELECT 1,?,?,COALESCE((
      SELECT id FROM pre_move_observations
      WHERE state='TRIGGERED' ORDER BY id DESC LIMIT 1
    ),0),100
    WHERE NOT EXISTS (SELECT 1 FROM pre_move_forward_cohort_v2 WHERE id=1)`)
    .bind(Date.now(),new Date().toISOString()).run();

  // V1.11.29 — cohort continuity. Deploys must NOT reset PRE-MOVE research.
  // Existing cohort start_trigger_id/started_at remain untouched across VERSION changes.
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS pre_move_forward_resets_v2 (version TEXT PRIMARY KEY, reset_at INTEGER NOT NULL, start_trigger_id INTEGER NOT NULL)`).run();

  // V1.11.29 — BTC direction research columns. Research only; LIVE strategy is unchanged.
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN btc_signal INTEGER`).run(); }catch{}
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN btc_side TEXT`).run(); }catch{}
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN btc_5m_move_pct REAL`).run(); }catch{}
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN btc_age_min REAL`).run(); }catch{}
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN btc_impulse_ts INTEGER`).run(); }catch{}
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN btc_reason TEXT`).run(); }catch{}
  // V1.11.30 — research-only BTC threshold opinions for the SAME causal 2-5m lookback.
  // LEGACY RESEARCH ONLY: historical MOVE_BTC_LOOKBACK_V1 reference remains at 0.25%; it does NOT trigger V1.11.44 LIVE execution.
  try{ await env.DB.prepare(`ALTER TABLE pre_move_forward_v2 ADD COLUMN btc_opinions_json TEXT`).run(); }catch{}
}

async function updatePreMoveForwardTrackersV2(env:Env, coin:string, now:number, price:number){
  if(!env.DB || !Number.isFinite(now) || !Number.isFinite(price) || price<=0) return;
  // V1.11.18: cadence-aware active feed. Keep trackers alive long enough to receive the first
  // real cycle after T+3m. Checkpoints are interpolated between real observations
  // when the normal worker cadence does not land exactly on 1m/2m/3m.
  // V1.11.19: never hide an old TRACKING row behind an age cutoff. Older rows must
  // still reach a terminal state instead of remaining TRACKING forever if a cron run
  // was missed around the old 10..11 minute cleanup window.
  const active:any[]=(await env.DB.prepare(`SELECT * FROM pre_move_forward_v2 WHERE status='TRACKING' AND coin=? AND trigger_ts<? ORDER BY trigger_ts ASC`)
    .bind(coin,now).all()).results??[];
  for(const t of active){
    const triggerTs=Number(t.trigger_ts), ageMs=now-triggerTs;
    const dr=pmDirectionalReturn(String(t.side),Number(t.reference_price),price);
    if(dr!=null && ageMs>0 && ageMs<=10*60_000){
      await env.DB.prepare(`INSERT OR IGNORE INTO pre_move_forward_ticks_v2(trigger_id,ts,price,age_sec,directional_return_pct) VALUES(?,?,?,?,?)`)
        .bind(Number(t.trigger_id),now,price,round(ageMs/1000,1),round(dr,6)).run();
    }
    if(ageMs<3*60_000) continue;
    const ticks:any[]=(await env.DB.prepare(`SELECT ts,price,age_sec,directional_return_pct FROM pre_move_forward_ticks_v2 WHERE trigger_id=? AND age_sec>=0 AND age_sec<=600 ORDER BY age_sec ASC`)
      .bind(Number(t.trigger_id)).all()).results??[];
    const lastAge=ticks.length?Number(ticks[ticks.length-1].age_sec):null;

    // Need a real observation at/after T+3m. Do not discard the signal merely
    // because the worker did not run inside the old 135..240 second window.
    const hasPost3=ticks.some(x=>Number(x.age_sec)>=180);
    if(!hasPost3){
      if(ageMs>10*60_000){
        await env.DB.prepare(`UPDATE pre_move_forward_v2 SET status='INSUFFICIENT_DATA',completed_at=?,tick_count=?,insufficient_reason=?,last_tick_age_sec=? WHERE trigger_id=?`)
          .bind(now,ticks.length,'NO_OBSERVATION_AT_OR_AFTER_3M',lastAge,Number(t.trigger_id)).run();
      }
      continue;
    }

    // Exact/nearest point if close; otherwise interpolate only between two REAL
    // observations that bracket the target. This preserves 1m/2m/3m even with
    // uneven cron cadence without pretending T0 is the 1m price.
    const checkpoint=(target:number)=>{
      let nearest:any=null, nd=Infinity;
      for(const x of ticks){
        const a=Number(x.age_sec), d=Math.abs(a-target);
        if(a>0 && d<=45 && d<nd){ nearest=x; nd=d; }
      }
      if(nearest) return {ret:Number(nearest.directional_return_pct),age:Number(nearest.age_sec),method:'NEAREST'};
      let before:any=null, after:any=null;
      for(const x of ticks){
        const a=Number(x.age_sec);
        if(a<=target) before=x;
        if(a>=target){ after=x; break; }
      }
      if(before && after){
        const a0=Number(before.age_sec), a1=Number(after.age_sec);
        if(a1>a0 && (a1-a0)<=240){
          const r0=Number(before.directional_return_pct), r1=Number(after.directional_return_pct);
          const w=(target-a0)/(a1-a0);
          return {ret:r0+(r1-r0)*w,age:target,method:'INTERPOLATED'};
        }
      }
      return null;
    };
    const p1=checkpoint(60),p2=checkpoint(120),p3=checkpoint(180);
    if(!p3){
      if(ageMs>10*60_000){
        await env.DB.prepare(`UPDATE pre_move_forward_v2 SET status='INSUFFICIENT_DATA',completed_at=?,tick_count=?,insufficient_reason=?,last_tick_age_sec=? WHERE trigger_id=?`)
          .bind(now,ticks.length,'NO_VALID_3M_CHECKPOINT',lastAge,Number(t.trigger_id)).run();
      }
      continue;
    }

    // MFE/MAE use every real observation through T+3m plus the reconstructed 3m checkpoint.
    const inside=ticks.filter(x=>Number(x.age_sec)>=0 && Number(x.age_sec)<=180);
    const vals=inside.map(x=>Number(x.directional_return_pct)).filter(Number.isFinite);
    vals.push(Number(p3.ret));
    if(!vals.length) continue;
    const eventTicks=[...inside];
    if(!eventTicks.some(x=>Math.abs(Number(x.age_sec)-180)<0.001)) eventTicks.push({age_sec:180,directional_return_pct:Number(p3.ret)});
    eventTicks.sort((a,b)=>Number(a.age_sec)-Number(b.age_sec));
    const first=(level:number,positive:boolean)=>{
      const x=eventTicks.find(z=>positive?Number(z.directional_return_pct)>=level:Number(z.directional_return_pct)<=level);
      return x?Number(x.age_sec)/60:null;
    };
    const f01=first(.10,true), f02=first(.20,true), f03=first(.30,true), fm02=first(-.20,false);
    const outcome=(f02!=null && (fm02==null||f02<fm02))?'PLUS_0_20_FIRST':(fm02!=null&&(f02==null||fm02<f02))?'MINUS_0_20_FIRST':'NEITHER';
    await env.DB.prepare(`UPDATE pre_move_forward_v2 SET status='COMPLETED',completed_at=?,return_1m=?,return_2m=?,return_3m=?,mfe_3m_pct=?,mae_3m_pct=?,first_plus_0_10_min=?,first_plus_0_20_min=?,first_plus_0_30_min=?,first_minus_0_20_min=?,outcome_3m=?,tick_count=?,insufficient_reason=NULL,last_tick_age_sec=? WHERE trigger_id=?`)
      .bind(now,p1?round(Number(p1.ret),4):null,p2?round(Number(p2.ret),4):null,round(Number(p3.ret),4),
        round(Math.max(...vals),4),round(Math.min(...vals),4),f01==null?null:round(f01,2),f02==null?null:round(f02,2),f03==null?null:round(f03,2),fm02==null?null:round(fm02,2),outcome,ticks.length,lastAge,Number(t.trigger_id)).run();
  }
}

const PREMOVE_BTC_RESEARCH_THRESHOLDS = [0.03,0.05,0.075,0.10,0.15,0.25] as const;

async function btcThresholdOpinionsForPreMove(env:Env, signalTs:number){
  if(!env.DB) return {window:'2-5m_before_pre_move',thresholds:{},reason:'D1_NOT_BOUND'};
  const candidateFrom=signalTs-5*60*1000;
  const candidateTo=signalTs-2*60*1000;
  const rows:any[]=(await env.DB.prepare(`SELECT ts,price FROM market_snapshots
    WHERE coin='BTC' AND ts<=? AND ts>=? ORDER BY ts ASC`)
    .bind(candidateTo,candidateFrom-5*60*1000).all()).results??[];

  const candidates:any[]=[];
  for(let i=0;i<rows.length;i++){
    const ts=Number(rows[i]?.ts), px=Number(rows[i]?.price);
    if(!Number.isFinite(ts)||!Number.isFinite(px)||px<=0||ts<candidateFrom||ts>candidateTo) continue;
    let prior:any=null;
    for(let j=i-1;j>=0;j--){ if(Number(rows[j]?.ts)<=ts-300000){ prior=rows[j]; break; } }
    const ppx=Number(prior?.price);
    if(!Number.isFinite(ppx)||ppx<=0) continue;
    const pct=100*(px-ppx)/ppx;
    candidates.push({ts,pct,age_min:(signalTs-ts)/60000});
  }

  const thresholds:any={};
  for(const threshold of PREMOVE_BTC_RESEARCH_THRESHOLDS){
    const q=candidates.filter(x=>Math.abs(Number(x.pct))>=threshold).slice(-1)[0];
    const key=threshold===0.075?'0.075':threshold.toFixed(2);
    thresholds[key]=q?{
      threshold_pct:threshold,signal:true,
      side:Number(q.pct)<0?'LONG':'SHORT',
      btc_direction:Number(q.pct)<0?'BTC_DOWN':'BTC_UP',
      move_5m_pct:round(Number(q.pct),4),age_min:round(Number(q.age_min),3),impulse_ts:Number(q.ts),
      reason:'BTC_CAUSAL_LOOKBACK_MATCH'
    }:{threshold_pct:threshold,signal:false,side:null,btc_direction:null,move_5m_pct:null,age_min:null,impulse_ts:null,reason:`NO_BTC_${String(threshold).replace('.','_')}_IMPULSE_IN_PRIOR_2_5M`};
  }
  return {window:'2-5m_before_pre_move',selection:'MOST_RECENT_QUALIFYING_ROLLING_5M_IMPULSE',thresholds};
}

async function startPreMoveForwardTrackerV2(env:Env, coin:string, now:number, state:string){
  if(!env.DB || state!=='TRIGGERED') return;
  const obs:any=await env.DB.prepare(`SELECT id,coin,side,ts,datetime,price,pre_move_score,fast_score FROM pre_move_observations WHERE coin=? AND ts=? AND state='TRIGGERED' LIMIT 1`).bind(coin,now).first();
  if(!obs) return;
  const cohort:any=await env.DB.prepare(`SELECT * FROM pre_move_forward_cohort_v2 WHERE id=1`).first();
  if(Number(obs.id)<=Number(cohort?.start_trigger_id??0)) return;
  // V1.11.26: unlimited forward collection.
  // The dashboard displays only the latest 100 completed rows, but collection never stops at 100.
  // No per-coin cooldown/dedup is added here.
  // V1.11.29: PRE-MOVE remains the movement trigger. OUR side is obs.side.
  // BTC is an independent direction engine using the frozen causal rule:
  // rolling BTC 5m abs move >=0.25%, observed 2-5m BEFORE PRE-MOVE.
  const btc:any=await btcDirectionForMove(env,Number(obs.ts));
  const btcOpinions:any=await btcThresholdOpinionsForPreMove(env,Number(obs.ts));
  const ins:any=await env.DB.prepare(`INSERT OR IGNORE INTO pre_move_forward_v2(
    trigger_id,coin,side,trigger_ts,trigger_datetime,reference_price,pre_move_score,fast_score,status,
    btc_signal,btc_side,btc_5m_move_pct,btc_age_min,btc_impulse_ts,btc_reason,btc_opinions_json
  ) VALUES(?,?,?,?,?,?,?,?, 'TRACKING',?,?,?,?,?,?,?)`)
    .bind(Number(obs.id),String(obs.coin),String(obs.side),Number(obs.ts),String(obs.datetime),Number(obs.price),Number(obs.pre_move_score),obs.fast_score==null?null:Number(obs.fast_score),
      btc?.eligible?1:0,btc?.eligible?String(btc.side):null,btc?.btc_5m_move_pct==null?null:Number(btc.btc_5m_move_pct),btc?.lag_min==null?null:Number(btc.lag_min),btc?.impulse_ts==null?null:Number(btc.impulse_ts),String(btc?.reason??'BTC_LOOKBACK_UNKNOWN'),JSON.stringify(btcOpinions)).run();
  // Seed only when this trigger was actually admitted to the new cohort.
  const admitted:any=await env.DB.prepare(`SELECT trigger_id FROM pre_move_forward_v2 WHERE trigger_id=? AND trigger_id>? LIMIT 1`)
    .bind(Number(obs.id),Number(cohort?.start_trigger_id??0)).first();
  if(!admitted) return;
  await env.DB.prepare(`INSERT OR IGNORE INTO pre_move_forward_ticks_v2(trigger_id,ts,price,age_sec,directional_return_pct) VALUES(?,?,?,?,?)`)
    .bind(Number(obs.id),Number(obs.ts),Number(obs.price),0,0).run();
}

async function updatePreMoveDetector(env:Env, signal:any, finalSignal:any){
  if(!env.DB) return {state:'DISABLED',reason:'D1_NOT_BOUND'};
  await ensurePreMoveTables(env);
  const coin=String(signal.coin), now=Number(signal.timestamp??Date.now()), price=Number(signal.price);
  // V1.11.18: ACTIVE TRACKER PRICE FEED.
  // The PRE-MOVE observation keeps the signal/source timestamp (`now`) for formula/audit continuity,
  // but forward tracking must age on the actual worker cycle clock. Some upstream signal timestamps
  // can stay unchanged across several scans; using them here caused a tracker to receive only T0 and
  // later expire as NO_OBSERVATION_AT_OR_AFTER_3M. Every normal scan of this coin now feeds its
  // current price using wall-clock time, independently of whether a new PRE-MOVE signal is created.
  const trackerNow=Date.now();
  await updatePreMoveForwardTrackersV2(env,coin,trackerNow,price);
  const fastSigned=Number(finalSignal?.final?.signed_score??signal.market?.signed_score??0);
  const rows:any[]=(await env.DB.prepare(`SELECT ts,price,order_flow_signed,open_interest FROM market_snapshots WHERE coin=? AND ts<=? ORDER BY ts DESC LIMIT 6`).bind(coin,now).all()).results??[];
  if(rows.length<4) return {state:'COLLECTING',samples:rows.length};
  const r=[...rows].reverse();
  const cur=r[r.length-1], p1=r[r.length-2], p2=r[r.length-3], p3=r[r.length-4];
  const of0=Number(cur.order_flow_signed??0), of1=Number(p1.order_flow_signed??0), of2=Number(p2.order_flow_signed??0);
  const flowVel=of0-of1, prevFlowVel=of1-of2, flowAccel=flowVel-prevFlowVel;
  // OBI shift is the immediate L2 imbalance shift. market_snapshots stores the same
  // signed top-book composite as order_flow_signed, so this remains independently visible.
  const obiShift=flowVel;
  const oi0=Number(cur.open_interest), oi1=Number(p1.open_interest), oi2=Number(p2.open_interest);
  const oiVel=(Number.isFinite(oi0)&&Number.isFinite(oi1)&&oi1!==0)?pmPct(oi0,oi1):0;
  const prevOiVel=(Number.isFinite(oi1)&&Number.isFinite(oi2)&&oi2!==0)?pmPct(oi1,oi2):0;
  const oiAccel=oiVel-prevOiVel;
  const move1=pmPct(price,Number(p1.price));
  const move3=pmPct(price,Number(p3.price));
  const recentPrices=r.slice(-4).map(x=>Number(x.price)).filter(Number.isFinite);
  const hi=Math.max(...recentPrices), lo=Math.min(...recentPrices);
  const compression=lo>0?(hi/lo-1)*100:999;

  // Determine candidate direction from PRESSURE, not from existing FAST direction.
  // 30% order-flow acceleration + 20% OBI shift + 20% OI acceleration
  // + 15% compression + 15% early price acceleration.
  const flowSigned=pmSignedNorm(flowAccel,20);
  const obiSigned=pmSignedNorm(obiShift,20);
  // Rising OI amplifies the direction implied by flow/OBI; falling OI weakens it.
  const pressureDir=Math.sign(flowSigned*0.6+obiSigned*0.4)||Math.sign(of0)||1;
  const oiSigned=clampSigned(pressureDir*pmSignedNorm(Math.max(-0.15,Math.min(0.15,oiAccel)),0.08));
  const compressionScore=clamp((PREMOVE.MAX_COMPRESSION_RANGE_PCT-compression)/PREMOVE.MAX_COMPRESSION_RANGE_PCT*100);
  const earlySigned=pmSignedNorm(move1,0.12);
  const rawSigned=flowSigned*0.30+obiSigned*0.20+oiSigned*0.20+pressureDir*compressionScore*0.15+earlySigned*0.15;
  const side=rawSigned>=0?'LONG':'SHORT';
  const dir=side==='LONG'?1:-1;
  const score=Math.abs(rawSigned);
  const directional1=move1*dir, directional3=move3*dir;
  const lateGuard=Math.abs(move1)>=PREMOVE.MAX_1M_MOVE_PCT || Math.abs(move3)>=PREMOVE.MAX_3M_MOVE_PCT;
  const pressureAligned=(flowVel*dir)>0 && (of0*dir)>0;
  const earlyPriceConfirmed=directional1>=PREMOVE.MIN_TRIGGER_1M_MOVE_PCT;

  // V1.11.50 — PRE-MOVE FEATURE COLLECTION / RESEARCH STATE.
  // IMPORTANT: `side` and `state` below remain stored for historical/research continuity.
  // They DO NOT choose the LIVE trade direction.
  // LIVE direction is chosen later by BTC 1m CONTRA logic, then the corresponding
  // PRE-MOVE filter is evaluated in claimLiveABSetup().
  // Historical best configuration from the stored PRE-MOVE + BTC1M cohort:
  //   LONG : Compression >= 0.75 AND Directional Flow Acceleration >= 5
  //   SHORT: Directional Flow Acceleration >= 5 AND
  //          (Compression >= 0.88 OR 0.70 <= Compression < 0.75)
  // LIVE BTC direction + target-side PRE-MOVE filtering are applied later in claimLiveABSetup().
  const directionalOiAccel=oiAccel*dir;
  const directionalFlowVel=flowVel*dir;
  const directionalFlowAccel=flowAccel*dir;

  const formulaFlowAccelOk=directionalFlowAccel>=5;
  const formulaLongCompressionOk=compression>=0.75;
  const formulaShortCompressionOk=compression>=0.88 || (compression>=0.70 && compression<0.75);
  const formulaLongTriggered=side==='LONG' && formulaLongCompressionOk && formulaFlowAccelOk;
  const formulaShortTriggered=side==='SHORT' && formulaShortCompressionOk && formulaFlowAccelOk;
  const formulaTriggered=formulaLongTriggered || formulaShortTriggered;

  let state='IDLE', reason='DIRECTIONAL_PREMOVE_FORMULA_NOT_MET';
  // BUILDING/ARMED remain display-only diagnostics from the legacy PRE score.
  if(score>=PREMOVE.BUILDING_SCORE){ state='BUILDING'; reason='LEGACY_SCORE_BUILDING_FORMULA_NOT_MET'; }
  if(score>=PREMOVE.ARMED_SCORE){ state='ARMED'; reason='LEGACY_SCORE_ARMED_FORMULA_NOT_MET'; }
  if(formulaLongTriggered){
    state='TRIGGERED';
    reason='PREMOVE_LONG_COMP_GTE_075__DFA_GTE_5';
  }else if(formulaShortTriggered){
    state='TRIGGERED';
    reason='PREMOVE_SHORT_COMP_GTE_088_OR_070_075__DFA_GTE_5';
  }

  const fast65=Math.abs(fastSigned)>=65?1:0;
  // If PRE-MOVE triggers before FAST, later endpoint can calculate how much price moved
  // before the first >=65 crossing. Never fabricate it at trigger time.
  await env.DB.prepare(`INSERT OR IGNORE INTO pre_move_observations(
    coin,ts,datetime,side,state,pre_move_score,price,fast_score,
    order_flow,order_flow_velocity,order_flow_acceleration,obi_shift_score,
    oi_velocity_pct,oi_acceleration_pct,compression_range_pct,move_1m_pct,move_3m_pct,
    late_move_guard,trigger_reason,fast65_seen
  ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`).bind(
    coin,now,new Date(now).toISOString(),side,state,round(score,2),price,round(Math.abs(fastSigned),2),
    round(of0,2),round(flowVel,2),round(flowAccel,2),round(obiSigned,2),
    round(oiVel,5),round(oiAccel,5),round(compression,4),round(move1,4),round(move3,4),
    lateGuard?1:0,reason,fast65
  ).run();
  // Start a dedicated forward tracker for this exact TRIGGERED observation.
  // Multiple concurrent trackers for the same coin are intentionally allowed.
  await startPreMoveForwardTrackerV2(env,coin,now,state);

  // Backfill captured_before_fast_pct exactly once when the OLD FAST first reaches >=65.
  if(fast65){
    const prior:any=await env.DB.prepare(`SELECT id,side,price FROM pre_move_observations WHERE coin=? AND state='TRIGGERED' AND ts<? AND captured_before_fast_pct IS NULL ORDER BY ts DESC LIMIT 1`).bind(coin,now).first();
    if(prior){
      const d=String(prior.side)==='LONG'?pmPct(price,Number(prior.price)):pmPct(Number(prior.price),price);
      await env.DB.prepare(`UPDATE pre_move_observations SET captured_before_fast_pct=? WHERE id=?`).bind(round(d,4),prior.id).run();
    }
  }
  const savedObs:any=await env.DB.prepare(`SELECT id FROM pre_move_observations WHERE coin=? AND ts=? LIMIT 1`).bind(coin,now).first();
  return {observation_id:savedObs?.id??null,ts:now,price, state,side,pre_move_score:round(score,2),fast_score:round(Math.abs(fastSigned),2),late_move_guard:lateGuard,move_1m_pct:round(move1,4),move_3m_pct:round(move3,4),order_flow_velocity:round(flowVel,2),directional_flow_velocity:round(directionalFlowVel,2),order_flow_acceleration:round(flowAccel,2),directional_flow_acceleration:round(directionalFlowAccel,2),oi_acceleration_pct:round(oiAccel,5),directional_oi_acceleration_pct:round(directionalOiAccel,5),compression_range_pct:round(compression,4),directional_premove_formula:{side,long_compression_ok:formulaLongCompressionOk,short_compression_ok:formulaShortCompressionOk,directional_flow_accel_gte_5:formulaFlowAccelOk,long_triggered:formulaLongTriggered,short_triggered:formulaShortTriggered,triggered:formulaTriggered},reason};
}


// V1.11.28 — MOVE + BTC CAUSAL LOOKBACK V1.
// The ALT MOVE signal happens FIRST. At that exact signal timestamp we only inspect
// BTC information that already exists 2–5 minutes in the past. There is NO waiting
// after the ALT signal and NO retrospective/future wave_end dependency.
// Frozen LIVE rule:
//   MOVE: FAST >=35 && <40 AND PRE <50
//   BTC impulse: rolling 5m BTC move abs >=0.25%, observed 2.00–5.00m BEFORE ALT signal
//   most recent qualifying BTC impulse in that already-finished window chooses direction
//   BTC DOWN -> LONG; BTC UP -> SHORT
// Anything else is NO TRADE.
function liveMoveSetup(pre:any): "A"|null {
  const fast=Number(pre?.fast_score), score=Number(pre?.pre_move_score);
  if(!Number.isFinite(fast)||!Number.isFinite(score)) return null;
  return fast>=35 && fast<40 && score<50 ? "A" : null;
}

async function btcDirectionForMove(env:Env, signalTs:number){
  if(!env.DB) return {eligible:false,reason:"D1_NOT_BOUND"};

  // Causal window: candidate BTC observations must already be 2–5 minutes old.
  const candidateFrom=signalTs-5*60*1000;
  const candidateTo=signalTs-2*60*1000;
  // Need another 5m of history before candidateFrom to calculate each candidate's rolling 5m move.
  // +90s cadence buffer: candidate window stays 2–5m; this only allows the latest snapshot at/before t-5m to exist with ~60–70s snapshot cadence.
  const rows:any[]=(await env.DB.prepare(`SELECT ts,price FROM market_snapshots
    WHERE coin='BTC' AND ts<=? AND ts>=? ORDER BY ts ASC`)
    .bind(candidateTo,candidateFrom-5*60*1000-90*1000).all()).results??[];
  if(rows.length<2) return {eligible:false,reason:"BTC_LOOKBACK_HISTORY_INSUFFICIENT"};

  const qualifying:any[]=[];
  for(let i=0;i<rows.length;i++){
    const r=rows[i];
    const ts=Number(r.ts), px=Number(r.price);
    if(!Number.isFinite(ts)||!Number.isFinite(px)||px<=0) continue;
    if(ts<candidateFrom || ts>candidateTo) continue;

    // Match the historical research definition: latest snapshot at/before t-5m.
    let prior:any=null;
    for(let j=i-1;j>=0;j--){
      if(Number(rows[j].ts)<=ts-300000){ prior=rows[j]; break; }
    }
    const ppx=Number(prior?.price);
    if(!Number.isFinite(ppx)||ppx<=0) continue;
    const pct=100*(px-ppx)/ppx;
    if(Math.abs(pct)>=0.25){
      qualifying.push({
        ts,pct,
        direction:pct>0?'BTC_UP':'BTC_DOWN',
        age_min:(signalTs-ts)/60000
      });
    }
  }

  if(!qualifying.length){
    return {eligible:false,reason:"NO_BTC_025_IMPULSE_IN_PRIOR_2_5M"};
  }

  // Everything here is already historical at signal time. Most recent qualifying point wins.
  const q=qualifying[qualifying.length-1];
  return {
    eligible:true,
    reason:"MOVE_BTC_CAUSAL_LOOKBACK_MATCH",
    side:q.direction==='BTC_DOWN'?'LONG':'SHORT',
    btc_direction:q.direction,
    lag_min:round(q.age_min,3),
    btc_5m_move_pct:round(q.pct,3),
    impulse_ts:q.ts,
    lookback_window:"2-5m_before_alt_signal"
  };
}


// ============================================================
// V1.11.43 — BTC 1M DIRECTIONAL LIVE
//
// LIVE trigger source:
//   PRE-MOVE observation must be state='TRIGGERED'.
//   PRE-MOVE selects LONG/SHORT using the V1.11.49 directional formula.
//   BTC must confirm that exact direction; BTC no longer overrides PRE-MOVE side.
//
// Direction is selected only by the latest completed BTC snapshot-to-snapshot
// move already available at the ALT signal timestamp.
//
// Historical definition preserved exactly:
//   BTC latest snapshot age <= 120s
//   BTC snapshot gap: 45s..90s
//
// Independent LIVE formulas:
//   LONG  : BTC DOWN, abs 1m move >=0.18% and <0.35%
//   SHORT : BTC UP,   abs 1m move >=0.14% and <0.19%
//
// CONTRA BTC:
//   BTC DOWN -> ALT LONG
//   BTC UP   -> ALT SHORT
//
// Existing execution / initial SL / 3-minute protection / Progressive lifecycle
// are intentionally unchanged.
// ============================================================

const BTC1M_LIVE = {
  LONG_MIN_ABS_PCT: 0.18,
  LONG_MAX_ABS_PCT: 0.35,
  SHORT_MIN_ABS_PCT: 0.14,
  SHORT_MAX_ABS_PCT: 0.19,
  MAX_LATEST_AGE_MS: 120_000,
  MIN_GAP_MS: 45_000,
  MAX_GAP_MS: 90_000,
} as const;

async function btc1mDirectionForLive(env:Env, signalTs:number){
  if(!env.DB) return {eligible:false,reason:"D1_NOT_BOUND"};

  const rows:any[]=(await env.DB.prepare(`
    SELECT ts,price
    FROM market_snapshots
    WHERE coin='BTC' AND ts<=?
    ORDER BY ts DESC
    LIMIT 2
  `).bind(signalTs).all()).results??[];

  if(rows.length<2){
    return {eligible:false,reason:"BTC_1M_HISTORY_INSUFFICIENT"};
  }

  const latest=rows[0], previous=rows[1];
  const latestTs=Number(latest?.ts), previousTs=Number(previous?.ts);
  const latestPrice=Number(latest?.price), previousPrice=Number(previous?.price);

  if(!Number.isFinite(latestTs)||!Number.isFinite(previousTs)||
     !Number.isFinite(latestPrice)||!Number.isFinite(previousPrice)||
     latestPrice<=0||previousPrice<=0){
    return {eligible:false,reason:"BTC_1M_INVALID_SNAPSHOT"};
  }

  const ageMs=signalTs-latestTs;
  const gapMs=latestTs-previousTs;

  if(ageMs<0 || ageMs>BTC1M_LIVE.MAX_LATEST_AGE_MS){
    return {
      eligible:false,
      reason:"BTC_1M_LATEST_SNAPSHOT_STALE",
      age_sec:round(ageMs/1000,1),
      gap_sec:round(gapMs/1000,1)
    };
  }

  if(gapMs<BTC1M_LIVE.MIN_GAP_MS || gapMs>BTC1M_LIVE.MAX_GAP_MS){
    return {
      eligible:false,
      reason:"BTC_1M_GAP_OUTSIDE_45_90S",
      age_sec:round(ageMs/1000,1),
      gap_sec:round(gapMs/1000,1)
    };
  }

  const pct=100*(latestPrice-previousPrice)/previousPrice;
  const absPct=Math.abs(pct);

  // Formula 1 — BTC DOWN -> LONG ALT
  if(
    pct<0 &&
    absPct>=BTC1M_LIVE.LONG_MIN_ABS_PCT &&
    absPct<BTC1M_LIVE.LONG_MAX_ABS_PCT
  ){
    return {
      eligible:true,
      reason:"BTC1M_LONG_RANGE_MATCH",
      setup:"BTC1M_LONG_V1",
      side:"LONG",
      btc_direction:"BTC_DOWN",
      btc_1m_move_pct:round(pct,4),
      btc_1m_abs_move_pct:round(absPct,4),
      latest_ts:latestTs,
      previous_ts:previousTs,
      age_sec:round(ageMs/1000,1),
      gap_sec:round(gapMs/1000,1),
      range:"-0.18%..-0.35%"
    };
  }

  // Formula 2 — BTC UP -> SHORT ALT
  if(
    pct>0 &&
    absPct>=BTC1M_LIVE.SHORT_MIN_ABS_PCT &&
    absPct<BTC1M_LIVE.SHORT_MAX_ABS_PCT
  ){
    return {
      eligible:true,
      reason:"BTC1M_SHORT_RANGE_MATCH",
      setup:"BTC1M_SHORT_V1",
      side:"SHORT",
      btc_direction:"BTC_UP",
      btc_1m_move_pct:round(pct,4),
      btc_1m_abs_move_pct:round(absPct,4),
      latest_ts:latestTs,
      previous_ts:previousTs,
      age_sec:round(ageMs/1000,1),
      gap_sec:round(gapMs/1000,1),
      range:"+0.14%..+0.19%"
    };
  }

  return {
    eligible:false,
    reason:"BTC_1M_OUTSIDE_DIRECTIONAL_LIVE_RANGES",
    btc_direction:pct>0?"BTC_UP":pct<0?"BTC_DOWN":"FLAT",
    btc_1m_move_pct:round(pct,4),
    btc_1m_abs_move_pct:round(absPct,4),
    latest_ts:latestTs,
    previous_ts:previousTs,
    age_sec:round(ageMs/1000,1),
    gap_sec:round(gapMs/1000,1)
  };
}



// ============================================================
// V1.11.56 — BTC3M LIVE FORMULAS
// Frozen after the unified causal backtest + robustness sweep.
// BTC1M formula is NOT changed.
//
// BTC3M_STRONG_LONG:
//   BTC 3m -0.40% <= move <= -0.30%
//   alt-market 5m median >= -0.13%
//   => LONG
//
// BTC3M_BASE_LONG:
//   BTC 3m -0.15% <= move < -0.10%
//   order_flow >= +32.812
//   obi_shift_score <= -100
//   => LONG
//
// BTC3M_STRONG_SHORT:
//   BTC 3m +0.25% <= move < +0.30%
//   fast_score <= 33.58
//   order_flow_velocity <= -36.37
//   => SHORT
//
// Causal rule: only snapshots at or before the signal timestamp are used.
// ============================================================

const BTC3M_LIVE = {
  MAX_LATEST_AGE_MS: 120_000,
  LOOKBACK_MS: 180_000,
  LOOKBACK_MAX_EXTRA_MS: 120_000,
  STRONG_LONG_MIN: -0.40,
  STRONG_LONG_MAX: -0.30,
  BASE_LONG_MIN: -0.15,
  BASE_LONG_MAX: -0.10,
  STRONG_SHORT_MIN: 0.25,
  STRONG_SHORT_MAX: 0.30,
  STRONG_LONG_BREADTH_5M_MEDIAN_MIN: -0.13,
  BASE_LONG_ORDER_FLOW_MIN: 32.812,
  BASE_LONG_OBI_MAX: -100,
  STRONG_SHORT_FAST_MAX: 33.58,
  STRONG_SHORT_FLOW_VELOCITY_MAX: -36.37,
} as const;

let btc3mBreadthCache:{bucket:number,value:any}|null=null;

function medianNumber(values:number[]):number|null{
  const a=values.filter(Number.isFinite).sort((x,y)=>x-y);
  if(!a.length) return null;
  const m=Math.floor(a.length/2);
  return a.length%2?a[m]:(a[m-1]+a[m])/2;
}

async function btc3mMoveForLive(env:Env, signalTs:number){
  if(!env.DB) return {eligible:false,reason:"D1_NOT_BOUND"};

  const latest:any=await env.DB.prepare(`
    SELECT ts,price FROM market_snapshots
    WHERE coin='BTC' AND ts<=?
    ORDER BY ts DESC LIMIT 1
  `).bind(signalTs).first();

  const latestTs=Number(latest?.ts), latestPrice=Number(latest?.price);
  if(!Number.isFinite(latestTs)||!Number.isFinite(latestPrice)||latestPrice<=0)
    return {eligible:false,reason:"BTC3M_LATEST_MISSING"};

  const ageMs=signalTs-latestTs;
  if(ageMs<0||ageMs>BTC3M_LIVE.MAX_LATEST_AGE_MS)
    return {eligible:false,reason:"BTC3M_LATEST_STALE",age_sec:round(ageMs/1000,1)};

  const targetTs=latestTs-BTC3M_LIVE.LOOKBACK_MS;
  const base:any=await env.DB.prepare(`
    SELECT ts,price FROM market_snapshots
    WHERE coin='BTC' AND ts<=?
    ORDER BY ts DESC LIMIT 1
  `).bind(targetTs).first();

  const baseTs=Number(base?.ts), basePrice=Number(base?.price);
  if(!Number.isFinite(baseTs)||!Number.isFinite(basePrice)||basePrice<=0)
    return {eligible:false,reason:"BTC3M_BASE_MISSING"};

  const spanMs=latestTs-baseTs;
  if(spanMs<BTC3M_LIVE.LOOKBACK_MS || spanMs>BTC3M_LIVE.LOOKBACK_MS+BTC3M_LIVE.LOOKBACK_MAX_EXTRA_MS)
    return {eligible:false,reason:"BTC3M_SPAN_OUTSIDE_CAUSAL_WINDOW",span_sec:round(spanMs/1000,1)};

  const move=100*(latestPrice-basePrice)/basePrice;
  return {
    eligible:true,
    btc_3m_move_pct:round(move,4),
    latest_ts:latestTs,
    base_ts:baseTs,
    age_sec:round(ageMs/1000,1),
    span_sec:round(spanMs/1000,1),
  };
}

async function altBreadth5mMedianForLive(env:Env, signalTs:number){
  const bucket=Math.floor(signalTs/30_000);
  if(btc3mBreadthCache?.bucket===bucket) return btc3mBreadthCache.value;
  if(!env.DB) return {median:null,coins:0,reason:"D1_NOT_BOUND"};

  const start=signalTs-7*60_000;
  const q:any=await env.DB.prepare(`
    SELECT coin,ts,price FROM market_snapshots
    WHERE coin!='BTC' AND ts>=? AND ts<=?
    ORDER BY coin ASC,ts ASC
  `).bind(start,signalTs).all();
  const rows:any[]=q?.results??[];
  const by=new Map<string,any[]>();
  for(const r of rows){
    const c=String(r.coin??"");
    if(!by.has(c)) by.set(c,[]);
    by.get(c)!.push(r);
  }
  const moves:number[]=[];
  for(const [coin,a] of by){
    const latest=[...a].reverse().find(x=>Number(x.ts)<=signalTs);
    if(!latest) continue;
    const target=Number(latest.ts)-5*60_000;
    const base=[...a].reverse().find(x=>Number(x.ts)<=target);
    const lp=Number(latest?.price), bp=Number(base?.price);
    if(!base||!Number.isFinite(lp)||!Number.isFinite(bp)||bp<=0) continue;
    moves.push(100*(lp-bp)/bp);
  }
  const med=medianNumber(moves);
  const value={median:med==null?null:round(med,4),coins:moves.length};
  btc3mBreadthCache={bucket,value};
  return value;
}

async function ensureBtc3mLiveTables(env:Env){
  if(!env.DB) return;
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS btc3m_setup_state(
    coin TEXT NOT NULL,
    setup_name TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 0,
    last_observation_id INTEGER,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(coin,setup_name)
  )`).run();
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS btc3m_execution_audit(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    observation_id INTEGER NOT NULL,
    detected_at INTEGER NOT NULL,
    datetime TEXT NOT NULL,
    coin TEXT NOT NULL,
    side TEXT NOT NULL,
    setup_name TEXT NOT NULL,
    btc_3m_move_pct REAL,
    breadth_5m_median REAL,
    signal_price REAL,
    execution_status TEXT NOT NULL DEFAULT 'DETECTED',
    execution_reason TEXT,
    exchange_request_sent INTEGER NOT NULL DEFAULT 0,
    ledger_crossing_id TEXT,
    updated_at INTEGER NOT NULL,
    UNIQUE(observation_id,setup_name)
  )`).run();
  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_btc3m_audit_setup_ts
    ON btc3m_execution_audit(setup_name,detected_at DESC)`).run();
}

async function claimBtc3mLiveSetup(env:Env, pre:any){
  if(!env.DB) return {recorded:false,reason:"D1_NOT_BOUND"};
  await ensureBtc3mLiveTables(env);

  const obsId=Number(pre?.observation_id), signalTs=Number(pre?.ts??Date.now());
  const coin=String(pre?.coin??"").toUpperCase();
  if(!Number.isFinite(obsId)||!coin||coin==="BTC")
    return {recorded:false,reason:"BTC3M_INVALID_PREMOVE"};

  const btc=await btc3mMoveForLive(env,signalTs);
  if(!btc?.eligible){
    await env.DB.prepare(`UPDATE btc3m_setup_state SET active=0,last_observation_id=NULL,updated_at=? WHERE coin=?`)
      .bind(Date.now(),coin).run();
    return {recorded:false,reason:btc?.reason??"BTC3M_NOT_ELIGIBLE",btc};
  }

  const move=Number(btc.btc_3m_move_pct);
  const fast=Number(pre?.fast_score);
  const of=Number(pre?.order_flow);
  const ofv=Number(pre?.order_flow_velocity);
  const obi=Number(pre?.obi_shift_score);

  let setup:string|null=null, side:"LONG"|"SHORT"|null=null, reason="", breadth:any=null;

  if(move>=BTC3M_LIVE.STRONG_LONG_MIN && move<=BTC3M_LIVE.STRONG_LONG_MAX){
    breadth=await altBreadth5mMedianForLive(env,signalTs);
    if(Number.isFinite(Number(breadth?.median)) &&
       Number(breadth.median)>=BTC3M_LIVE.STRONG_LONG_BREADTH_5M_MEDIAN_MIN){
      setup="BTC3M_STRONG_LONG"; side="LONG"; reason="BTC3M_STRONG_LONG_PASS";
    }
  }

  if(!setup && move>=BTC3M_LIVE.BASE_LONG_MIN && move<BTC3M_LIVE.BASE_LONG_MAX &&
     Number.isFinite(of) && of>=BTC3M_LIVE.BASE_LONG_ORDER_FLOW_MIN &&
     Number.isFinite(obi) && obi<=BTC3M_LIVE.BASE_LONG_OBI_MAX){
    setup="BTC3M_BASE_LONG"; side="LONG"; reason="BTC3M_BASE_LONG_PASS";
  }

  if(!setup && move>=BTC3M_LIVE.STRONG_SHORT_MIN && move<BTC3M_LIVE.STRONG_SHORT_MAX &&
     Number.isFinite(fast) && fast<=BTC3M_LIVE.STRONG_SHORT_FAST_MAX &&
     Number.isFinite(ofv) && ofv<=BTC3M_LIVE.STRONG_SHORT_FLOW_VELOCITY_MAX){
    setup="BTC3M_STRONG_SHORT"; side="SHORT"; reason="BTC3M_STRONG_SHORT_PASS";
  }

  if(!setup||!side){
    await env.DB.prepare(`UPDATE btc3m_setup_state SET active=0,last_observation_id=NULL,updated_at=? WHERE coin=?`)
      .bind(Date.now(),coin).run();
    return {recorded:false,reason:"BTC3M_NO_FROZEN_FORMULA_MATCH",btc};
  }

  const state:any=await env.DB.prepare(`SELECT * FROM btc3m_setup_state WHERE coin=? AND setup_name=?`)
    .bind(coin,setup).first();
  if(state && Number(state.active)===1){
    return {recorded:false,reason:"BTC3M_SETUP_ALREADY_ACTIVE",setup,side,btc};
  }

  const now=Date.now();
  const crossingId=`BTC3M:${setup}:${obsId}`;
  await env.DB.prepare(`INSERT OR IGNORE INTO btc3m_execution_audit(
    observation_id,detected_at,datetime,coin,side,setup_name,btc_3m_move_pct,breadth_5m_median,
    signal_price,execution_status,execution_reason,ledger_crossing_id,updated_at
  ) VALUES(?,?,?,?,?,?,?,?,?,'DETECTED',?,?,?)`).bind(
    obsId,now,new Date(now).toISOString(),coin,side,setup,move,
    Number.isFinite(Number(breadth?.median))?Number(breadth.median):null,
    Number(pre?.price),reason,crossingId,now
  ).run();

  await env.DB.prepare(`INSERT INTO btc3m_setup_state(coin,setup_name,active,last_observation_id,updated_at)
    VALUES(?,?,1,?,?)
    ON CONFLICT(coin,setup_name) DO UPDATE SET active=1,last_observation_id=excluded.last_observation_id,updated_at=excluded.updated_at`)
    .bind(coin,setup,obsId,now).run();

  return {recorded:true,coin,setup,side,observation_id:obsId,crossing_id:crossingId,btc,breadth,reason};
}

async function finishBtc3mAttempt(env:Env, live:any, result:any){
  if(!env.DB||!live?.recorded||!live?.setup||!live?.observation_id) return;
  const status=String(result?.status??"ERROR");
  const reason=String(result?.reason??result?.last_error??"");
  await env.DB.prepare(`UPDATE btc3m_execution_audit SET execution_status=?,execution_reason=?,exchange_request_sent=?,updated_at=?
    WHERE observation_id=? AND setup_name=?`).bind(
      status,reason||null,result?.exchange_request_sent===true?1:0,Date.now(),Number(live.observation_id),String(live.setup)
    ).run();
  const successful=status==='LIVE_ENTRY_FILLED_TPSL_CONFIRMED'||status==='LIVE_ENTRY_FILLED_TPSL_FAILED_AFTER_RETRIES';
  if(!successful){
    await env.DB.prepare(`UPDATE btc3m_setup_state SET active=0,last_observation_id=NULL,updated_at=?
      WHERE coin=? AND setup_name=? AND last_observation_id=?`)
      .bind(Date.now(),String(live.coin??""),String(live.setup),Number(live.observation_id)).run();
  }
}




// ============================================================
// V1.11.57 — BTC5M + BTC10M FROZEN LIVE FORMULAS
// Adds four independently backtested regimes. Existing BTC1M/BTC3M logic is unchanged.
// Causal parity with research: a BTC trigger may be followed by the FIRST PRE-MOVE observation
// for up to 180 seconds. No future BTC/PRE-MOVE data is read.
// ============================================================
const BTC_MULTI_LIVE = {
  TRIGGER_TO_PREMOVE_MS: 180_000,
  MAX_LATEST_AGE_MS: 120_000,
  LOOKBACK_EXTRA_MS: 120_000,
} as const;

type BtcMultiSetup = {name:string; horizonMin:5|10; min:number; max:number; side:"LONG"|"SHORT"};
const BTC_MULTI_SETUPS:BtcMultiSetup[] = [
  {name:"BTC5M_STRONG_LONG", horizonMin:5, min:-0.40, max:-0.35, side:"LONG"},
  {name:"BTC5M_STRONG_SHORT",horizonMin:5, min: 0.35, max: 0.40, side:"SHORT"},
  {name:"BTC10M_CONTRA_LONG", horizonMin:10,min:-0.43, max:-0.37, side:"LONG"},
  {name:"BTC10M_FOLLOW_SHORT",horizonMin:10,min:-0.58, max:-0.51, side:"SHORT"},
];

async function btcRecentTriggerForSetup(env:Env, signalTs:number, cfg:BtcMultiSetup){
  if(!env.DB) return {eligible:false,reason:"D1_NOT_BOUND"};
  const horizonMs=cfg.horizonMin*60_000;
  const from=signalTs-BTC_MULTI_LIVE.TRIGGER_TO_PREMOVE_MS;
  const historyFrom=from-horizonMs-BTC_MULTI_LIVE.LOOKBACK_EXTRA_MS;
  const q:any=await env.DB.prepare(`SELECT ts,price FROM market_snapshots WHERE coin='BTC' AND ts>=? AND ts<=? ORDER BY ts ASC`)
    .bind(historyFrom,signalTs).all();
  const rows:any[]=q?.results??[];
  if(rows.length<2) return {eligible:false,reason:`BTC${cfg.horizonMin}M_HISTORY_INSUFFICIENT`};
  let best:any=null;
  for(let i=0;i<rows.length;i++){
    const t=Number(rows[i]?.ts), px=Number(rows[i]?.price);
    if(!Number.isFinite(t)||!Number.isFinite(px)||px<=0||t<from||t>signalTs) continue;
    const target=t-horizonMs;
    let base:any=null;
    for(let j=i-1;j>=0;j--){ if(Number(rows[j]?.ts)<=target){base=rows[j];break;} }
    const bt=Number(base?.ts), bp=Number(base?.price);
    if(!Number.isFinite(bt)||!Number.isFinite(bp)||bp<=0) continue;
    const span=t-bt;
    if(span<horizonMs||span>horizonMs+BTC_MULTI_LIVE.LOOKBACK_EXTRA_MS) continue;
    const move=100*(px-bp)/bp;
    if(move>=cfg.min&&move<=cfg.max) best={eligible:true,trigger_ts:t,btc_move_pct:round(move,4),span_sec:round(span/1000,1),trigger_age_sec:round((signalTs-t)/1000,1)};
  }
  return best??{eligible:false,reason:`${cfg.name}_NO_TRIGGER_LAST_180S`};
}

function btcMultiFeaturePass(name:string, pre:any){
  const score=Number(pre?.pre_move_score), compression=Number(pre?.compression_range_pct);
  const move3=Number(pre?.move_3m_pct), oiacc=Number(pre?.oi_acceleration_pct), ofacc=Number(pre?.order_flow_acceleration);
  if(name==="BTC5M_STRONG_LONG") return Number.isFinite(score)&&score>=58.08&&Number.isFinite(compression)&&compression>=0.34566;
  if(name==="BTC5M_STRONG_SHORT") return Number.isFinite(move3)&&move3>=0.396&&Number.isFinite(oiacc)&&oiacc<=-0.01;
  if(name==="BTC10M_CONTRA_LONG") return Number.isFinite(score)&&score>=60&&Number.isFinite(ofacc)&&ofacc>=0;
  if(name==="BTC10M_FOLLOW_SHORT") return Number.isFinite(score)&&score>=45&&Number.isFinite(ofacc)&&ofacc>=0;
  return false;
}

async function ensureBtcMultiLiveTables(env:Env){
  if(!env.DB) return;
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS btc_multi_setup_state(coin TEXT NOT NULL,setup_name TEXT NOT NULL,active INTEGER NOT NULL DEFAULT 0,last_observation_id INTEGER,updated_at INTEGER NOT NULL,PRIMARY KEY(coin,setup_name))`).run();
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS btc_multi_execution_audit(id INTEGER PRIMARY KEY AUTOINCREMENT,observation_id INTEGER NOT NULL,detected_at INTEGER NOT NULL,datetime TEXT NOT NULL,coin TEXT NOT NULL,side TEXT NOT NULL,setup_name TEXT NOT NULL,horizon_min INTEGER NOT NULL,btc_move_pct REAL,btc_trigger_ts INTEGER,trigger_age_sec REAL,pre_move_score REAL,compression_range_pct REAL,move_3m_pct REAL,oi_acceleration_pct REAL,order_flow_acceleration REAL,signal_price REAL,execution_status TEXT NOT NULL DEFAULT 'DETECTED',execution_reason TEXT,exchange_request_sent INTEGER NOT NULL DEFAULT 0,ledger_crossing_id TEXT,updated_at INTEGER NOT NULL,UNIQUE(observation_id,setup_name))`).run();
  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_btc_multi_audit_setup_ts ON btc_multi_execution_audit(setup_name,detected_at DESC)`).run();
}

async function claimBtcMultiLiveSetups(env:Env, pre:any){
  if(!env.DB) return [];
  await ensureBtcMultiLiveTables(env);
  const obsId=Number(pre?.observation_id), signalTs=Number(pre?.ts??Date.now()), coin=String(pre?.coin??"").toUpperCase();
  if(!Number.isFinite(obsId)||!coin||coin==="BTC") return [];
  const out:any[]=[];
  for(const cfg of BTC_MULTI_SETUPS){
    if(!btcMultiFeaturePass(cfg.name,pre)) continue;
    const btc=await btcRecentTriggerForSetup(env,signalTs,cfg);
    if(!btc?.eligible) continue;
    const state:any=await env.DB.prepare(`SELECT * FROM btc_multi_setup_state WHERE coin=? AND setup_name=?`).bind(coin,cfg.name).first();
    if(state&&Number(state.active)===1) continue;
    const now=Date.now(), crossingId=`BTC${cfg.horizonMin}M:${cfg.name}:${obsId}`;
    const ins:any=await env.DB.prepare(`INSERT OR IGNORE INTO btc_multi_execution_audit(observation_id,detected_at,datetime,coin,side,setup_name,horizon_min,btc_move_pct,btc_trigger_ts,trigger_age_sec,pre_move_score,compression_range_pct,move_3m_pct,oi_acceleration_pct,order_flow_acceleration,signal_price,execution_status,execution_reason,ledger_crossing_id,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'DETECTED',?,?,?)`)
      .bind(obsId,now,new Date(now).toISOString(),coin,cfg.side,cfg.name,cfg.horizonMin,Number(btc.btc_move_pct),Number(btc.trigger_ts),Number(btc.trigger_age_sec),Number(pre?.pre_move_score),Number(pre?.compression_range_pct),Number(pre?.move_3m_pct),Number(pre?.oi_acceleration_pct),Number(pre?.order_flow_acceleration),Number(pre?.price),`${cfg.name}_PASS`,crossingId,now).run();
    if(Number(ins?.meta?.changes??0)!==1) continue;
    await env.DB.prepare(`INSERT INTO btc_multi_setup_state(coin,setup_name,active,last_observation_id,updated_at) VALUES(?,?,1,?,?) ON CONFLICT(coin,setup_name) DO UPDATE SET active=1,last_observation_id=excluded.last_observation_id,updated_at=excluded.updated_at`).bind(coin,cfg.name,obsId,now).run();
    out.push({recorded:true,coin,setup:cfg.name,side:cfg.side,horizonMin:cfg.horizonMin,observation_id:obsId,crossing_id:crossingId,btc});
  }
  return out;
}

async function finishBtcMultiAttempt(env:Env, live:any, result:any){
  if(!env.DB||!live?.recorded) return;
  const status=String(result?.status??"ERROR"), reason=String(result?.reason??result?.last_error??"");
  await env.DB.prepare(`UPDATE btc_multi_execution_audit SET execution_status=?,execution_reason=?,exchange_request_sent=?,updated_at=? WHERE observation_id=? AND setup_name=?`).bind(status,reason||null,result?.exchange_request_sent===true?1:0,Date.now(),Number(live.observation_id),String(live.setup)).run();
  const successful=status==='LIVE_ENTRY_FILLED_TPSL_CONFIRMED'||status==='LIVE_ENTRY_FILLED_TPSL_FAILED_AFTER_RETRIES';
  if(!successful) await env.DB.prepare(`UPDATE btc_multi_setup_state SET active=0,last_observation_id=NULL,updated_at=? WHERE coin=? AND setup_name=? AND last_observation_id=?`).bind(Date.now(),String(live.coin),String(live.setup),Number(live.observation_id)).run();
}

// ============================================================
// V1.11.45 — BTC1M SIGNAL WATCH
//
// Records EVERY PRE-MOVE TRIGGERED observation before the LIVE range gate.
// This is diagnostics only and does not change execution eligibility.
//
// /btc1m-signals
//   ?limit=200
//   ?hours=24
//   ?qualified=1|0
//   ?coin=ETH
//
// Qualified formulas:
//   BTC DOWN 0.18 <= abs < 0.35 -> LONG
//   BTC UP   0.14 <= abs < 0.19 -> SHORT
// ============================================================

async function ensureBtc1mSignalWatch(env:Env){
  if(!env.DB) return;
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS btc1m_signal_watch(
    observation_id INTEGER PRIMARY KEY,
    observed_at INTEGER NOT NULL,
    datetime TEXT NOT NULL,
    coin TEXT NOT NULL,
    pre_move_side TEXT,
    pre_move_score REAL,
    fast_score REAL,
    signal_price REAL,
    btc_latest_ts INTEGER,
    btc_previous_ts INTEGER,
    btc_direction TEXT,
    btc_1m_move_pct REAL,
    btc_1m_abs_move_pct REAL,
    btc_age_sec REAL,
    btc_gap_sec REAL,
    qualified INTEGER NOT NULL DEFAULT 0,
    target_side TEXT,
    setup_name TEXT,
    target_range TEXT,
    reason TEXT NOT NULL,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
  )`).run();

  await env.DB.prepare(`
    CREATE INDEX IF NOT EXISTS idx_btc1m_signal_watch_observed
    ON btc1m_signal_watch(observed_at DESC)
  `).run();

  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS btc1m_signal_watch_meta(
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL
  )`).run();

  // V1.11.46 counter epoch: first request/run after deploy establishes "zero now".
  // Existing diagnostic rows are preserved, but DAILY/TOTAL counters ignore anything before this epoch.
  await env.DB.prepare(`
    INSERT OR IGNORE INTO btc1m_signal_watch_meta(key,value,updated_at)
    VALUES('counter_epoch_ms',?,?)
  `).bind(String(Date.now()),Date.now()).run();
}

async function recordBtc1mSignalWatch(env:Env, pre:any, btc:any){
  if(!env.DB) return;
  await ensureBtc1mSignalWatch(env);

  const obsId=Number(pre?.observation_id);
  if(!Number.isFinite(obsId)) return;

  const qualified=(btc?.final_qualified===true) ? 1 : 0;

  await env.DB.prepare(`INSERT OR REPLACE INTO btc1m_signal_watch(
    observation_id,observed_at,datetime,coin,pre_move_side,pre_move_score,fast_score,signal_price,
    btc_latest_ts,btc_previous_ts,btc_direction,btc_1m_move_pct,btc_1m_abs_move_pct,
    btc_age_sec,btc_gap_sec,qualified,target_side,setup_name,target_range,reason
  ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`).bind(
    obsId,
    Number(pre?.ts??Date.now()),
    String(pre?.datetime??new Date(Number(pre?.ts??Date.now())).toISOString()),
    String(pre?.coin??''),
    String(pre?.side??''),
    Number(pre?.pre_move_score),
    Number(pre?.fast_score),
    Number(pre?.price),
    Number.isFinite(Number(btc?.latest_ts))?Number(btc.latest_ts):null,
    Number.isFinite(Number(btc?.previous_ts))?Number(btc.previous_ts):null,
    String(btc?.btc_direction??''),
    Number.isFinite(Number(btc?.btc_1m_move_pct))?Number(btc.btc_1m_move_pct):null,
    Number.isFinite(Number(btc?.btc_1m_abs_move_pct))?Number(btc.btc_1m_abs_move_pct):null,
    Number.isFinite(Number(btc?.age_sec))?Number(btc.age_sec):null,
    Number.isFinite(Number(btc?.gap_sec))?Number(btc.gap_sec):null,
    qualified,
    qualified?String(btc?.target_side??btc?.side??''):null,
    qualified?String(btc?.final_setup??btc?.setup??''):null,
    qualified?String(btc?.range??''):null,
    String(btc?.final_reason??btc?.reason??'UNKNOWN')
  ).run();
}

async function getBtc1mSignalWatch(env:Env,url:URL){
  if(!env.DB) return {success:false,worker:"cryptobot",version:VERSION,error:"D1_NOT_BOUND"};

  await ensureBtc1mSignalWatch(env);

  const rawLimit=Number(url.searchParams.get("limit")??200);
  const limit=Math.max(1,Math.min(1000,Number.isFinite(rawLimit)?Math.floor(rawLimit):200));

  const rawHours=Number(url.searchParams.get("hours")??24);
  const hours=Math.max(1,Math.min(24*30,Number.isFinite(rawHours)?rawHours:24));
  const since=Date.now()-hours*3600000;

  const qualifiedParam=url.searchParams.get("qualified");
  const coin=(url.searchParams.get("coin")??"").trim().toUpperCase();

  const epochRow:any=await env.DB.prepare(`
    SELECT value FROM btc1m_signal_watch_meta WHERE key='counter_epoch_ms'
  `).first();
  const counterEpoch=Number(epochRow?.value??Date.now());

  // Sofia calendar-day boundary, independent of Worker UTC runtime.
  const sofiaNow=new Date(new Date().toLocaleString("en-US",{timeZone:"Europe/Sofia"}));
  const sofiaY=sofiaNow.getFullYear(), sofiaM=sofiaNow.getMonth(), sofiaD=sofiaNow.getDate();
  const dayKey=`${sofiaY}-${String(sofiaM+1).padStart(2,"0")}-${String(sofiaD).padStart(2,"0")}`;

  // Convert Sofia midnight to UTC robustly by testing the possible UTC offsets (+02/+03).
  let sofiaDayStart=Date.now();
  for(const offHours of [2,3]){
    const candidate=Date.UTC(sofiaY,sofiaM,sofiaD,0,0,0)-offHours*3600000;
    const local=new Date(new Date(candidate).toLocaleString("en-US",{timeZone:"Europe/Sofia"}));
    if(local.getFullYear()===sofiaY && local.getMonth()===sofiaM && local.getDate()===sofiaD &&
       local.getHours()===0 && local.getMinutes()===0){
      sofiaDayStart=candidate; break;
    }
  }

  const effectiveDailyStart=Math.max(counterEpoch,sofiaDayStart);

  const counterRow=async(startMs:number)=>{
    const x:any=await env.DB.prepare(`
      SELECT
        COUNT(*) total,
        SUM(CASE WHEN qualified=1 THEN 1 ELSE 0 END) qualified,
        SUM(CASE WHEN qualified=0 THEN 1 ELSE 0 END) rejected,
        SUM(CASE WHEN target_side='LONG' THEN 1 ELSE 0 END) long_qualified,
        SUM(CASE WHEN target_side='SHORT' THEN 1 ELSE 0 END) short_qualified
      FROM btc1m_signal_watch
      WHERE observed_at>=?
    `).bind(startMs).first();
    return {
      checks:Number(x?.total??0),
      qualified:Number(x?.qualified??0),
      rejected:Number(x?.rejected??0),
      long:Number(x?.long_qualified??0),
      short:Number(x?.short_qualified??0)
    };
  };

  const dailyCount=await counterRow(effectiveDailyStart);
  const totalCount=await counterRow(counterEpoch);

  const where:string[]=["w.observed_at>=?"];
  const binds:any[]=[since];

  if(qualifiedParam==="1"||qualifiedParam==="0"){
    where.push("w.qualified=?");
    binds.push(Number(qualifiedParam));
  }
  if(coin){
    where.push("w.coin=?");
    binds.push(coin);
  }

  const whereSql=where.join(" AND ");

  const summary:any=await env.DB.prepare(`
    SELECT
      COUNT(*) total,
      SUM(CASE WHEN w.qualified=1 THEN 1 ELSE 0 END) qualified,
      SUM(CASE WHEN w.qualified=0 THEN 1 ELSE 0 END) rejected,
      SUM(CASE WHEN w.target_side='LONG' THEN 1 ELSE 0 END) long_qualified,
      SUM(CASE WHEN w.target_side='SHORT' THEN 1 ELSE 0 END) short_qualified,
      ROUND(AVG(CASE WHEN w.btc_1m_abs_move_pct IS NOT NULL THEN w.btc_1m_abs_move_pct END),4) avg_btc_abs_move
    FROM btc1m_signal_watch w
    WHERE ${whereSql}
  `).bind(...binds).first();

  const reasons:any[]=(await env.DB.prepare(`
    SELECT w.reason,COUNT(*) n
    FROM btc1m_signal_watch w
    WHERE ${whereSql}
    GROUP BY w.reason
    ORDER BY n DESC,w.reason
  `).bind(...binds).all()).results??[];

  const rows:any[]=(await env.DB.prepare(`
    SELECT
      w.observation_id,
      w.observed_at,
      w.datetime,
      w.coin,
      w.pre_move_side,
      w.pre_move_score,
      w.fast_score,
      w.signal_price,
      w.btc_direction,
      w.btc_1m_move_pct,
      w.btc_1m_abs_move_pct,
      w.btc_age_sec,
      w.btc_gap_sec,
      w.qualified,
      w.target_side,
      w.setup_name,
      w.target_range,
      w.reason,
      a.execution_status,
      a.execution_reason,
      a.exchange_request_sent,
      a.ledger_crossing_id
    FROM btc1m_signal_watch w
    LEFT JOIN live_ab_execution_audit a
      ON a.observation_id=w.observation_id
    WHERE ${whereSql} AND w.qualified=1
    ORDER BY w.observed_at DESC,w.observation_id DESC
    LIMIT ?
  `).bind(...binds,limit).all()).results??[];

  return {
    success:true,
    worker:"cryptobot",
    version:VERSION,
    endpoint:"BTC1M_SIGNAL_WATCH",
    live_strategy:"BTC1M_DIRECTIONAL_PREMOVE_FILTER_V1",
    live_rules:{
      order:"PRE_MOVE potential -> BTC 1m CONTRA direction -> target-side PRE_MOVE filter -> ENTRY",
      pre_move_side:"DIAGNOSTIC_ONLY_NOT_AN_ENTRY_GATE",
      btc_snapshot_age_max_sec:120,
      btc_snapshot_gap_sec:"45-90",
      long:"BTC DOWN abs >=0.18% and <0.35% -> LONG; then Compression >=0.75 and target DFA >=5",
      short:"BTC UP abs >=0.14% and <0.19% -> SHORT; then DFA >=5 and (Compression >=0.88 or 0.70<=Compression<0.75)",
      direction:"BTC_1M_CONTRA_IS_AUTHORITATIVE"
    },
    counters:{
      reset_mode:"V1.11.46_EPOCH",
      counter_epoch_ms:counterEpoch,
      counter_epoch:new Date(counterEpoch).toISOString(),
      daily_timezone:"Europe/Sofia",
      daily_date:dayKey,
      daily_since:new Date(effectiveDailyStart).toISOString(),
      daily:dailyCount,
      total:totalCount
    },
    filters:{
      hours,
      limit,
      qualified:qualifiedParam==="1"?true:qualifiedParam==="0"?false:"ALL",
      coin:coin||"ALL",
      signals_array:"QUALIFIED_ONLY"
    },
    summary:{
      checks:Number(summary?.total??0),
      qualified:Number(summary?.qualified??0),
      rejected:Number(summary?.rejected??0),
      long_qualified:Number(summary?.long_qualified??0),
      short_qualified:Number(summary?.short_qualified??0),
      avg_btc_abs_move:summary?.avg_btc_abs_move??null
    },
    by_reason:reasons,
    signals:rows.map((x:any)=>({
      ...x,
      qualified:Boolean(Number(x.qualified)),
      exchange_request_sent:Boolean(Number(x.exchange_request_sent??0))
    }))
  };
}

async function claimLiveABSetup(env:Env, pre:any){
  if(!env.DB) return {recorded:false,reason:"D1_NOT_BOUND"};

  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS live_ab_setup_state(
    coin TEXT PRIMARY KEY,current_setup TEXT,current_side TEXT,last_observation_id INTEGER,updated_at INTEGER NOT NULL
  )`).run();

  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS live_ab_execution_audit(
    observation_id INTEGER PRIMARY KEY, detected_at INTEGER NOT NULL, datetime TEXT NOT NULL,
    coin TEXT NOT NULL, side TEXT NOT NULL, setup_name TEXT NOT NULL, pre_move_score REAL,
    fast_score REAL, signal_price REAL, execution_status TEXT NOT NULL DEFAULT 'DETECTED',
    execution_reason TEXT, exchange_request_sent INTEGER NOT NULL DEFAULT 0,
    ledger_crossing_id TEXT, updated_at INTEGER NOT NULL
  )`).run();

  const coin=String(pre?.coin??'');
  const obsId=Number(pre?.observation_id);
  const signalTs=Number(pre?.ts??Date.now());

  // V1.11.50 LIVE ORDER:
  // 1) PRE-MOVE supplies a potential movement observation + raw features.
  //    Its stored LONG/SHORT `side` is diagnostic only and is NOT an entry gate.
  // 2) BTC 1m chooses the LIVE direction CONTRA BTC:
  //      BTC DOWN abs >=0.18% && <0.35% -> LONG
  //      BTC UP   abs >=0.14% && <0.19% -> SHORT
  //    with latest age <=120s and snapshot gap 45..90s.
  // 3) Apply the PRE-MOVE filter for the BTC-selected target side:
  //      LONG : compression >=0.75 AND target-DFA >=5
  //      SHORT: target-DFA >=5 AND
  //             (compression >=0.88 OR 0.70 <= compression <0.75)
  //    target-DFA is raw order_flow_acceleration expressed in the BTC-selected
  //    trade direction (LONG => +raw accel, SHORT => -raw accel).
  // 4) PASS => ENTRY candidate. FAIL => reject.
  //
  // There is intentionally NO requirement that pre.side == BTC target side.

  if(!Number.isFinite(obsId)){
    return {recorded:false,reason:"PRE_MOVE_OBSERVATION_MISSING"};
  }

  const btc=await btc1mDirectionForLive(env,signalTs);

  if(!btc.eligible){
    const watch={...btc,final_qualified:false,final_reason:String(btc?.reason??"BTC1M_REJECTED")};
    try{
      await recordBtc1mSignalWatch(env,pre,watch);
    }catch(e){
      console.log("BTC1M_SIGNAL_WATCH_WRITE_FAILED",String((e as any)?.message??e));
    }

    await env.DB.prepare(`INSERT INTO live_ab_setup_state(
      coin,current_setup,current_side,last_observation_id,updated_at
    ) VALUES(?,NULL,NULL,NULL,?)
      ON CONFLICT(coin) DO UPDATE SET
        current_setup=NULL,
        current_side=NULL,
        last_observation_id=NULL,
        updated_at=excluded.updated_at`)
      .bind(coin,Date.now()).run();

    return {recorded:false,reason:btc.reason,btc};
  }

  const side=String(btc?.side??'');
  if(side!=='LONG' && side!=='SHORT'){
    const watch={...btc,final_qualified:false,final_reason:"BTC1M_TARGET_SIDE_INVALID"};
    try{
      await recordBtc1mSignalWatch(env,pre,watch);
    }catch(e){
      console.log("BTC1M_SIGNAL_WATCH_WRITE_FAILED",String((e as any)?.message??e));
    }
    return {recorded:false,reason:"BTC1M_TARGET_SIDE_INVALID",btc};
  }

  const compression=Number(pre?.compression_range_pct);
  const rawFlowAccel=Number(pre?.order_flow_acceleration);
  const targetDir=side==='LONG'?1:-1;
  const targetDfa=rawFlowAccel*targetDir;

  const dfaOk=Number.isFinite(targetDfa) && targetDfa>=5;
  const longCompressionOk=Number.isFinite(compression) && compression>=0.75;
  const shortCompressionOk=Number.isFinite(compression) &&
    (compression>=0.88 || (compression>=0.70 && compression<0.75));

  const filterPass=side==='LONG'
    ? (longCompressionOk && dfaOk)
    : (shortCompressionOk && dfaOk);

  const filterReason=filterPass
    ? (side==='LONG'
        ? "ENTRY_LONG_BTC_DOWN__COMP_GTE_075__DFA_GTE_5"
        : "ENTRY_SHORT_BTC_UP__COMP_GTE_088_OR_070_075__DFA_GTE_5")
    : (side==='LONG'
        ? "PREMOVE_LONG_FILTER_NOT_MET"
        : "PREMOVE_SHORT_FILTER_NOT_MET");

  const setup=side==='LONG'
    ? "BTC1M_LONG_PREMOVE_FILTER_V1"
    : "BTC1M_SHORT_PREMOVE_FILTER_V1";

  const watch={
    ...btc,
    final_qualified:filterPass,
    final_reason:filterReason,
    target_side:side,
    final_setup:setup,
    target_dfa:round(targetDfa,2),
    compression_range_pct:Number.isFinite(compression)?round(compression,4):null
  };

  // /btc1m-signals now records FINAL qualification:
  // BTC direction/range + the target-side PRE-MOVE filter.
  try{
    await recordBtc1mSignalWatch(env,pre,watch);
  }catch(e){
    console.log("BTC1M_SIGNAL_WATCH_WRITE_FAILED",String((e as any)?.message??e));
  }

  if(!filterPass){
    await env.DB.prepare(`INSERT INTO live_ab_setup_state(
      coin,current_setup,current_side,last_observation_id,updated_at
    ) VALUES(?,NULL,NULL,NULL,?)
      ON CONFLICT(coin) DO UPDATE SET
        current_setup=NULL,
        current_side=NULL,
        last_observation_id=NULL,
        updated_at=excluded.updated_at`)
      .bind(coin,Date.now()).run();

    return {
      recorded:false,
      reason:filterReason,
      side,
      btc,
      pre_move_filter:{
        compression_range_pct:Number.isFinite(compression)?round(compression,4):null,
        raw_order_flow_acceleration:Number.isFinite(rawFlowAccel)?round(rawFlowAccel,2):null,
        target_directional_flow_acceleration:Number.isFinite(targetDfa)?round(targetDfa,2):null,
        dfa_gte_5:dfaOk,
        long_compression_ok:longCompressionOk,
        short_compression_ok:shortCompressionOk,
        pass:false
      }
    };
  }

  const old:any=await env.DB.prepare(`
    SELECT * FROM live_ab_setup_state WHERE coin=?
  `).bind(coin).first();

  // One entry per coin while the exact same BTC-selected + PRE-MOVE-filtered setup remains active.
  if(
    old &&
    String(old.current_setup??'')===setup &&
    String(old.current_side??'')===side
  ){
    return {
      recorded:false,
      reason:"BTC1M_PREMOVE_FILTER_SETUP_ALREADY_ACTIVE",
      setup,
      side,
      btc,
      pre_move_filter:{
        compression_range_pct:round(compression,4),
        raw_order_flow_acceleration:round(rawFlowAccel,2),
        target_directional_flow_acceleration:round(targetDfa,2),
        pass:true
      }
    };
  }

  const detectedAt=Date.now();

  await env.DB.prepare(`INSERT OR IGNORE INTO live_ab_execution_audit(
    observation_id,detected_at,datetime,coin,side,setup_name,
    pre_move_score,fast_score,signal_price,
    execution_status,execution_reason,updated_at
  ) VALUES(?,?,?,?,?,?,?,?,?,'DETECTED',?,?)`)
    .bind(
      obsId,
      detectedAt,
      new Date(detectedAt).toISOString(),
      coin,
      side,
      setup,
      Number(pre?.pre_move_score),
      Number(pre?.fast_score),
      Number(pre?.price),
      `BTC1M=${btc.btc_1m_move_pct};abs=${btc.btc_1m_abs_move_pct};dir=${btc.btc_direction};age_sec=${btc.age_sec};gap_sec=${btc.gap_sec};range=${btc.range};compression=${round(compression,4)};target_dfa=${round(targetDfa,2)};pre_side_diag=${String(pre?.side??'')}`,
      detectedAt
    ).run();

  await env.DB.prepare(`INSERT INTO live_ab_setup_state(
    coin,current_setup,current_side,last_observation_id,updated_at
  ) VALUES(?,?,?,?,?)
    ON CONFLICT(coin) DO UPDATE SET
      current_setup=excluded.current_setup,
      current_side=excluded.current_side,
      last_observation_id=excluded.last_observation_id,
      updated_at=excluded.updated_at`)
    .bind(coin,setup,side,obsId,detectedAt).run();

  return {
    recorded:true,
    setup,
    side,
    observation_id:obsId,
    btc,
    pre_move_filter:{
      compression_range_pct:round(compression,4),
      raw_order_flow_acceleration:round(rawFlowAccel,2),
      target_directional_flow_acceleration:round(targetDfa,2),
      pass:true
    }
  };
}

async function finishLiveABAttempt(env:Env, pre:any, liveAB:any, result:any){
  if(!env.DB || !liveAB?.recorded || !pre?.observation_id) return;
  const obsId=Number(pre.observation_id), status=String(result?.status??'ERROR');
  const reason=String(result?.reason??result?.last_error??'');
  await env.DB.prepare(`UPDATE live_ab_execution_audit SET execution_status=?,execution_reason=?,exchange_request_sent=?,ledger_crossing_id=?,updated_at=? WHERE observation_id=?`)
    .bind(status,reason||null,result?.exchange_request_sent===true?1:0,`BTC1M:${obsId}`,Date.now(),obsId).run();
  const successful=status==='LIVE_ENTRY_FILLED_TPSL_CONFIRMED'||status==='LIVE_ENTRY_FILLED_TPSL_FAILED_AFTER_RETRIES';
  if(!successful){
    await env.DB.prepare(`UPDATE live_ab_setup_state SET current_setup=NULL,current_side=NULL,last_observation_id=NULL,updated_at=? WHERE coin=? AND last_observation_id=?`)
      .bind(Date.now(),String(pre.coin??''),obsId).run();
  }
}

async function auditPreMoveForFast65(env:Env, crossing:any){
  if(!env.DB || !crossing?.recorded) return {recorded:false,reason:'NO_NEW_FAST65_CROSSING'};
  await ensurePreMoveTables(env);
  const crossingId=Number(crossing.crossing_id);
  const episodeId=crossing.episode_id==null?null:Number(crossing.episode_id);
  const coin=String(crossing.coin??'');
  const fastSide=String(crossing.side??'');
  const fastTs=Number(crossing.crossing_ts);
  const fastPrice=Number(crossing.crossing_price);
  const fastScore=Number(crossing.crossing_score);
  if(!crossingId || !coin || !Number.isFinite(fastTs) || !Number.isFinite(fastPrice)) return {recorded:false,reason:'INVALID_CROSSING'};

  const existing:any=await env.DB.prepare(`SELECT * FROM pre_move_fast65_audits WHERE crossing_id=? LIMIT 1`).bind(crossingId).first();
  if(existing) return {recorded:false,reason:'ALREADY_AUDITED',audit:existing};

  // Strict hindsight guard: only observations that already existed at or before the
  // original FAST >=65 crossing are eligible. Nothing after T0 can influence this audit.
  const startTs=fastTs-5*60_000;
  const candidates:any[]=(await env.DB.prepare(`
    SELECT id,coin,ts,datetime,side,state,pre_move_score,price,fast_score,
           order_flow_velocity,order_flow_acceleration,oi_acceleration_pct,
           compression_range_pct,move_1m_pct,move_3m_pct,late_move_guard
    FROM pre_move_observations
    WHERE coin=? AND ts>=? AND ts<=? AND state='TRIGGERED'
    ORDER BY ts ASC
  `).bind(coin,startTs,fastTs).all()).results??[];

  // Prefer the earliest PRE-MOVE trigger in the SAME direction. If none exists,
  // retain the earliest opposite trigger so the comparison explicitly shows a miss.
  const same=candidates.filter((x:any)=>String(x.side)===fastSide);
  const chosen:any=(same[0]??candidates[0]??null);
  const found=!!chosen;
  const directionMatch=found ? (String(chosen.side)===fastSide?1:0) : null;
  const leadSeconds=found ? Math.max(0,(fastTs-Number(chosen.ts))/1000) : null;
  let moveToFast:number|null=null;
  if(found){
    moveToFast=fastSide==='LONG'
      ? pmPct(fastPrice,Number(chosen.price))
      : pmPct(Number(chosen.price),fastPrice);
  }
  const status=!found
    ? 'NO_PREMOVE_TRIGGER_5M'
    : directionMatch===1
      ? (Number(leadSeconds)>=30?'PREDICTED_BEFORE_FAST65':'SAME_MOMENT_AS_FAST65')
      : 'PREMOVE_DIRECTION_MISMATCH';

  await env.DB.prepare(`INSERT INTO pre_move_fast65_audits(
    crossing_id,episode_id,coin,fast65_side,fast65_ts,fast65_datetime,fast65_price,fast65_score,
    lookback_minutes,pre_move_found,pre_move_observation_id,pre_move_ts,pre_move_datetime,
    pre_move_side,pre_move_state,pre_move_score,pre_move_price,lead_seconds,direction_match,
    move_pre_to_fast_pct,captured_before_fast_pct,comparison_status
  ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`).bind(
    crossingId,episodeId,coin,fastSide,fastTs,new Date(fastTs).toISOString(),fastPrice,fastScore,
    5,found?1:0,chosen?.id??null,chosen?.ts??null,chosen?.datetime??null,
    chosen?.side??null,chosen?.state??null,chosen?.pre_move_score??null,chosen?.price??null,
    leadSeconds==null?null:round(leadSeconds,1),directionMatch,
    moveToFast==null?null:round(moveToFast,4),moveToFast==null?null:round(moveToFast,4),status
  ).run();

  if(found){
    await env.DB.prepare(`UPDATE pre_move_observations
      SET captured_before_fast_pct=COALESCE(captured_before_fast_pct,?)
      WHERE id=?`).bind(moveToFast==null?null:round(moveToFast,4),chosen.id).run();
  }

  return {
    recorded:true,crossing_id:crossingId,coin,fast65_side:fastSide,fast65_score:fastScore,
    pre_move_found:found,pre_move_side:chosen?.side??null,pre_move_score:chosen?.pre_move_score??null,
    lead_seconds:leadSeconds==null?null:round(leadSeconds,1),direction_match:directionMatch,
    move_pre_to_fast_pct:moveToFast==null?null:round(moveToFast,4),comparison_status:status
  };
}


function pmDirectionalReturn(side:string, entry:number, price:number):number|null{
  if(!Number.isFinite(entry)||!Number.isFinite(price)||entry<=0) return null;
  return side==='LONG' ? (price/entry-1)*100 : (entry/price-1)*100;
}

async function buildPreMoveForwardOutcome(env:Env, trigger:any){
  const ts=Number(trigger.ts), entry=Number(trigger.price), side=String(trigger.side);
  const now=Date.now(), endTs=ts+30*60_000;
  const rows:any[]=(await env.DB.prepare(`
    SELECT ts,price FROM market_snapshots
    WHERE coin=? AND ts>=? AND ts<=?
    ORDER BY ts ASC
  `).bind(String(trigger.coin),ts,Math.min(now,endTs)).all()).results??[];

  const checkpoints=[1,2,3,5,10,15,30];
  const returns:any={};
  for(const m of checkpoints){
    const target=ts+m*60_000;
    if(now<target){ returns[`${m}m`]=null; continue; }
    // V1.11.13: checkpoint sampling for ~60s snapshot cadence.
    // Prefer the first snapshot AFTER the requested checkpoint (up to +90s).
    // If it is missing, allow only a close snapshot just BEFORE it (max -30s).
    // This prevents T0/trigger price from being reused as the 1m result (= false 0%).
    let best:any=null;
    for(const r of rows){
      const rts=Number(r.ts);
      if(rts>=target && rts<=target+90_000){ best=r; break; }
    }
    if(!best){
      let bestBefore:any=null;
      for(const r of rows){
        const rts=Number(r.ts);
        if(rts>=target-30_000 && rts<target){
          if(!bestBefore || rts>Number(bestBefore.ts)) bestBefore=r;
        }
      }
      best=bestBefore;
    }
    if(!best){ returns[`${m}m`]=null; continue; }
    const v=pmDirectionalReturn(side,entry,Number(best.price));
    returns[`${m}m`]=v==null?null:round(v,4);
  }

  let mfe:number|null=null, mae:number|null=null;
  for(const r of rows){
    const v=pmDirectionalReturn(side,entry,Number(r.price));
    if(v==null) continue;
    mfe=mfe==null?v:Math.max(mfe,v);
    mae=mae==null?v:Math.min(mae,v);
  }

  const completed=now>=endTs;
  let firstPlus02:number|null=null, firstPlus05:number|null=null, firstMinus02:number|null=null;
  for(const r of rows){
    const v=pmDirectionalReturn(side,entry,Number(r.price));
    if(v==null) continue;
    const mins=(Number(r.ts)-ts)/60_000;
    if(firstPlus02==null && v>=0.20) firstPlus02=mins;
    if(firstPlus05==null && v>=0.50) firstPlus05=mins;
    if(firstMinus02==null && v<=-0.20) firstMinus02=mins;
  }

  return {
    trigger_id:Number(trigger.id),
    coin:String(trigger.coin),
    datetime:trigger.datetime,
    side,
    pre_move_score:Number(trigger.pre_move_score),
    reference_price:entry,
    completed_30m:completed,
    age_minutes:round((now-ts)/60_000,1),
    returns,
    mfe_30m_pct:mfe==null?null:round(mfe,4),
    mae_30m_pct:mae==null?null:round(mae,4),
    first_plus_0_20_min:firstPlus02==null?null:round(firstPlus02,2),
    first_plus_0_50_min:firstPlus05==null?null:round(firstPlus05,2),
    first_minus_0_20_min:firstMinus02==null?null:round(firstMinus02,2),
    outcome_30m:!completed?'OPEN':
      (firstPlus05!=null && (firstMinus02==null || firstPlus05<firstMinus02))?'PLUS_0_50_BEFORE_MINUS_0_20':
      (firstMinus02!=null && (firstPlus05==null || firstMinus02<firstPlus05))?'MINUS_0_20_BEFORE_PLUS_0_50':
      'NEITHER'
  };
}

async function buildPreMove3mTestOutcome(env:Env, trigger:any){
  const ts=Number(trigger.ts), entry=Number(trigger.price), side=String(trigger.side);
  const now=Date.now(), endTs=ts+3*60_000;
  // Pull enough real market data to resolve a sparse ~60s cadence around T+1/T+2/T+3.
  // T0 itself is explicitly excluded so it can never become a fake 0.0000% checkpoint.
  const rows:any[]=(await env.DB.prepare(`
    SELECT ts,price FROM market_snapshots
    WHERE coin=? AND ts>? AND ts<=?
    ORDER BY ts ASC
  `).bind(String(trigger.coin),ts,Math.min(now,endTs+90_000)).all()).results??[];

  const validRows=rows.filter((r:any)=>Number.isFinite(Number(r.ts)) && Number.isFinite(Number(r.price)) && Number(r.ts)>ts);
  const returns:any={};
  const checkpoint_snapshot_age_sec:any={};
  const CHECKPOINT_TOLERANCE_MS=75_000;
  const MIN_AFTER_TRIGGER_MS=15_000;

  for(const m of [1,2,3]){
    const target=ts+m*60_000;
    if(now<target){ returns[`${m}m`]=null; checkpoint_snapshot_age_sec[`${m}m`]=null; continue; }
    let best:any=null, bestDiff=Infinity;
    for(const r of validRows){
      const rts=Number(r.ts);
      if(rts<ts+MIN_AFTER_TRIGGER_MS) continue;
      const diff=Math.abs(rts-target);
      if(diff<=CHECKPOINT_TOLERANCE_MS && diff<bestDiff){ best=r; bestDiff=diff; }
    }
    const v=best?pmDirectionalReturn(side,entry,Number(best.price)):null;
    returns[`${m}m`]=v==null?null:round(v,4);
    checkpoint_snapshot_age_sec[`${m}m`]=best?round((Number(best.ts)-ts)/1000,1):null;
  }

  // MFE/MAE and barrier order use EVERY real snapshot observed inside T0..T+3m,
  // not only the three checkpoint samples.
  const windowRows=validRows.filter((r:any)=>Number(r.ts)<=endTs);
  let mfe:number|null=null, mae:number|null=null;
  let firstPlus01:number|null=null, firstPlus02:number|null=null, firstPlus03:number|null=null, firstMinus02:number|null=null;
  for(const r of windowRows){
    const v=pmDirectionalReturn(side,entry,Number(r.price));
    if(v==null) continue;
    const mins=(Number(r.ts)-ts)/60_000;
    mfe=mfe==null?v:Math.max(mfe,v);
    mae=mae==null?v:Math.min(mae,v);
    if(firstPlus01==null && v>=0.10) firstPlus01=mins;
    if(firstPlus02==null && v>=0.20) firstPlus02=mins;
    if(firstPlus03==null && v>=0.30) firstPlus03=mins;
    if(firstMinus02==null && v<=-0.20) firstMinus02=mins;
  }

  // Do not call a signal completed merely because wall-clock T+3 elapsed.
  // We require actual market data reaching the end of the 3m window (within 45s).
  const latestWindowTs=windowRows.length?Number(windowRows[windowRows.length-1].ts):null;
  const completed=now>=endTs && latestWindowTs!=null && latestWindowTs>=endTs-45_000;
  const outcome=!completed?'OPEN_DATA_PENDING':
    (firstPlus02!=null && (firstMinus02==null || firstPlus02<firstMinus02))?'PLUS_0_20_FIRST':
    (firstMinus02!=null && (firstPlus02==null || firstMinus02<firstPlus02))?'MINUS_0_20_FIRST':'NEITHER';

  return {
    trigger_id:Number(trigger.id),coin:String(trigger.coin),datetime:trigger.datetime,side,
    pre_move_score:Number(trigger.pre_move_score),fast_score:trigger.fast_score==null?null:Number(trigger.fast_score),
    reference_price:entry,age_minutes:round((now-ts)/60_000,1),completed_3m:completed,
    returns,checkpoint_snapshot_age_sec,
    snapshots_in_3m:windowRows.length,
    latest_snapshot_age_sec:latestWindowTs==null?null:round((latestWindowTs-ts)/1000,1),
    mfe_3m_pct:mfe==null?null:round(mfe,4),mae_3m_pct:mae==null?null:round(mae,4),
    first_plus_0_10_min:firstPlus01==null?null:round(firstPlus01,2),
    first_plus_0_20_min:firstPlus02==null?null:round(firstPlus02,2),
    first_plus_0_30_min:firstPlus03==null?null:round(firstPlus03,2),
    first_minus_0_20_min:firstMinus02==null?null:round(firstMinus02,2),outcome_3m:outcome
  };
}


// ============================================================
// V1.11.42 — LIVE-ISOLATED MOVE+BTC -> PRE-MOVE COMPARISON
//
// CRITICAL SAFETY DESIGN:
// - ZERO comparison writes/updates are executed from scheduled().
// - ZERO comparison awaits are inserted in the LIVE coin pipeline.
// - LIVE entry, lifecycle, 3-minute protection, Progressive and Telegram
//   remain exactly on the known-working V1.11.38 path.
// - /pre-move-test reconstructs/synchronizes the research cohort ON DEMAND
//   from data LIVE already writes:
//     live_ab_execution_audit + pre_move_observations + market_snapshots.
// - Therefore a slow/broken comparison endpoint cannot block a future
//   scheduled lifecycle reconciliation.
// ============================================================

async function ensureMoveBtcPreMoveComparisonTablesV1142(env:Env){
  if(!env.DB) return;

  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS move_btc_premove_confirm_cohort(
    id INTEGER PRIMARY KEY CHECK(id=1),
    started_at INTEGER NOT NULL,
    started_datetime TEXT NOT NULL
  )`).run();
  await env.DB.prepare(`INSERT OR IGNORE INTO move_btc_premove_confirm_cohort(id,started_at,started_datetime)
    VALUES(1,?,?)`).bind(Date.now(),new Date().toISOString()).run();

  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS move_btc_premove_confirm_forward(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_key TEXT NOT NULL UNIQUE,
    coin TEXT NOT NULL,
    move_btc_side TEXT NOT NULL,
    signal_ts INTEGER NOT NULL,
    signal_datetime TEXT NOT NULL,
    reference_price REAL NOT NULL,
    premove_side TEXT,
    premove_compression REAL,
    premove_directional_flow_accel REAL,
    strict_qualified INTEGER NOT NULL DEFAULT 0,
    strict_relation TEXT NOT NULL DEFAULT 'NO_CONFIRMATION',
    relaxed1_qualified INTEGER NOT NULL DEFAULT 0,
    relaxed1_relation TEXT NOT NULL DEFAULT 'NO_CONFIRMATION',
    relaxed2_qualified INTEGER NOT NULL DEFAULT 0,
    relaxed2_relation TEXT NOT NULL DEFAULT 'NO_CONFIRMATION',
    status TEXT NOT NULL DEFAULT 'TRACKING',
    completed_at INTEGER,
    return_1m REAL,
    return_2m REAL,
    return_3m REAL,
    mfe_3m_pct REAL,
    mae_3m_pct REAL,
    first_plus_0_20_min REAL,
    first_minus_0_20_min REAL,
    outcome_3m TEXT,
    tick_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  )`).run();

  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_mbtc_pm_confirm_status_coin
    ON move_btc_premove_confirm_forward(status,coin,signal_ts)`).run();
  await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_mbtc_pm_confirm_ts
    ON move_btc_premove_confirm_forward(signal_ts)`).run();
}

function v1142PreMoveOpinion(row:any, moveSide:string){
  const pmSide=String(row?.premove_side??'');
  const compression=Number(row?.compression_range_pct);
  const rawAccel=Number(row?.order_flow_acceleration);
  const pmDir=pmSide==='SHORT'?-1:1;
  const dirFlowAccel=Number.isFinite(rawAccel)?rawAccel*pmDir:NaN;

  const relation=(qualified:boolean)=>{
    if(!qualified || (pmSide!=='LONG'&&pmSide!=='SHORT')) return 'NO_CONFIRMATION';
    return pmSide===moveSide?'AGREE':'OPPOSITE';
  };

  const strict=Number.isFinite(compression)&&Number.isFinite(dirFlowAccel)&&compression>=0.90&&dirFlowAccel>=10;
  const relaxed1=Number.isFinite(compression)&&Number.isFinite(dirFlowAccel)&&compression>=0.80&&dirFlowAccel>=8;
  const relaxed2=Number.isFinite(compression)&&Number.isFinite(dirFlowAccel)&&compression>=0.70&&dirFlowAccel>=5;

  return {
    premove_side:(pmSide==='LONG'||pmSide==='SHORT')?pmSide:null,
    compression:Number.isFinite(compression)?compression:null,
    directional_flow_accel:Number.isFinite(dirFlowAccel)?round(dirFlowAccel,2):null,
    strict_qualified:strict?1:0,
    strict_relation:relation(strict),
    relaxed1_qualified:relaxed1?1:0,
    relaxed1_relation:relation(relaxed1),
    relaxed2_qualified:relaxed2?1:0,
    relaxed2_relation:relation(relaxed2)
  };
}

function v1142Checkpoint(points:any[], target:number){
  let best:any=null, d=Infinity;
  for(const x of points){
    const a=Number(x.age_sec), dd=Math.abs(a-target);
    if(a>0 && dd<=45 && dd<d){best=x;d=dd;}
  }
  if(best) return Number(best.ret);
  let lo:any=null,hi:any=null;
  for(const x of points){
    const a=Number(x.age_sec);
    if(a<target) lo=x;
    if(a>target){hi=x;break;}
  }
  if(lo&&hi && Number(hi.age_sec)-Number(lo.age_sec)<=150){
    const w=(target-Number(lo.age_sec))/(Number(hi.age_sec)-Number(lo.age_sec));
    return Number(lo.ret)+(Number(hi.ret)-Number(lo.ret))*w;
  }
  return null;
}

async function syncMoveBtcPreMoveComparisonOnDemandV1142(env:Env){
  if(!env.DB) return {synced:false,reason:'D1_NOT_BOUND'};
  await ensureMoveBtcPreMoveComparisonTablesV1142(env);

  const cohort:any=await env.DB.prepare(`SELECT * FROM move_btc_premove_confirm_cohort WHERE id=1`).first();
  const startedAt=Number(cohort?.started_at??0);

  // Source is the LIVE audit that V1.11.38 already writes before execution.
  // No new work is added to scheduled().
  const source:any[]=(await env.DB.prepare(`
    SELECT
      a.observation_id,
      a.detected_at,
      a.datetime AS detected_datetime,
      a.coin,
      a.side AS move_btc_side,
      a.signal_price,
      p.ts AS premove_ts,
      p.datetime AS premove_datetime,
      p.side AS premove_side,
      p.compression_range_pct,
      p.order_flow_acceleration
    FROM live_ab_execution_audit a
    LEFT JOIN pre_move_observations p ON p.id=a.observation_id
    WHERE a.detected_at>=?
    ORDER BY a.detected_at ASC
  `).bind(startedAt).all()).results??[];

  let inserted=0, completedNow=0, insufficientNow=0;
  const now=Date.now();

  for(const x of source){
    const obsId=Number(x.observation_id);
    const coin=String(x.coin??'');
    const moveSide=String(x.move_btc_side??'');
    const signalTs=Number(x.premove_ts??x.detected_at);
    const refPrice=Number(x.signal_price);
    if(!Number.isFinite(obsId)||!coin||(moveSide!=='LONG'&&moveSide!=='SHORT')
      ||!Number.isFinite(signalTs)||!Number.isFinite(refPrice)||refPrice<=0) continue;

    const opinion=v1142PreMoveOpinion(x,moveSide);
    const sourceKey=`MOVE_BTC_CONFIRM:${obsId}`;

    const ins:any=await env.DB.prepare(`INSERT OR IGNORE INTO move_btc_premove_confirm_forward(
      source_key,coin,move_btc_side,signal_ts,signal_datetime,reference_price,
      premove_side,premove_compression,premove_directional_flow_accel,
      strict_qualified,strict_relation,
      relaxed1_qualified,relaxed1_relation,
      relaxed2_qualified,relaxed2_relation,status
    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'TRACKING')`).bind(
      sourceKey,coin,moveSide,signalTs,new Date(signalTs).toISOString(),refPrice,
      opinion.premove_side,opinion.compression,opinion.directional_flow_accel,
      opinion.strict_qualified,opinion.strict_relation,
      opinion.relaxed1_qualified,opinion.relaxed1_relation,
      opinion.relaxed2_qualified,opinion.relaxed2_relation
    ).run();
    if(Number(ins?.meta?.changes??0)>0) inserted++;

    const row:any=await env.DB.prepare(`SELECT * FROM move_btc_premove_confirm_forward WHERE source_key=? LIMIT 1`)
      .bind(sourceKey).first();
    if(!row || String(row.status)==='COMPLETED' || String(row.status)==='INSUFFICIENT_DATA') continue;
    if(now-signalTs<180000) continue;

    // Research outcome is reconstructed from already-stored market snapshots.
    // No future data is used for the PRE-MOVE opinion; future snapshots are used
    // only to score the subsequent 1m/2m/3m outcome.
    const snaps:any[]=(await env.DB.prepare(`
      SELECT ts,price FROM market_snapshots
      WHERE coin=? AND ts>? AND ts<=?
      ORDER BY ts ASC
    `).bind(coin,signalTs,signalTs+10*60_000).all()).results??[];

    const points:any[]=[{age_sec:0,price:refPrice,ret:0}];
    for(const q of snaps){
      const ts=Number(q.ts), px=Number(q.price);
      if(!Number.isFinite(ts)||!Number.isFinite(px)||px<=0) continue;
      const age=(ts-signalTs)/1000;
      if(age<=0||age>600) continue;
      const ret=moveSide==='LONG'
        ? 100*(px-refPrice)/refPrice
        : 100*(refPrice-px)/refPrice;
      points.push({age_sec:age,price:px,ret});
    }

    const hasPost3=points.some((q:any)=>Number(q.age_sec)>=180);
    if(!hasPost3){
      if(now-signalTs>10*60_000){
        await env.DB.prepare(`UPDATE move_btc_premove_confirm_forward
          SET status='INSUFFICIENT_DATA',completed_at=?,tick_count=? WHERE id=?`)
          .bind(now,points.length,Number(row.id)).run();
        insufficientNow++;
      }
      continue;
    }

    const in3=points.filter((q:any)=>Number(q.age_sec)<=225);
    let mfe:number|null=null,mae:number|null=null,p02:number|null=null,m02:number|null=null;
    for(const q of in3){
      const v=Number(q.ret), mins=Number(q.age_sec)/60;
      if(!Number.isFinite(v)) continue;
      mfe=mfe==null?v:Math.max(mfe,v);
      mae=mae==null?v:Math.min(mae,v);
      if(p02==null&&v>=0.20) p02=mins;
      if(m02==null&&v<=-0.20) m02=mins;
    }
    const outcome=(p02!=null&&(m02==null||p02<m02))
      ?'PLUS_0_20_FIRST'
      :(m02!=null&&(p02==null||m02<p02))
        ?'MINUS_0_20_FIRST'
        :'NEITHER';

    await env.DB.prepare(`UPDATE move_btc_premove_confirm_forward SET
      status='COMPLETED',completed_at=?,
      return_1m=?,return_2m=?,return_3m=?,
      mfe_3m_pct=?,mae_3m_pct=?,
      first_plus_0_20_min=?,first_minus_0_20_min=?,
      outcome_3m=?,tick_count=?
      WHERE id=?`).bind(
        now,
        v1142Checkpoint(points,60),
        v1142Checkpoint(points,120),
        v1142Checkpoint(points,180),
        mfe,mae,
        p02==null?null:round(p02,2),
        m02==null?null:round(m02,2),
        outcome,points.length,Number(row.id)
      ).run();
    completedNow++;
  }

  return {synced:true,source_rows:source.length,inserted,completed_now:completedNow,insufficient_now:insufficientNow};
}


async function btc1mRetestExistingPreMoveCohortV1147(env:Env, rows:any[]){
  const tested:any[]=[];

  for(const x of rows){
    const signalTs=Number(x.signal_ts);
    const coin=String(x.coin??'');
    const refPrice=Number(x.reference_price);
    if(!Number.isFinite(signalTs)||!coin||!Number.isFinite(refPrice)||refPrice<=0) continue;

    const btc:any=await btc1mDirectionForLive(env,signalTs);

    const item:any={
      source_key:x.source_key,
      coin,
      signal_ts:signalTs,
      signal_datetime:x.signal_datetime,
      old_move_btc_side:x.move_btc_side,
      btc1m_qualified:btc?.eligible===true,
      btc1m_side:btc?.eligible===true?btc.side:null,
      btc1m_setup:btc?.eligible===true?btc.setup:null,
      btc_direction:btc?.btc_direction??null,
      btc_1m_move_pct:btc?.btc_1m_move_pct??null,
      btc_1m_abs_move_pct:btc?.btc_1m_abs_move_pct??null,
      btc_age_sec:btc?.age_sec??null,
      btc_gap_sec:btc?.gap_sec??null,
      btc_range:btc?.range??null,
      btc_reason:btc?.reason??'UNKNOWN',
      outcome_30m:null,
      first_plus_0_25_min:null,
      first_minus_0_20_min:null,
      mfe_30m_pct:null,
      mae_30m_pct:null
    };

    if(btc?.eligible===true){
      const side=String(btc.side);
      const snaps:any[]=(await env.DB.prepare(`
        SELECT ts,price FROM market_snapshots
        WHERE coin=? AND ts>? AND ts<=?
        ORDER BY ts ASC
      `).bind(coin,signalTs,signalTs+30*60_000).all()).results??[];

      let p25:number|null=null,m20:number|null=null,mfe:number|null=0,mae:number|null=0;
      for(const q of snaps){
        const ts=Number(q.ts), px=Number(q.price);
        if(!Number.isFinite(ts)||!Number.isFinite(px)||px<=0) continue;
        const ret=side==='LONG'
          ?100*(px-refPrice)/refPrice
          :100*(refPrice-px)/refPrice;
        const mins=(ts-signalTs)/60000;
        mfe=mfe==null?ret:Math.max(mfe,ret);
        mae=mae==null?ret:Math.min(mae,ret);
        if(p25==null&&ret>=0.25)p25=mins;
        if(m20==null&&ret<=-0.20)m20=mins;
      }

      item.first_plus_0_25_min=p25==null?null:round(p25,2);
      item.first_minus_0_20_min=m20==null?null:round(m20,2);
      item.mfe_30m_pct=mfe==null?null:round(mfe,4);
      item.mae_30m_pct=mae==null?null:round(mae,4);
      item.outcome_30m=
        p25!=null&&(m20==null||p25<m20)?'PLUS_0_25_FIRST':
        m20!=null&&(p25==null||m20<p25)?'MINUS_0_20_FIRST':'NEITHER';
    }

    tested.push(item);
  }

  const q=tested.filter(x=>x.btc1m_qualified);
  const summarize=(arr:any[])=>{
    const plus=arr.filter(x=>x.outcome_30m==='PLUS_0_25_FIRST').length;
    const minus=arr.filter(x=>x.outcome_30m==='MINUS_0_20_FIRST').length;
    const neither=arr.filter(x=>x.outcome_30m==='NEITHER').length;
    const resolved=plus+minus;
    return {
      signals:arr.length,
      plus_0_25_first:plus,
      minus_0_20_first:minus,
      neither,
      resolved,
      resolved_win_rate_pct:resolved?round(plus/resolved*100,2):null
    };
  };

  const reasonCounts:any={};
  for(const x of tested) reasonCounts[x.btc_reason]=(reasonCounts[x.btc_reason]??0)+1;

  return {
    methodology:{
      source:"EXISTING /pre-move-test COHORT",
      source_signals:tested.length,
      btc_definition:"latest 2 BTC snapshots already available at signal_ts; latest age <=120s; gap 45-90s",
      long:"BTC DOWN abs >=0.18% and <0.35% -> ALT LONG",
      short:"BTC UP abs >=0.14% and <0.19% -> ALT SHORT",
      outcome:"ALT +0.25% first vs -0.20% first within 30m",
      note:"Old MOVE+BTC side and old STRICT/RELAXED confirmation are ignored for this retest."
    },
    source_signals:tested.length,
    qualified:q.length,
    rejected:tested.length-q.length,
    qualification_rate_pct:tested.length?round(q.length/tested.length*100,2):null,
    overall:summarize(q),
    long:summarize(q.filter(x=>x.btc1m_side==='LONG')),
    short:summarize(q.filter(x=>x.btc1m_side==='SHORT')),
    by_reason:Object.entries(reasonCounts).map(([reason,n])=>({reason,n})),
    signals:tested
  };
}

async function getPreMoveNext100Test(env:Env){
  if(!env.DB) return {success:false,error:'D1_NOT_BOUND'};

  // IMPORTANT: this is request-time research only.
  // It is never called by scheduled(), entry, lifecycle, 3m protection or Progressive.
  let sync:any=null;
  try{ sync=await syncMoveBtcPreMoveComparisonOnDemandV1142(env); }
  catch(error:any){
    sync={synced:false,error:error?.message??String(error)};
  }

  await ensureMoveBtcPreMoveComparisonTablesV1142(env);
  const cohort:any=await env.DB.prepare(`SELECT * FROM move_btc_premove_confirm_cohort WHERE id=1`).first();
  const rows:any[]=(await env.DB.prepare(`SELECT * FROM move_btc_premove_confirm_forward
    WHERE signal_ts>=? ORDER BY signal_ts ASC`)
    .bind(Number(cohort?.started_at??0)).all()).results??[];

  const completed=rows.filter((x:any)=>x.status==='COMPLETED');

  // V1.11.47: apply the CURRENT BTC1M directional LIVE formula to this exact
  // existing cohort (46 rows at the time the user requested the retest).
  // Research-only; no LIVE execution path is changed.
  const btc1mDirectionalRetest=await btc1mRetestExistingPreMoveCohortV1147(env,rows);

  const avg=(a:number[])=>a.length?round(a.reduce((sum,v)=>sum+v,0)/a.length,4):null;

  const group=(relationField:string, relation:string)=>{
    const all=rows.filter((x:any)=>String(x[relationField])===relation);
    const done=all.filter((x:any)=>x.status==='COMPLETED');
    const plus=done.filter((x:any)=>x.outcome_3m==='PLUS_0_20_FIRST').length;
    const minus=done.filter((x:any)=>x.outcome_3m==='MINUS_0_20_FIRST').length;
    const neither=done.filter((x:any)=>x.outcome_3m==='NEITHER').length;
    const vals=(k:string)=>done.map((x:any)=>Number(x[k])).filter(Number.isFinite);
    return {
      signals:all.length,
      completed:done.length,
      tracking:all.filter((x:any)=>x.status==='TRACKING').length,
      plus_0_20_first:plus,
      minus_0_20_first:minus,
      neither,
      success_rate_pct:done.length?round(plus/done.length*100,2):null,
      avg_return_1m_pct:avg(vals('return_1m')),
      avg_return_2m_pct:avg(vals('return_2m')),
      avg_return_3m_pct:avg(vals('return_3m'))
    };
  };

  const tier=(name:string, comp:number, accel:number, field:string)=>({
    rule:`Compression >= ${comp.toFixed(2)} AND Directional Flow Acceleration >= ${accel}`,
    research_only:true,
    AGREE:group(field,'AGREE'),
    OPPOSITE:group(field,'OPPOSITE'),
    NO_CONFIRMATION:group(field,'NO_CONFIRMATION')
  });

  const recent=rows.slice(-100).reverse().map((x:any)=>({
    coin:x.coin,
    signal_datetime:x.signal_datetime,
    MOVE_BTC:x.move_btc_side,
    PRE_MOVE:x.premove_side,
    compression:x.premove_compression==null?null:Number(x.premove_compression),
    directional_flow_acceleration:x.premove_directional_flow_accel==null?null:Number(x.premove_directional_flow_accel),
    STRICT:x.strict_relation,
    RELAXED_1:x.relaxed1_relation,
    RELAXED_2:x.relaxed2_relation,
    status:x.status,
    outcome_3m:x.outcome_3m??null,
    return_1m_pct:x.return_1m==null?null:Number(x.return_1m),
    return_2m_pct:x.return_2m==null?null:Number(x.return_2m),
    return_3m_pct:x.return_3m==null?null:Number(x.return_3m)
  }));

  return {
    success:true,
    worker:'cryptobot',
    version:VERSION,
    mode:'MOVE_BTC_INITIATOR__PRE_MOVE_CONFIRMATION_ON_DEMAND',
    live_strategy_changed:false,
    live_safety:'EXACT V1.11.38 scheduled/LIVE path preserved. Comparison is synchronized only when /pre-move-test is opened.',
    explanation:'MOVE+BTC candidates are read from the existing LIVE audit. PRE-MOVE opinion is reconstructed from the exact linked pre_move_observation. Future market_snapshots are used only to score 1m/2m/3m outcomes.',
    research_sync:sync,
    cohort:{
      started_at:cohort?.started_at??null,
      started_datetime:cohort?.started_datetime??null,
      move_btc_signals:rows.length,
      completed:completed.length,
      tracking:rows.filter((x:any)=>x.status==='TRACKING').length,
      insufficient_data:rows.filter((x:any)=>x.status==='INSUFFICIENT_DATA').length
    },
    btc1m_directional_retest:btc1mDirectionalRetest,
    confirmation_levels:{
      STRICT:tier('STRICT',0.90,10,'strict_relation'),
      RELAXED_1:tier('RELAXED_1',0.80,8,'relaxed1_relation'),
      RELAXED_2:tier('RELAXED_2',0.70,5,'relaxed2_relation')
    },
    recent_signals:recent
  };
}

async function getPreMoveStatus(env:Env, requestUrl?:URL){

  if(!env.DB) return {success:false,error:'D1_NOT_BOUND'};
  await ensurePreMoveTables(env);
  // Display limit only. D1 collection is NEVER limited by this query parameter.
  const rawLimit=Number(requestUrl?.searchParams.get('limit')??10);
  const displayLimit=Math.max(1,Math.min(Number.isFinite(rawLimit)?Math.floor(rawLimit):10,50));
  const summary:any=(await env.DB.prepare(`SELECT state,COUNT(*) n,ROUND(AVG(pre_move_score),2) avg_score,ROUND(AVG(captured_before_fast_pct),4) avg_captured_before_fast_pct FROM pre_move_observations GROUP BY state ORDER BY n DESC`).all()).results??[];
  const triggers:any=(await env.DB.prepare(`
    SELECT p.id,p.ts,p.coin,p.datetime,p.side,p.state,p.pre_move_score,p.price,p.fast_score,
           p.move_1m_pct,p.move_3m_pct,p.order_flow_velocity,p.order_flow_acceleration,
           p.oi_acceleration_pct,p.compression_range_pct,p.late_move_guard,p.captured_before_fast_pct,
           a.crossing_id AS compared_fast65_crossing_id,
           a.fast65_side AS compared_fast65_side,
           a.fast65_score AS compared_fast65_score,
           a.fast65_price AS compared_fast65_price,
           a.lead_seconds AS lead_seconds_to_fast65,
           a.direction_match AS fast65_direction_match,
           a.move_pre_to_fast_pct,
           a.comparison_status AS fast65_comparison
    FROM pre_move_observations p
    LEFT JOIN pre_move_fast65_audits a ON a.pre_move_observation_id=p.id
    WHERE p.state IN ('TRIGGERED','ARMED','LATE_BLOCKED')
    ORDER BY p.ts DESC LIMIT ?
  `).bind(displayLimit).all()).results??[];
  const fast65ComparisonBase:any[]=(await env.DB.prepare(`
    SELECT crossing_id,episode_id,coin,fast65_ts,fast65_datetime,fast65_side,fast65_score,fast65_price,
           pre_move_found,pre_move_datetime,pre_move_side,pre_move_score,pre_move_price,
           lead_seconds,direction_match,move_pre_to_fast_pct,captured_before_fast_pct,comparison_status
    FROM pre_move_fast65_audits ORDER BY fast65_ts DESC LIMIT ?
  `).bind(displayLimit).all()).results??[];

  // V1.11.9: preserve the COMPLETE PRE-MOVE path for every audited FAST>=65 crossing.
  // This is intentionally broader than the headline comparison, which still requires
  // a valid TRIGGERED observation. The trajectory shows IDLE/BUILDING/ARMED/TRIGGERED/
  // LATE_BLOCKED so we can see WHY an early trigger was missed.
  const fast65Comparison:any[]=[];
  for(const a of fast65ComparisonBase){
    const t0=Number(a.fast65_ts);
    const start=t0-5*60_000;
    const path:any[]=(await env.DB.prepare(`
      SELECT id,ts,datetime,side,state,pre_move_score,price,fast_score,
             move_1m_pct,move_3m_pct,order_flow_velocity,order_flow_acceleration,
             obi_shift_score,oi_velocity_pct,oi_acceleration_pct,
             compression_range_pct,late_move_guard,trigger_reason
      FROM pre_move_observations
      WHERE coin=? AND ts>=? AND ts<=?
      ORDER BY ts ASC
    `).bind(String(a.coin),start,t0).all()).results??[];

    const trajectory=path.map((p:any)=>({
      seconds_before_fast65: round((t0-Number(p.ts))/1000,1),
      datetime:p.datetime,
      side:p.side,
      state:p.state,
      pre_move_score:p.pre_move_score,
      price:p.price,
      fast_score:p.fast_score,
      move_1m_pct:p.move_1m_pct,
      move_3m_pct:p.move_3m_pct,
      order_flow_velocity:p.order_flow_velocity,
      order_flow_acceleration:p.order_flow_acceleration,
      obi_shift_score:p.obi_shift_score,
      oi_velocity_pct:p.oi_velocity_pct,
      oi_acceleration_pct:p.oi_acceleration_pct,
      compression_range_pct:p.compression_range_pct,
      late_move_guard:p.late_move_guard,
      trigger_reason:p.trigger_reason
    }));

    const sameDir=trajectory.filter((p:any)=>String(p.side)===String(a.fast65_side));
    const maxSame=sameDir.length?sameDir.reduce((best:any,p:any)=>Number(p.pre_move_score)>Number(best.pre_move_score)?p:best,sameDir[0]):null;
    const firstBuilding=sameDir.find((p:any)=>p.state==='BUILDING')??null;
    const firstArmed=sameDir.find((p:any)=>p.state==='ARMED')??null;
    const firstTriggered=sameDir.find((p:any)=>p.state==='TRIGGERED')??null;
    const firstLateBlocked=sameDir.find((p:any)=>p.state==='LATE_BLOCKED')??null;

    fast65Comparison.push({
      ...a,
      trajectory_summary:{
        observations:trajectory.length,
        same_direction_observations:sameDir.length,
        max_same_direction_pre_move_score:maxSame?.pre_move_score??null,
        max_same_direction_state:maxSame?.state??null,
        first_building_seconds_before_fast65:firstBuilding?.seconds_before_fast65??null,
        first_armed_seconds_before_fast65:firstArmed?.seconds_before_fast65??null,
        first_triggered_seconds_before_fast65:firstTriggered?.seconds_before_fast65??null,
        first_late_blocked_seconds_before_fast65:firstLateBlocked?.seconds_before_fast65??null
      },
      trajectory_5m:trajectory
    });
  }

  const outcomeTriggers:any[]=(await env.DB.prepare(`
    SELECT id,ts,coin,datetime,side,pre_move_score,price,fast_score
    FROM pre_move_observations
    WHERE state='TRIGGERED'
    ORDER BY ts DESC LIMIT ?
  `).bind(displayLimit).all()).results??[];
  const forwardOutcomes:any[]=[];
  for(const t of outcomeTriggers) forwardOutcomes.push(await buildPreMoveForwardOutcome(env,t));

  const completedOutcomes=forwardOutcomes.filter((x:any)=>x.completed_30m);
  const outcomeSummary={
    shown:forwardOutcomes.length,
    completed_30m:completedOutcomes.length,
    plus_0_50_before_minus_0_20:completedOutcomes.filter((x:any)=>x.outcome_30m==='PLUS_0_50_BEFORE_MINUS_0_20').length,
    minus_0_20_before_plus_0_50:completedOutcomes.filter((x:any)=>x.outcome_30m==='MINUS_0_20_BEFORE_PLUS_0_50').length,
    neither:completedOutcomes.filter((x:any)=>x.outcome_30m==='NEITHER').length,
    avg_mfe_30m_pct:completedOutcomes.length?round(completedOutcomes.reduce((a:number,x:any)=>a+Number(x.mfe_30m_pct??0),0)/completedOutcomes.length,4):null,
    avg_mae_30m_pct:completedOutcomes.length?round(completedOutcomes.reduce((a:number,x:any)=>a+Number(x.mae_30m_pct??0),0)/completedOutcomes.length,4):null
  };

  const comparisonSummary:any=await env.DB.prepare(`
    SELECT COUNT(*) fast65_crossings_audited,
      SUM(CASE WHEN pre_move_found=1 THEN 1 ELSE 0 END) pre_move_found,
      SUM(CASE WHEN direction_match=1 THEN 1 ELSE 0 END) same_direction,
      SUM(CASE WHEN comparison_status='PREDICTED_BEFORE_FAST65' THEN 1 ELSE 0 END) predicted_before_fast65,
      ROUND(AVG(CASE WHEN direction_match=1 THEN lead_seconds END),1) avg_lead_seconds,
      ROUND(AVG(CASE WHEN direction_match=1 THEN move_pre_to_fast_pct END),4) avg_move_captured_before_fast_pct
    FROM pre_move_fast65_audits
  `).first();
  return {success:true,worker:'cryptobot',version:VERSION,mode:'PRE_MOVE_SHADOW_PLUS_FAST65_AUDIT_TRAJECTORY_FORWARD_OUTCOME',live_strategy_changed:false,
    collection_continues:true,display_limit:displayLimit,forward_outcome_window_minutes:30,comparison_window_minutes:5,
    comparison_rule:'headline audit uses PRE-MOVE TRIGGERED from T-5m through T0; trajectory_5m additionally preserves ALL PRE-MOVE states in that window; never use data after crossing',
    weights:{order_flow_acceleration:0.30,obi_shift:0.20,oi_acceleration:0.20,price_compression:0.15,early_price_acceleration:0.15},
    guards:{max_1m_move_pct:PREMOVE.MAX_1M_MOVE_PCT,max_3m_move_pct:PREMOVE.MAX_3M_MOVE_PCT},
    states:['IDLE','BUILDING','ARMED','TRIGGERED','LATE_BLOCKED'],summary,comparison_summary:comparisonSummary??{},outcome_summary:outcomeSummary,forward_outcomes:forwardOutcomes,fast65_comparison:fast65Comparison,triggers};
}

async function getPreMoveFast65Comparison(env:Env, requestUrl?:URL){
  if(!env.DB) return {success:false,error:'D1_NOT_BOUND'};
  await ensurePreMoveTables(env);
  const rawLimit=Number(requestUrl?.searchParams.get('limit')??50);
  const displayLimit=Math.max(1,Math.min(Number.isFinite(rawLimit)?Math.floor(rawLimit):50,100));

  const base:any[]=(await env.DB.prepare(`
    SELECT crossing_id,episode_id,coin,fast65_ts,fast65_datetime,fast65_side,fast65_score,fast65_price,
           pre_move_found,pre_move_datetime,pre_move_side,pre_move_score,pre_move_price,
           lead_seconds,direction_match,move_pre_to_fast_pct,captured_before_fast_pct,comparison_status
    FROM pre_move_fast65_audits
    WHERE fast65_score>=65
    ORDER BY fast65_ts DESC LIMIT ?
  `).bind(displayLimit).all()).results??[];

  const signals:any[]=[];
  for(const a of base){
    const t0=Number(a.fast65_ts), start=t0-5*60_000;
    const path:any[]=(await env.DB.prepare(`
      SELECT ts,datetime,side,state,pre_move_score,price,fast_score,
             move_1m_pct,move_3m_pct,order_flow_velocity,order_flow_acceleration,
             obi_shift_score,oi_velocity_pct,oi_acceleration_pct,
             compression_range_pct,late_move_guard,trigger_reason
      FROM pre_move_observations
      WHERE coin=? AND ts>=? AND ts<=?
      ORDER BY ts ASC
    `).bind(String(a.coin),start,t0).all()).results??[];

    const trajectory=path.map((x:any)=>({
      seconds_before_fast65:round((t0-Number(x.ts))/1000,1),datetime:x.datetime,
      side:x.side,state:x.state,pre_move_score:x.pre_move_score,price:x.price,fast_score:x.fast_score,
      move_1m_pct:x.move_1m_pct,move_3m_pct:x.move_3m_pct,
      order_flow_velocity:x.order_flow_velocity,order_flow_acceleration:x.order_flow_acceleration,
      obi_shift_score:x.obi_shift_score,oi_velocity_pct:x.oi_velocity_pct,
      oi_acceleration_pct:x.oi_acceleration_pct,compression_range_pct:x.compression_range_pct,
      late_move_guard:x.late_move_guard,trigger_reason:x.trigger_reason
    }));
    const same=trajectory.filter((x:any)=>String(x.side)===String(a.fast65_side));
    const maxSame=same.length?same.reduce((b:any,x:any)=>Number(x.pre_move_score)>Number(b.pre_move_score)?x:b,same[0]):null;
    const first=(state:string)=>same.find((x:any)=>x.state===state)??null;

    signals.push({...a,trajectory_summary:{
      observations:trajectory.length,same_direction_observations:same.length,
      max_same_direction_pre_move_score:maxSame?.pre_move_score??null,
      max_same_direction_state:maxSame?.state??null,
      first_building_seconds_before_fast65:first('BUILDING')?.seconds_before_fast65??null,
      first_armed_seconds_before_fast65:first('ARMED')?.seconds_before_fast65??null,
      first_triggered_seconds_before_fast65:first('TRIGGERED')?.seconds_before_fast65??null,
      first_late_blocked_seconds_before_fast65:first('LATE_BLOCKED')?.seconds_before_fast65??null
    },trajectory_5m:trajectory});
  }

  const summary:any=await env.DB.prepare(`
    SELECT COUNT(*) fast65_crossings_audited,
      SUM(CASE WHEN pre_move_found=1 THEN 1 ELSE 0 END) pre_move_found,
      SUM(CASE WHEN direction_match=1 THEN 1 ELSE 0 END) same_direction,
      SUM(CASE WHEN comparison_status='PREDICTED_BEFORE_FAST65' THEN 1 ELSE 0 END) predicted_before_fast65,
      SUM(CASE WHEN comparison_status='SAME_MOMENT_AS_FAST65' THEN 1 ELSE 0 END) same_moment_as_fast65,
      SUM(CASE WHEN comparison_status='PREMOVE_DIRECTION_MISMATCH' THEN 1 ELSE 0 END) direction_mismatch,
      SUM(CASE WHEN comparison_status='NO_PREMOVE_TRIGGER_5M' THEN 1 ELSE 0 END) no_premove_trigger_5m,
      ROUND(AVG(CASE WHEN direction_match=1 THEN lead_seconds END),1) avg_lead_seconds,
      ROUND(AVG(CASE WHEN direction_match=1 THEN move_pre_to_fast_pct END),4) avg_move_captured_before_fast_pct
    FROM pre_move_fast65_audits WHERE fast65_score>=65
  `).first();

  const total=Number(summary?.fast65_crossings_audited??0);
  return {success:true,worker:'cryptobot',version:VERSION,mode:'FAST65_PREMOVE_COMPARISON_ONLY',
    live_strategy_changed:false,collection_continues:true,filter:'FAST SCORE >=65 ONLY',
    lookback_minutes:5,target_sample:50,display_limit:displayLimit,returned:signals.length,
    progress_to_50:`${Math.min(total,50)}/50`,summary:summary??{},signals};
}

            // ============================================================
            // V1.5 PAPER TRADING ENGINE
            // SIMULATION ONLY — NO ORDERS / NO WALLET / NO REAL MONEY
            // ============================================================

            const PAPER_ENTRY_SCORE = 65;
            const PAPER_OBSERVATION_MIN_SCORE = 50;
            const PAPER_MIN_SCORE_GAP = 20;
            const PAPER_TP_PCT = 0.35;
            const PAPER_SL_PCT = 0.25;
            const PAPER_MAX_HOLD_MINUTES = 30;
            const PAPER_FEE_RATE_PER_SIDE = 0.00035;
            const PAPER_NOTIONAL_USD = 100;

            async function ensurePaperTables(env: Env): Promise<void> {
              if (!env.DB) return;

              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS paper_trades (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  status TEXT NOT NULL DEFAULT 'OPEN',
                  entry_ts INTEGER NOT NULL,
                  entry_datetime TEXT NOT NULL,
                  entry_price REAL NOT NULL,
                  entry_score REAL NOT NULL,
                  entry_market_status TEXT,
                  chart_signed REAL,
                  order_flow_raw_signed REAL,
                  order_flow_persistent_signed REAL,
                  oi_change_signed REAL,
                  funding_premium_signed REAL,
                  history_mode TEXT,
                  news_signed REAL,
                  final_signed REAL,
                  tp_price REAL NOT NULL,
                  sl_price REAL NOT NULL,
                  max_hold_minutes INTEGER NOT NULL,
                  exit_ts INTEGER,
                  exit_datetime TEXT,
                  exit_price REAL,
                  exit_reason TEXT,
                  gross_return_pct REAL,
                  fee_pct REAL,
                  net_return_pct REAL,
                  pnl_usd REAL,
                  mfe_pct REAL NOT NULL DEFAULT 0,
                  mae_pct REAL NOT NULL DEFAULT 0,
                  max_price REAL,
                  min_price REAL,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_paper_trades_status_coin
                ON paper_trades (status, coin, entry_ts DESC)
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_paper_trades_entry_ts
                ON paper_trades (entry_ts DESC)
              `).run();

              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS paper_signal_observations (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  coin TEXT NOT NULL,
                  ts INTEGER NOT NULL,
                  datetime TEXT NOT NULL,
                  price REAL NOT NULL,
                  side TEXT NOT NULL,
                  score REAL NOT NULL,
                  score_bucket TEXT NOT NULL,
                  qualifies_entry INTEGER NOT NULL DEFAULT 0,
                  market_signed REAL,
                  news_signed REAL,
                  final_signed REAL,
                  chart_signed REAL,
                  order_flow_persistent_signed REAL,
                  oi_change_signed REAL,
                  funding_premium_signed REAL,
                  history_mode TEXT,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  UNIQUE(coin, ts)
                )
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_paper_obs_coin_ts
                ON paper_signal_observations (coin, ts DESC)
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_paper_obs_bucket
                ON paper_signal_observations (score_bucket, side, ts DESC)
              `).run();

              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS signal_episodes (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  status TEXT NOT NULL DEFAULT 'ACTIVE',
                  start_ts INTEGER NOT NULL,
                  start_datetime TEXT NOT NULL,
                  start_price REAL NOT NULL,
                  start_score REAL NOT NULL,
                  start_bucket TEXT NOT NULL,
                  peak_score REAL NOT NULL,
                  peak_ts INTEGER NOT NULL,
                  peak_price REAL NOT NULL,
                  qualifies_entry INTEGER NOT NULL DEFAULT 0,
                  market_signed REAL,
                  news_signed REAL,
                  final_signed REAL,
                  chart_signed REAL,
                  order_flow_persistent_signed REAL,
                  oi_change_signed REAL,
                  funding_premium_signed REAL,
                  history_mode TEXT,
                  end_ts INTEGER,
                  end_datetime TEXT,
                  end_price REAL,
                  end_reason TEXT,
                  signal_lifetime_minutes REAL,
                  lifetime_return_pct REAL,
                  lifetime_mfe_pct REAL,
                  lifetime_mae_pct REAL,
                  lifetime_tp_hit INTEGER NOT NULL DEFAULT 0,
                  lifetime_sl_hit INTEGER NOT NULL DEFAULT 0,
                  lifetime_first_barrier TEXT,
                  lifetime_first_barrier_ts INTEGER,
                  return_1m_pct REAL,
                  return_5m_pct REAL,
                  return_15m_pct REAL,
                  return_30m_pct REAL,
                  mfe_pct REAL,
                  mae_pct REAL,
                  tp_hit INTEGER NOT NULL DEFAULT 0,
                  sl_hit INTEGER NOT NULL DEFAULT 0,
                  first_barrier TEXT,
                  first_barrier_ts INTEGER,
                  outcome_complete INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_signal_episodes_coin_status
                ON signal_episodes (coin, status, start_ts DESC)
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_signal_episodes_start
                ON signal_episodes (start_ts DESC)
              `).run();

              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS signal_65_crossings (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  episode_id INTEGER NOT NULL UNIQUE,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  crossing_ts INTEGER NOT NULL,
                  crossing_datetime TEXT NOT NULL,
                  crossing_price REAL NOT NULL,
                  crossing_score REAL NOT NULL,
                  market_signed REAL, news_signed REAL, final_signed REAL,
                  chart_signed REAL, order_flow_persistent_signed REAL,
                  oi_change_signed REAL, funding_premium_signed REAL, history_mode TEXT,
                  return_1m_pct REAL, return_5m_pct REAL, return_15m_pct REAL, return_30m_pct REAL,
                  mfe_pct REAL, mae_pct REAL,
                  tp_hit INTEGER NOT NULL DEFAULT 0, sl_hit INTEGER NOT NULL DEFAULT 0,
                  first_barrier TEXT, first_barrier_ts INTEGER,
                  outcome_complete INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_cross65_coin_ts
                ON signal_65_crossings (coin, crossing_ts DESC)
              `).run();

              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS signal_60_64_crossings (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  episode_id INTEGER NOT NULL UNIQUE,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  crossing_ts INTEGER NOT NULL,
                  crossing_datetime TEXT NOT NULL,
                  crossing_price REAL NOT NULL,
                  crossing_score REAL NOT NULL,
                  return_1m_pct REAL, return_5m_pct REAL, return_15m_pct REAL, return_30m_pct REAL,
                  mfe_pct REAL, mae_pct REAL,
                  outcome_complete INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
              `).run();

              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_cross60_64_coin_ts
                ON signal_60_64_crossings (coin, crossing_ts DESC)
              `).run();

              // V1.9.29 — research-only snapshot captured at the FIRST cohort crossing.
              // These fields never block or modify a live execution.
              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS crossing_diagnostics (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  cohort TEXT NOT NULL,
                  crossing_id INTEGER NOT NULL,
                  episode_id INTEGER,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  crossing_ts INTEGER NOT NULL,
                  score REAL NOT NULL,
                  chart_signed REAL,
                  chart_gap REAL,
                  order_flow_signed REAL,
                  oi_signed REAL,
                  funding_signed REAL,
                  news_signed REAL,
                  market_signed REAL,
                  spread_pct REAL,
                  normal_range_1m_pct REAL,
                  normal_range_5m_pct REAL,
                  trend_15m TEXT,
                  trend_1h TEXT,
                  htf_15m_alignment TEXT,
                  htf_1h_alignment TEXT,
                  news_mode TEXT,
                  snapshot_json TEXT,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  UNIQUE(cohort, crossing_id)
                )
              `).run();
              await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_crossdiag_coin_ts ON crossing_diagnostics (coin, crossing_ts DESC)`).run();
            }

            function scoreBucket(score: number): string {
              if (score >= 80) return "80+";
              if (score >= 75) return "75-79";
              if (score >= 70) return "70-74";
              if (score >= 65) return "65-69";
              if (score >= 60) return "60-64";
              if (score >= 55) return "55-59";
              if (score >= 50) return "50-54";
              return "<50";
            }

            async function recordPaperObservation(
              env: Env,
              signal: any,
              finalSignal: any
            ): Promise<any> {
              await ensurePaperTables(env);

              const finalSigned = Number(
                finalSignal?.final?.signed_score ??
                signal.market?.signed_score ??
                0
              );
              const score = Math.abs(finalSigned);

              if (score < PAPER_OBSERVATION_MIN_SCORE) {
                return {
                  recorded: false,
                  reason: "BELOW_OBSERVATION_THRESHOLD",
                  score: round(score),
                };
              }

              const side = finalSigned >= 0 ? "LONG" : "SHORT";
              const ts = Date.now();

              await env.DB.prepare(`
                INSERT OR IGNORE INTO paper_signal_observations (
                  coin, ts, datetime, price,
                  side, score, score_bucket, qualifies_entry,
                  market_signed, news_signed, final_signed,
                  chart_signed, order_flow_persistent_signed,
                  oi_change_signed, funding_premium_signed,
                  history_mode
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
              `).bind(
                signal.coin,
                ts,
                new Date(ts).toISOString(),
                Number(signal.price),
                side,
                score,
                scoreBucket(score),
                score >= PAPER_ENTRY_SCORE ? 1 : 0,
                signal.market?.signed_score ?? null,
                finalSignal?.news_x?.signed_score ?? null,
                finalSigned,
                signal.market?.components?.chart_signed ?? null,
                signal.market?.components?.order_flow_persistent_signed ?? null,
                signal.market?.components?.oi_change_signed ?? null,
                signal.market?.components?.funding_premium_signed ?? null,
                signal.market?.weights?.mode ?? null
              ).run();

              return {
                recorded: true,
                side,
                score: round(score),
                score_bucket: scoreBucket(score),
                qualifies_entry: score >= PAPER_ENTRY_SCORE,
              };
            }

            function directionalReturnPct(
              side: string,
              entry: number,
              current: number
            ): number {
              if (!entry) return 0;
              const raw = ((current - entry) / entry) * 100;
              return side === "SHORT" ? -raw : raw;
            }

            // D1 indexed nearest-neighbor lookup. Uses (coin, ts DESC) in both
            // directions; avoids ORDER BY ABS(ts-target) sorting all coin rows.
            // A null tolerance preserves the original unbounded nearest lookup.
            async function nearestSnapshotPrice(
              env: Env,
              coin: string,
              targetTs: number,
              toleranceMs: number | null = 90000
            ): Promise<{ ts: number; price: number } | null> {
              if (!env.DB || !Number.isFinite(targetTs)) return null;
              const bounded = toleranceMs !== null;
              const lower = bounded ? targetTs - Math.max(0, toleranceMs as number) : null;
              const upper = bounded ? targetTs + Math.max(0, toleranceMs as number) : null;
              const beforeSql = bounded
                ? `SELECT ts, price FROM market_snapshots WHERE coin=? AND ts>=? AND ts<=? ORDER BY ts DESC LIMIT 1`
                : `SELECT ts, price FROM market_snapshots WHERE coin=? AND ts<=? ORDER BY ts DESC LIMIT 1`;
              const afterSql = bounded
                ? `SELECT ts, price FROM market_snapshots WHERE coin=? AND ts>=? AND ts<=? ORDER BY ts ASC LIMIT 1`
                : `SELECT ts, price FROM market_snapshots WHERE coin=? AND ts>=? ORDER BY ts ASC LIMIT 1`;
              const [before, after]: any[] = await Promise.all([
                bounded
                  ? env.DB.prepare(beforeSql).bind(coin, lower, targetTs).first()
                  : env.DB.prepare(beforeSql).bind(coin, targetTs).first(),
                bounded
                  ? env.DB.prepare(afterSql).bind(coin, targetTs, upper).first()
                  : env.DB.prepare(afterSql).bind(coin, targetTs).first(),
              ]);
              const valid = (row: any) => row && Number.isFinite(Number(row.ts)) && Number.isFinite(Number(row.price));
              const a = valid(before) ? { ts: Number(before.ts), price: Number(before.price) } : null;
              const b = valid(after) ? { ts: Number(after.ts), price: Number(after.price) } : null;
              if (!a) return b;
              if (!b) return a;
              // The old SQL had no tie-breaker. Prefer the earlier snapshot deterministically.
              return Math.abs(a.ts - targetTs) <= Math.abs(b.ts - targetTs) ? a : b;
            }

            async function computeSignalLifetimeOutcome(
              env: Env,
              episode: any
            ): Promise<any | null> {
              if (!env.DB || !episode?.end_ts || episode?.end_price == null) {
                return null;
              }

              const startTs = Number(episode.start_ts);
              const endTs = Number(episode.end_ts);
              const entry = Number(episode.start_price);
              const endPrice = Number(episode.end_price);
              const side = String(episode.side);

              if (!Number.isFinite(startTs) || !Number.isFinite(endTs) ||
                  !Number.isFinite(entry) || !Number.isFinite(endPrice) || entry <= 0) {
                return null;
              }

              const rows: any = await env.DB.prepare(`
                SELECT ts, price
                FROM market_snapshots
                WHERE coin = ?
                  AND ts >= ?
                  AND ts <= ?
                ORDER BY ts ASC
              `).bind(
                episode.coin,
                startTs,
                endTs
              ).all();

              // Include the exact episode end price even if the cron snapshot timestamp
              // differs by a few milliseconds from end_ts.
              const points = (rows?.results ?? []).map((r: any) => ({
                ts: Number(r.ts),
                price: Number(r.price),
              })).filter((r: any) => Number.isFinite(r.price));

              points.push({ ts: endTs, price: endPrice });
              points.sort((a: any, b: any) => a.ts - b.ts);

              let minP = entry;
              let maxP = entry;
              let tpHit = 0;
              let slHit = 0;
              let firstBarrier: string | null = null;
              let firstBarrierTs: number | null = null;
              const levels = paperLevels(side, entry);

              for (const point of points) {
                const p = point.price;
                minP = Math.min(minP, p);
                maxP = Math.max(maxP, p);

                const tp = side === "SHORT" ? p <= levels.tp : p >= levels.tp;
                const sl = side === "SHORT" ? p >= levels.sl : p <= levels.sl;

                if (tp) tpHit = 1;
                if (sl) slHit = 1;
                if (!firstBarrier && (tp || sl)) {
                  firstBarrier = tp ? "TP" : "SL";
                  firstBarrierTs = point.ts;
                }
              }

              const mfe = side === "SHORT"
                ? directionalReturnPct(side, entry, minP)
                : directionalReturnPct(side, entry, maxP);
              const mae = side === "SHORT"
                ? directionalReturnPct(side, entry, maxP)
                : directionalReturnPct(side, entry, minP);

              return {
                signal_lifetime_minutes: round((endTs - startTs) / 60000),
                lifetime_return_pct: round(directionalReturnPct(side, entry, endPrice)),
                lifetime_mfe_pct: round(mfe),
                lifetime_mae_pct: round(mae),
                lifetime_tp_hit: tpHit,
                lifetime_sl_hit: slHit,
                lifetime_first_barrier: firstBarrier,
                lifetime_first_barrier_ts: firstBarrierTs,
              };
            }

            async function updateEpisodeOutcomes(
              env: Env,
              coin: string
            ): Promise<void> {
              if (!env.DB) return;

              const now = Date.now();
              const activeOrRecent: any = await env.DB.prepare(`
                SELECT *
                FROM signal_episodes
                WHERE coin = ?
                  AND (
                    outcome_complete = 0
                    OR (status = 'CLOSED' AND lifetime_return_pct IS NULL)
                  )
                  AND start_ts <= ?
                  -- Only recent episodes are eligible for the live outcome pass.
                  -- Older incomplete episodes remain in D1 for explicit backfill.
                  AND start_ts >= ?
                ORDER BY start_ts ASC
                LIMIT 100
              `).bind(coin, now, now - 24 * 60 * 60 * 1000).all();

              for (const ep of activeOrRecent?.results ?? []) {
                const startTs = Number(ep.start_ts);
                const entry = Number(ep.start_price);
                const side = String(ep.side);

                // V1.6.1: once the episode is CLOSED, separately measure what
                // happened only while the signal itself remained alive.
                let lifetime: any = null;
                if (String(ep.status) === "CLOSED" && ep.lifetime_return_pct == null) {
                  lifetime = await computeSignalLifetimeOutcome(env, ep);
                }

                const values: Record<string, number | null> = {
                  return_1m_pct: ep.return_1m_pct ?? null,
                  return_5m_pct: ep.return_5m_pct ?? null,
                  return_15m_pct: ep.return_15m_pct ?? null,
                  return_30m_pct: ep.return_30m_pct ?? null,
                };

                for (const [minutes, field] of [
                  [1, "return_1m_pct"],
                  [5, "return_5m_pct"],
                  [15, "return_15m_pct"],
                  [30, "return_30m_pct"],
                ] as const) {
                  if (values[field] !== null) continue;
                  const target = startTs + minutes * 60000;
                  if (now < target) continue;

                  const snap = await nearestSnapshotPrice(
                    env,
                    coin,
                    target
                  );
                  if (snap) {
                    values[field] = round(
                      directionalReturnPct(
                        side,
                        entry,
                        snap.price
                      )
                    );
                  }
                }

                // V1.11.62: one ordered range read supplies both MFE/MAE and
                // first TP/SL barrier. Previously this loop scanned the exact
                // same snapshot interval twice (MIN/MAX + ordered rows).
                const barrierRows: any = await env.DB.prepare(`
                  SELECT ts, price
                  FROM market_snapshots
                  WHERE coin = ?
                    AND ts >= ?
                    AND ts <= ?
                  ORDER BY ts ASC
                `).bind(
                  coin,
                  startTs,
                  Math.min(now, startTs + 30 * 60000)
                ).all();

                let minP = Number.POSITIVE_INFINITY;
                let maxP = Number.NEGATIVE_INFINITY;
                for (const row of barrierRows?.results ?? []) {
                  const p = Number(row.price);
                  if (row.price == null || !Number.isFinite(p)) continue;
                  minP = Math.min(minP, p);
                  maxP = Math.max(maxP, p);
                }
                let mfe: number | null = null;
                let mae: number | null = null;
                if (minP !== Number.POSITIVE_INFINITY && maxP !== Number.NEGATIVE_INFINITY) {
                  if (side === "SHORT") {
                    mfe = round(directionalReturnPct(side, entry, minP));
                    mae = round(directionalReturnPct(side, entry, maxP));
                  } else {
                    mfe = round(directionalReturnPct(side, entry, maxP));
                    mae = round(directionalReturnPct(side, entry, minP));
                  }
                }

                let tpHit = 0;
                let slHit = 0;
                let firstBarrier: string | null =
                  ep.first_barrier ?? null;
                let firstBarrierTs: number | null =
                  ep.first_barrier_ts ?? null;

                const levels = paperLevels(side, entry);

                for (const row of barrierRows?.results ?? []) {
                  const p = Number(row.price);
                  const ts = Number(row.ts);

                  const tp =
                    side === "SHORT"
                      ? p <= levels.tp
                      : p >= levels.tp;
                  const sl =
                    side === "SHORT"
                      ? p >= levels.sl
                      : p <= levels.sl;

                  if (tp) tpHit = 1;
                  if (sl) slHit = 1;

                  if (!firstBarrier && (tp || sl)) {
                    firstBarrier = tp ? "TP" : "SL";
                    firstBarrierTs = ts;
                  }
                }

                const complete =
                  now >= startTs + 30 * 60000 &&
                  values.return_30m_pct !== null;

                // Do not write an unchanged row. This matters especially when
                // historical snapshots are missing: previously every poll wrote
                // the same NULL outcomes and bumped updated_at indefinitely.
                const effectiveLifetime = {
                  signal_lifetime_minutes: lifetime?.signal_lifetime_minutes ?? ep.signal_lifetime_minutes ?? null,
                  lifetime_return_pct: lifetime?.lifetime_return_pct ?? ep.lifetime_return_pct ?? null,
                  lifetime_mfe_pct: lifetime?.lifetime_mfe_pct ?? ep.lifetime_mfe_pct ?? null,
                  lifetime_mae_pct: lifetime?.lifetime_mae_pct ?? ep.lifetime_mae_pct ?? null,
                  lifetime_tp_hit: lifetime ? lifetime.lifetime_tp_hit : ep.lifetime_tp_hit,
                  lifetime_sl_hit: lifetime ? lifetime.lifetime_sl_hit : ep.lifetime_sl_hit,
                  lifetime_first_barrier: lifetime?.lifetime_first_barrier ?? ep.lifetime_first_barrier ?? null,
                  lifetime_first_barrier_ts: lifetime?.lifetime_first_barrier_ts ?? ep.lifetime_first_barrier_ts ?? null,
                };
                const updatedValues: Record<string, number | string | null> = {
                  ...effectiveLifetime,
                  return_1m_pct: values.return_1m_pct,
                  return_5m_pct: values.return_5m_pct,
                  return_15m_pct: values.return_15m_pct,
                  return_30m_pct: values.return_30m_pct,
                  mfe_pct: mfe,
                  mae_pct: mae,
                  tp_hit: tpHit,
                  sl_hit: slHit,
                  first_barrier: firstBarrier,
                  first_barrier_ts: firstBarrierTs,
                  outcome_complete: complete ? 1 : 0,
                };
                const changed = Object.entries(updatedValues).some(([key, value]) => {
                  const previous = ep[key] ?? null;
                  if (previous === value) return false;
                  if (previous === null || value === null) return true;
                  return typeof value === 'number'
                    ? Number(previous) !== value
                    : String(previous) !== value;
                });
                if (!changed) continue;

                await env.DB.prepare(`
                  UPDATE signal_episodes
                  SET
                    signal_lifetime_minutes = COALESCE(?, signal_lifetime_minutes),
                    lifetime_return_pct = COALESCE(?, lifetime_return_pct),
                    lifetime_mfe_pct = COALESCE(?, lifetime_mfe_pct),
                    lifetime_mae_pct = COALESCE(?, lifetime_mae_pct),
                    lifetime_tp_hit = CASE WHEN ? IS NULL THEN lifetime_tp_hit ELSE ? END,
                    lifetime_sl_hit = CASE WHEN ? IS NULL THEN lifetime_sl_hit ELSE ? END,
                    lifetime_first_barrier = COALESCE(?, lifetime_first_barrier),
                    lifetime_first_barrier_ts = COALESCE(?, lifetime_first_barrier_ts),
                    return_1m_pct = ?,
                    return_5m_pct = ?,
                    return_15m_pct = ?,
                    return_30m_pct = ?,
                    mfe_pct = ?,
                    mae_pct = ?,
                    tp_hit = ?,
                    sl_hit = ?,
                    first_barrier = ?,
                    first_barrier_ts = ?,
                    outcome_complete = ?,
                    updated_at = CURRENT_TIMESTAMP
                  WHERE id = ?
                `).bind(
                  lifetime?.signal_lifetime_minutes ?? null,
                  lifetime?.lifetime_return_pct ?? null,
                  lifetime?.lifetime_mfe_pct ?? null,
                  lifetime?.lifetime_mae_pct ?? null,
                  lifetime ? lifetime.lifetime_tp_hit : null,
                  lifetime?.lifetime_tp_hit ?? 0,
                  lifetime ? lifetime.lifetime_sl_hit : null,
                  lifetime?.lifetime_sl_hit ?? 0,
                  lifetime?.lifetime_first_barrier ?? null,
                  lifetime?.lifetime_first_barrier_ts ?? null,
                  values.return_1m_pct,
                  values.return_5m_pct,
                  values.return_15m_pct,
                  values.return_30m_pct,
                  mfe,
                  mae,
                  tpHit,
                  slHit,
                  firstBarrier,
                  firstBarrierTs,
                  complete ? 1 : 0,
                  ep.id
                ).run();
              }
            }

            async function processSignalEpisode(
              env: Env,
              signal: any,
              finalSignal: any
            ): Promise<any> {
              await ensurePaperTables(env);

              const now = Date.now();
              const price = Number(signal.price);
              const finalSigned = Number(
                finalSignal?.final?.signed_score ??
                signal.market?.signed_score ??
                0
              );
              const score = Math.abs(finalSigned);
              const side = finalSigned >= 0 ? "LONG" : "SHORT";

              const active: any = await env.DB!.prepare(`
                SELECT *
                FROM signal_episodes
                WHERE coin = ? AND status = 'ACTIVE'
                ORDER BY start_ts DESC
                LIMIT 1
              `).bind(signal.coin).first();

              // An episode ends when strength drops below 50,
              // direction flips, or 30 minutes have elapsed.
              if (active) {
                const ageMin =
                  (now - Number(active.start_ts)) / 60000;

                let endReason: string | null = null;
                if (score < PAPER_OBSERVATION_MIN_SCORE) {
                  endReason = "SCORE_BELOW_50";
                } else if (String(active.side) !== side) {
                  endReason = "DIRECTION_FLIP";
                } else if (ageMin >= 30) {
                  endReason = "MAX_30M";
                }

                if (endReason) {
                  // V1.6.7 HARD CAP FIX:
                  // If an episode is discovered after its 30-minute deadline, close it
                  // at the stored market snapshot nearest start_ts + 30m instead of
                  // incorrectly using the much later current price/time.
                  let closeTs = now;
                  let closePrice = price;

                  if (ageMin >= 30) {
                    endReason = "MAX_30M";
                    const targetTs = Number(active.start_ts) + 30 * 60000;
                    const capSnapshot: any = await nearestSnapshotPrice(env, signal.coin, targetTs, null);

                    if (capSnapshot && Number.isFinite(Number(capSnapshot.ts)) && Number.isFinite(Number(capSnapshot.price))) {
                      closeTs = Number(capSnapshot.ts);
                      closePrice = Number(capSnapshot.price);
                    } else {
                      // Never record a lifetime beyond 30m even if historical snapshots
                      // are unavailable. Price falls back to current, timestamp stays capped.
                      closeTs = targetTs;
                    }
                  }

                  await env.DB!.prepare(`
                    UPDATE signal_episodes
                    SET
                      status = 'CLOSED',
                      end_ts = ?,
                      end_datetime = ?,
                      end_price = ?,
                      end_reason = ?,
                      updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                  `).bind(
                    closeTs,
                    new Date(closeTs).toISOString(),
                    closePrice,
                    endReason,
                    active.id
                  ).run();
                } else {
                  // Same continuous signal: do not create another episode.
                  if (score > Number(active.peak_score)) {
                    await env.DB!.prepare(`
                      UPDATE signal_episodes
                      SET
                        peak_score = ?,
                        peak_ts = ?,
                        peak_price = ?,
                        qualifies_entry =
                          CASE WHEN ? >= ? THEN 1
                               ELSE qualifies_entry END,
                        updated_at = CURRENT_TIMESTAMP
                      WHERE id = ?
                    `).bind(
                      score,
                      now,
                      price,
                      score,
                      PAPER_ENTRY_SCORE,
                      active.id
                    ).run();
                  }

                  return {
                    action: "EPISODE_CONTINUES",
                    episode_id: active.id,
                    side,
                    current_score: round(score),
                    peak_score: round(
                      Math.max(score, Number(active.peak_score))
                    ),
                  };
                }
              }

              if (score < PAPER_OBSERVATION_MIN_SCORE) {
                return {
                  action: "NO_EPISODE",
                  reason: "BELOW_50",
                  score: round(score),
                };
              }

              const insert: any = await env.DB!.prepare(`
                INSERT INTO signal_episodes (
                  coin, side, status,
                  start_ts, start_datetime,
                  start_price, start_score, start_bucket,
                  peak_score, peak_ts, peak_price,
                  qualifies_entry,
                  market_signed, news_signed, final_signed,
                  chart_signed, order_flow_persistent_signed,
                  oi_change_signed, funding_premium_signed,
                  history_mode
                ) VALUES (
                  ?, ?, 'ACTIVE',
                  ?, ?, ?, ?, ?,
                  ?, ?, ?, ?,
                  ?, ?, ?, ?, ?, ?, ?, ?
                )
              `).bind(
                signal.coin,
                side,
                now,
                new Date(now).toISOString(),
                price,
                score,
                scoreBucket(score),
                score,
                now,
                price,
                score >= PAPER_ENTRY_SCORE ? 1 : 0,
                signal.market?.signed_score ?? null,
                finalSignal?.news_x?.signed_score ?? null,
                finalSigned,
                signal.market?.components?.chart_signed ?? null,
                signal.market?.components
                  ?.order_flow_persistent_signed ?? null,
                signal.market?.components?.oi_change_signed ?? null,
                signal.market?.components?.funding_premium_signed ?? null,
                signal.market?.weights?.mode ?? null
              ).run();

              return {
                action: "EPISODE_OPENED",
                episode_id:
                  insert?.meta?.last_row_id ?? null,
                side,
                start_score: round(score),
                start_bucket: scoreBucket(score),
                qualifies_entry: score >= PAPER_ENTRY_SCORE,
              };
            }

            // V1.9.29 — observational diagnostics only. No entry filter is changed.
            async function recordCrossingDiagnostic(
              env: Env, cohort: string, crossingId: number, episodeId: number,
              signal: any, finalSignal: any, side: string, score: number, crossingTs: number
            ): Promise<void> {
              if (!env.DB || !Number.isFinite(crossingId) || crossingId <= 0) return;
              try {
                const [c15, c1h] = await Promise.all([
                  getCandles(signal.coin, "15m", 45),
                  getCandles(signal.coin, "1h", 45),
                ]);
                const tf15 = calculateTimeframe(c15.candles, "15m");
                const tf1h = calculateTimeframe(c1h.candles, "1h");
                const align = (direction:any) => {
                  const d=String(direction??"NEUTRAL");
                  if(d==="NEUTRAL") return "NEUTRAL";
                  if(side==="LONG") return d==="BULLISH"?"ALIGNED":"OPPOSED";
                  return d==="BEARISH"?"ALIGNED":"OPPOSED";
                };
                const chartLong=Number(signal?.chart?.final?.long_score??0);
                const chartShort=Number(signal?.chart?.final?.short_score??0);
                const snapshot={
                  cohort,crossing_id:crossingId,episode_id:episodeId,coin:signal.coin,side,score,
                  market:signal?.market??null, chart:signal?.chart??null,
                  order_flow:signal?.microstructure?.order_flow??null,
                  spread_pct:signal?.microstructure?.spread_pct??null,
                  derivatives:signal?.derivatives??null, history:signal?.history??null,
                  news:finalSignal?.news_x??null, final:finalSignal?.final??null,
                  timeframe_15m:tf15,timeframe_1h:tf1h
                };
                await env.DB.prepare(`INSERT OR IGNORE INTO crossing_diagnostics (
                  cohort,crossing_id,episode_id,coin,side,crossing_ts,score,
                  chart_signed,chart_gap,order_flow_signed,oi_signed,funding_signed,news_signed,market_signed,
                  spread_pct,normal_range_1m_pct,normal_range_5m_pct,trend_15m,trend_1h,
                  htf_15m_alignment,htf_1h_alignment,news_mode,snapshot_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`).bind(
                  cohort,crossingId,episodeId,signal.coin,side,crossingTs,score,
                  signal?.market?.components?.chart_signed??null,Math.abs(chartLong-chartShort),
                  signal?.market?.components?.order_flow_persistent_signed??null,
                  signal?.market?.components?.oi_change_signed??null,
                  signal?.market?.components?.funding_premium_signed??null,
                  finalSignal?.news_x?.signed_score??null,signal?.market?.signed_score??null,
                  signal?.microstructure?.spread_pct??null,
                  signal?.chart?.timeframe_1m?.volatility?.normal_range_pct??null,
                  signal?.chart?.timeframe_5m?.volatility?.normal_range_pct??null,
                  tf15.direction,tf1h.direction,align(tf15.direction),align(tf1h.direction),
                  finalSignal?.final?.mode??null,JSON.stringify(snapshot)
                ).run();
              } catch (e:any) {
                console.log("crossing diagnostic failed", cohort, crossingId, e?.message??String(e));
              }
            }

            // ============================================================
            // V1.8.5 — 60-64 CONTROL CROSSINGS
            // Separate research cohort. Does NOT qualify for paper entry.
            // ============================================================
            async function record6064Crossing(env: Env, signal: any, finalSignal: any): Promise<any> {
              if (!env.DB) return {recorded:false,reason:"D1_NOT_BOUND"};
              const signed=Number(finalSignal?.final?.signed_score??signal.market?.signed_score??0);
              const score=Math.abs(signed);
              if(score<60||score>=65) return {recorded:false,reason:"OUTSIDE_60_64",score:round(score)};
              const side=signed>=0?"LONG":"SHORT";
              const ep:any=await env.DB.prepare(`SELECT * FROM signal_episodes WHERE coin=? AND status='ACTIVE' AND side=? ORDER BY start_ts DESC LIMIT 1`).bind(signal.coin,side).first();
              if(!ep) return {recorded:false,reason:"NO_ACTIVE_EPISODE"};
              const old:any=await env.DB.prepare(`SELECT id FROM signal_60_64_crossings WHERE episode_id=? LIMIT 1`).bind(ep.id).first();
              if(old) return {recorded:false,reason:"ALREADY_RECORDED",crossing_id:old.id};
              const now=Date.now(),price=Number(signal.price);
              const r:any=await env.DB.prepare(`INSERT OR IGNORE INTO signal_60_64_crossings
                (episode_id,coin,side,crossing_ts,crossing_datetime,crossing_price,crossing_score)
                VALUES (?,?,?,?,?,?,?)`).bind(ep.id,signal.coin,side,now,new Date(now).toISOString(),price,score).run();
              const crossingId=Number(r?.meta?.last_row_id??0);
              if(crossingId>0) await recordCrossingDiagnostic(env,"60_64",crossingId,Number(ep.id),signal,finalSignal,side,score,now);
              return {recorded:true,crossing_id:crossingId||null,episode_id:ep.id,coin:signal.coin,side,crossing_score:round(score),crossing_price:price};
            }

            async function update6064CrossingOutcomes(env: Env, coin: string): Promise<void> {
              if(!env.DB)return;
              const now=Date.now();
              const q:any=await env.DB.prepare(`SELECT * FROM signal_60_64_crossings WHERE coin=? AND outcome_complete=0 ORDER BY crossing_ts ASC LIMIT 100`).bind(coin).all();
              for(const row of q?.results??[]){
                const start=Number(row.crossing_ts),entry=Number(row.crossing_price),side=String(row.side);
                const v:any={return_1m_pct:row.return_1m_pct??null,return_5m_pct:row.return_5m_pct??null,return_15m_pct:row.return_15m_pct??null,return_30m_pct:row.return_30m_pct??null};
                for(const [m,f] of [[1,"return_1m_pct"],[5,"return_5m_pct"],[15,"return_15m_pct"],[30,"return_30m_pct"]] as const){
                  if(v[f]!==null||now<start+m*60000)continue;
                  const snap=await nearestSnapshotPrice(env,coin,start+m*60000);
                  if(snap)v[f]=round(directionalReturnPct(side,entry,snap.price));
                }
                const pts:any=await env.DB.prepare(`SELECT price FROM market_snapshots WHERE coin=? AND ts>=? AND ts<=? ORDER BY ts ASC`).bind(coin,start,Math.min(now,start+30*60000)).all();
                let minP=entry,maxP=entry;
                for(const x of pts?.results??[]){const px=Number(x.price);if(Number.isFinite(px)){minP=Math.min(minP,px);maxP=Math.max(maxP,px)}}
                const mfe=side==="SHORT"?directionalReturnPct(side,entry,minP):directionalReturnPct(side,entry,maxP);
                const mae=side==="SHORT"?directionalReturnPct(side,entry,maxP):directionalReturnPct(side,entry,minP);
                await env.DB.prepare(`UPDATE signal_60_64_crossings SET return_1m_pct=?,return_5m_pct=?,return_15m_pct=?,return_30m_pct=?,mfe_pct=?,mae_pct=?,outcome_complete=?,updated_at=CURRENT_TIMESTAMP WHERE id=?`)
                  .bind(v.return_1m_pct,v.return_5m_pct,v.return_15m_pct,v.return_30m_pct,round(mfe),round(mae),v.return_30m_pct!==null?1:0,row.id).run();
              }
            }

            // ============================================================
            // V1.7 — FIRST 65 CROSSING ANALYTICS
            // ============================================================
            async function record65Crossing(env: Env, signal: any, finalSignal: any): Promise<any> {
              if (!env.DB) return { recorded: false, reason: "D1_NOT_BOUND" };
              const finalSigned = Number(finalSignal?.final?.signed_score ?? signal.market?.signed_score ?? 0);
              const score = Math.abs(finalSigned);
              if (score < PAPER_ENTRY_SCORE) return { recorded: false, reason: "BELOW_65", score: round(score) };
              const side = finalSigned >= 0 ? "LONG" : "SHORT";
              const episode: any = await env.DB.prepare(`
                SELECT * FROM signal_episodes
                WHERE coin=? AND status='ACTIVE' AND side=?
                ORDER BY start_ts DESC LIMIT 1
              `).bind(signal.coin, side).first();
              if (!episode) return { recorded: false, reason: "NO_ACTIVE_EPISODE" };
              const existing: any = await env.DB.prepare(`SELECT id FROM signal_65_crossings WHERE episode_id=? LIMIT 1`).bind(episode.id).first();
              if (existing) return { recorded: false, reason: "ALREADY_RECORDED", crossing_id: existing.id, episode_id: episode.id };
              const now=Date.now(), price=Number(signal.price);
              const r:any=await env.DB.prepare(`
                INSERT OR IGNORE INTO signal_65_crossings (
                  episode_id,coin,side,crossing_ts,crossing_datetime,crossing_price,crossing_score,
                  market_signed,news_signed,final_signed,chart_signed,order_flow_persistent_signed,
                  oi_change_signed,funding_premium_signed,history_mode
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
              `).bind(episode.id,signal.coin,side,now,new Date(now).toISOString(),price,score,
                signal.market?.signed_score??null,finalSignal?.news_x?.signed_score??null,finalSigned,
                signal.market?.components?.chart_signed??null,signal.market?.components?.order_flow_persistent_signed??null,
                signal.market?.components?.oi_change_signed??null,signal.market?.components?.funding_premium_signed??null,
                signal.market?.weights?.mode??null).run();
              const crossingId=Number(r?.meta?.last_row_id??0);
              if(crossingId>0) await recordCrossingDiagnostic(env,"65_PLUS",crossingId,Number(episode.id),signal,finalSignal,side,score,now);
              return { recorded:true, crossing_id:crossingId||null, episode_id:episode.id, coin:signal.coin, side, crossing_score:round(score), crossing_price:price, crossing_ts:now };
            }

            async function update65CrossingOutcomes(env: Env, coin: string): Promise<void> {
              if (!env.DB) return;
              const now=Date.now();
              const pending:any=await env.DB.prepare(`SELECT * FROM signal_65_crossings WHERE coin=? AND outcome_complete=0 ORDER BY crossing_ts ASC LIMIT 100`).bind(coin).all();
              for (const row of pending?.results??[]) {
                const startTs=Number(row.crossing_ts), entry=Number(row.crossing_price), side=String(row.side);
                const values:any={return_1m_pct:row.return_1m_pct??null,return_5m_pct:row.return_5m_pct??null,return_15m_pct:row.return_15m_pct??null,return_30m_pct:row.return_30m_pct??null};
                for (const [m,f] of [[1,"return_1m_pct"],[5,"return_5m_pct"],[15,"return_15m_pct"],[30,"return_30m_pct"]] as const) {
                  if(values[f]!==null) continue; const target=startTs+m*60000; if(now<target) continue;
                  const snap=await nearestSnapshotPrice(env,coin,target); if(snap) values[f]=round(directionalReturnPct(side,entry,snap.price));
                }
                const points:any=await env.DB.prepare(`SELECT ts,price FROM market_snapshots WHERE coin=? AND ts>=? AND ts<=? ORDER BY ts ASC`).bind(coin,startTs,Math.min(now,startTs+30*60000)).all();
                let minP=entry,maxP=entry,tpHit=0,slHit=0,firstBarrier:string|null=null,firstBarrierTs:number|null=null;
                const levels=paperLevels(side,entry);
                for(const p of points?.results??[]){const px=Number(p.price);if(!Number.isFinite(px))continue;minP=Math.min(minP,px);maxP=Math.max(maxP,px);const tp=side==="SHORT"?px<=levels.tp:px>=levels.tp;const sl=side==="SHORT"?px>=levels.sl:px<=levels.sl;if(tp)tpHit=1;if(sl)slHit=1;if(!firstBarrier&&(tp||sl)){firstBarrier=tp?"TP":"SL";firstBarrierTs=Number(p.ts);}}
                const mfe=side==="SHORT"?directionalReturnPct(side,entry,minP):directionalReturnPct(side,entry,maxP);
                const mae=side==="SHORT"?directionalReturnPct(side,entry,maxP):directionalReturnPct(side,entry,minP);
                await env.DB.prepare(`UPDATE signal_65_crossings SET return_1m_pct=?,return_5m_pct=?,return_15m_pct=?,return_30m_pct=?,mfe_pct=?,mae_pct=?,tp_hit=?,sl_hit=?,first_barrier=?,first_barrier_ts=?,outcome_complete=?,updated_at=CURRENT_TIMESTAMP WHERE id=?`).bind(values.return_1m_pct,values.return_5m_pct,values.return_15m_pct,values.return_30m_pct,round(mfe),round(mae),tpHit,slHit,firstBarrier,firstBarrierTs,values.return_30m_pct!==null?1:0,row.id).run();
              }
            }

            function paperReturnPct(
              side: string,
              entry: number,
              current: number
            ): number {
              if (!entry) return 0;
              const raw = ((current - entry) / entry) * 100;
              return side === "SHORT" ? -raw : raw;
            }

            function paperLevels(side: string, price: number) {
              if (side === "SHORT") {
                return {
                  tp: price * (1 - PAPER_TP_PCT / 100),
                  sl: price * (1 + PAPER_SL_PCT / 100),
                };
              }
              return {
                tp: price * (1 + PAPER_TP_PCT / 100),
                sl: price * (1 - PAPER_SL_PCT / 100),
              };
            }


            // ============================================================
            // V1.10.2 — INITIAL SL FORWARD SHADOW
            // RESEARCH ONLY. Starts after a REAL initial SL close and follows
            // the original entry for another 30 minutes using market_snapshots.
            // It never opens, modifies or closes a Hyperliquid order.
            // ============================================================
            async function ensureInitialSlForwardShadowTable(env: Env): Promise<void> {
              if (!env.DB) return;
              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS initial_sl_forward_shadow (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  ledger_id INTEGER NOT NULL UNIQUE,
                  crossing_id TEXT,
                  episode_id TEXT,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  entry_price REAL NOT NULL,
                  entry_ts INTEGER NOT NULL,
                  sl_exit_price REAL,
                  sl_exit_ts INTEGER NOT NULL,
                  sl_exit_minutes REAL,
                  configured_initial_sl_pct REAL,
                  return_1m_pct REAL,
                  return_3m_pct REAL,
                  return_5m_pct REAL,
                  return_10m_pct REAL,
                  return_15m_pct REAL,
                  return_30m_pct REAL,
                  post_sl_mfe_pct REAL,
                  post_sl_mae_pct REAL,
                  hit_plus_015 INTEGER NOT NULL DEFAULT 0,
                  hit_plus_025 INTEGER NOT NULL DEFAULT 0,
                  hit_plus_035 INTEGER NOT NULL DEFAULT 0,
                  hit_plus_050 INTEGER NOT NULL DEFAULT 0,
                  would_survive_sl020 INTEGER,
                  would_survive_sl025 INTEGER,
                  would_survive_sl030 INTEGER,
                  would_survive_sl040 INTEGER,
                  completed INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
              `).run();
              await env.DB.prepare(`
                CREATE INDEX IF NOT EXISTS idx_initial_sl_forward_shadow_completed
                ON initial_sl_forward_shadow (completed, sl_exit_ts DESC)
              `).run();
            }

            async function seedInitialSlForwardShadows(env: Env): Promise<number> {
              if (!env.DB) return 0;
              await ensureInitialSlForwardShadowTable(env);

              // Seed only confirmed REAL initial-SL lifecycle rows.
              // Historical rows are included automatically after deployment.
              const q:any = await env.DB.prepare(`
                SELECT id,crossing_id,episode_id,coin,side,entry_fill_price,
                       entry_filled_at,claimed_at,updated_at,closed_at,exit_price
                FROM hyperliquid_execution_ledger
                WHERE close_reason='SL_HIT'
                  AND NOT EXISTS (
                    SELECT 1 FROM initial_sl_forward_shadow AS sh
                    WHERE sh.ledger_id = hyperliquid_execution_ledger.id
                  )
                  AND entry_fill_price IS NOT NULL
                  AND entry_fill_price > 0
                  AND closed_at IS NOT NULL
                ORDER BY closed_at DESC
                LIMIT 500
              `).all();

              let inserted=0;
              for(const row of q?.results??[]){
                const entry=Number(row.entry_fill_price);
                const entryTs=Number(row.entry_filled_at??row.claimed_at??row.updated_at);
                const exitTs=Number(row.closed_at);
                if(!Number.isFinite(entry)||entry<=0||!Number.isFinite(entryTs)||!Number.isFinite(exitTs)) continue;
                const side=String(row.side??"").toUpperCase();
                const configuredSl=0.15; // Current live V2.10.x initial SL on both sides.
                const r:any=await env.DB.prepare(`
                  INSERT OR IGNORE INTO initial_sl_forward_shadow (
                    ledger_id,crossing_id,episode_id,coin,side,entry_price,entry_ts,
                    sl_exit_price,sl_exit_ts,sl_exit_minutes,configured_initial_sl_pct
                  ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
                `).bind(
                  Number(row.id),String(row.crossing_id??""),String(row.episode_id??""),
                  String(row.coin??"").toUpperCase(),side,entry,entryTs,
                  Number.isFinite(Number(row.exit_price))?Number(row.exit_price):null,
                  exitTs,round((exitTs-entryTs)/60000,3),configuredSl
                ).run();
                if(Number(r?.meta?.changes??0)>0) inserted++;
              }
              return inserted;
            }

            async function updateInitialSlForwardShadows(env: Env): Promise<void> {
              if (!env.DB) return;
              await ensureInitialSlForwardShadowTable(env);
              await seedInitialSlForwardShadows(env);

              const now=Date.now();
              const q:any=await env.DB.prepare(`
                SELECT * FROM initial_sl_forward_shadow
                WHERE completed=0
                ORDER BY sl_exit_ts ASC
                LIMIT 200
              `).all();

              for(const row of q?.results??[]){
                const coin=String(row.coin);
                const side=String(row.side);
                const entry=Number(row.entry_price);
                const start=Number(row.sl_exit_ts);
                if(!Number.isFinite(entry)||entry<=0||!Number.isFinite(start)) continue;
                const end=Math.min(now,start+30*60000);

                const pts:any=await env.DB.prepare(`
                  SELECT ts,price FROM market_snapshots
                  WHERE coin=? AND ts>=? AND ts<=?
                  ORDER BY ts ASC
                `).bind(coin,start,end).all();

                let mfe=Number.NEGATIVE_INFINITY;
                let mae=Number.POSITIVE_INFINITY;
                let hit015=0,hit025=0,hit035=0,hit050=0;
                let minDirectional=Number.POSITIVE_INFINITY;

                for(const p of pts?.results??[]){
                  const px=Number(p.price);
                  if(!Number.isFinite(px)||px<=0) continue;
                  const ret=directionalReturnPct(side,entry,px);
                  mfe=Math.max(mfe,ret);
                  mae=Math.min(mae,ret);
                  minDirectional=Math.min(minDirectional,ret);
                  if(ret>=0.15) hit015=1;
                  if(ret>=0.25) hit025=1;
                  if(ret>=0.35) hit035=1;
                  if(ret>=0.50) hit050=1;
                }

                const vals:any={
                  return_1m_pct:row.return_1m_pct??null,
                  return_3m_pct:row.return_3m_pct??null,
                  return_5m_pct:row.return_5m_pct??null,
                  return_10m_pct:row.return_10m_pct??null,
                  return_15m_pct:row.return_15m_pct??null,
                  return_30m_pct:row.return_30m_pct??null,
                };
                for(const [m,f] of [[1,"return_1m_pct"],[3,"return_3m_pct"],[5,"return_5m_pct"],[10,"return_10m_pct"],[15,"return_15m_pct"],[30,"return_30m_pct"]] as const){
                  if(vals[f]!==null||now<start+m*60000) continue;
                  const snap=await nearestSnapshotPrice(env,coin,start+m*60000);
                  if(snap) vals[f]=round(directionalReturnPct(side,entry,snap.price),4);
                }

                // "Would survive" means no sampled price after the actual SL
                // reached that wider loss threshold during the 30m shadow.
                const survive=(sl:number)=>Number.isFinite(minDirectional)?(minDirectional>-sl?1:0):null;
                const complete=now>=start+30*60000 ? 1 : 0;

                await env.DB.prepare(`
                  UPDATE initial_sl_forward_shadow SET
                    return_1m_pct=?,return_3m_pct=?,return_5m_pct=?,return_10m_pct=?,
                    return_15m_pct=?,return_30m_pct=?,
                    post_sl_mfe_pct=?,post_sl_mae_pct=?,
                    hit_plus_015=?,hit_plus_025=?,hit_plus_035=?,hit_plus_050=?,
                    would_survive_sl020=?,would_survive_sl025=?,would_survive_sl030=?,would_survive_sl040=?,
                    completed=?,updated_at=CURRENT_TIMESTAMP
                  WHERE id=?
                `).bind(
                  vals.return_1m_pct,vals.return_3m_pct,vals.return_5m_pct,vals.return_10m_pct,
                  vals.return_15m_pct,vals.return_30m_pct,
                  Number.isFinite(mfe)?round(mfe,4):null,Number.isFinite(mae)?round(mae,4):null,
                  hit015,hit025,hit035,hit050,
                  survive(0.20),survive(0.25),survive(0.30),survive(0.40),
                  complete,Number(row.id)
                ).run();
              }
            }


            type InitialSlReplayResult = {
              sl_pct:number;
              result:"TP"|"SL"|"TIME"|"PENDING";
              barrier_ts:number|null;
              minutes_to_barrier:number|null;
              exit_return_pct:number|null;
              reached_progressive_before_exit:boolean;
              max_favorable_before_exit_pct:number|null;
              max_adverse_before_exit_pct:number|null;
            };

            async function replayInitialSlFromEntry(
              env: Env,
              row: any,
              slPct: number,
              now: number
            ): Promise<InitialSlReplayResult> {
              const entry=Number(row.entry_price);
              const start=Number(row.entry_ts);
              const side=String(row.side??"").toUpperCase();
              const horizon=start+30*60000;
              const until=Math.min(now,horizon);

              const q:any=await env.DB.prepare(`
                SELECT ts,price
                FROM market_snapshots
                WHERE coin=? AND ts>=? AND ts<=?
                ORDER BY ts ASC
              `).bind(String(row.coin),start,until).all();

              let result:"TP"|"SL"|"TIME"|"PENDING"=now>=horizon?"TIME":"PENDING";
              let barrierTs:number|null=null;
              let exitRet:number|null=null;
              let mfe=Number.NEGATIVE_INFINITY;
              let mae=Number.POSITIVE_INFINITY;
              let reachedProgressive=false;
              const progressiveTrigger=side==="SHORT"?0.25:0.15;

              for(const p of q?.results??[]){
                const px=Number(p.price), ts=Number(p.ts);
                if(!Number.isFinite(px)||px<=0||!Number.isFinite(ts)) continue;
                const ret=directionalReturnPct(side,entry,px);
                mfe=Math.max(mfe,ret);
                mae=Math.min(mae,ret);
                if(ret>=progressiveTrigger) reachedProgressive=true;

                // First sampled barrier wins. Because samples are minute-level,
                // intraminute ordering remains unknowable and is explicitly research-only.
                if(ret>=0.50){
                  result="TP"; barrierTs=ts; exitRet=ret; break;
                }
                if(ret<=-slPct){
                  result="SL"; barrierTs=ts; exitRet=ret; break;
                }
              }

              if(result==="TIME"){
                const snap=await nearestSnapshotPrice(env,String(row.coin),horizon);
                if(snap) exitRet=directionalReturnPct(side,entry,snap.price);
              }

              return {
                sl_pct:slPct,
                result,
                barrier_ts:barrierTs,
                minutes_to_barrier:barrierTs===null?null:round((barrierTs-start)/60000,3),
                exit_return_pct:exitRet===null?null:round(exitRet,4),
                reached_progressive_before_exit:reachedProgressive,
                max_favorable_before_exit_pct:Number.isFinite(mfe)?round(mfe,4):null,
                max_adverse_before_exit_pct:Number.isFinite(mae)?round(mae,4):null
              };
            }

            async function buildInitialSlEntryReplay(env: Env, rows:any[]):Promise<any>{
              const now=Date.now();
              const levels=[0.15,0.20,0.25,0.30,0.40];
              const completedRows=rows.filter(x=>Number(x.completed)===1);
              const perTrade:any[]=[];
              const aggregate:any={};

              for(const sl of levels){
                aggregate[sl.toFixed(2)]={
                  sl_pct:sl,trades:0,tp:0,sl:0,time:0,pending:0,
                  progressive_reached_before_exit:0,
                  avg_exit_return_pct:null,
                  _returns:[] as number[]
                };
              }

              for(const row of rows){
                const variants:any={};
                for(const sl of levels){
                  const r=await replayInitialSlFromEntry(env,row,sl,now);
                  variants[sl.toFixed(2)]=r;
                  const a=aggregate[sl.toFixed(2)];
                  a.trades++;
                  if(r.result==="TP") a.tp++;
                  else if(r.result==="SL") a.sl++;
                  else if(r.result==="TIME") a.time++;
                  else a.pending++;
                  if(r.reached_progressive_before_exit) a.progressive_reached_before_exit++;
                  if(r.exit_return_pct!==null) a._returns.push(r.exit_return_pct);
                }
                perTrade.push({
                  crossing_id:row.crossing_id,
                  episode_id:row.episode_id,
                  coin:row.coin,
                  side:row.side,
                  entry_price:row.entry_price,
                  entry_ts:row.entry_ts,
                  real_initial_sl_exit_ts:row.sl_exit_ts,
                  real_initial_sl_minutes:row.sl_exit_minutes,
                  replay_complete:Number(row.completed)===1,
                  variants
                });
              }

              const summary=levels.map(sl=>{
                const a=aggregate[sl.toFixed(2)];
                const returns:number[]=a._returns;
                delete a._returns;
                a.avg_exit_return_pct=returns.length
                  ? round(returns.reduce((p,c)=>p+c,0)/returns.length,4)
                  : null;
                return a;
              });

              return {
                methodology:{
                  start:"REAL entry timestamp",
                  horizon_minutes:30,
                  tp_pct:0.50,
                  tested_initial_sl_pct:levels,
                  first_sampled_barrier_wins:true,
                  progressive_reference:{
                    LONG_first_trigger_pct:0.15,
                    SHORT_first_trigger_pct:0.25
                  },
                  source:"market_snapshots",
                  limitation:"minute snapshots can miss intraminute touches/order; counterfactual research only"
                },
                summary,
                trades:perTrade
              };
            }

            async function initialSlForwardShadowReport(env: Env): Promise<any> {
              if (!env.DB) return {success:false,error:"D1_NOT_BOUND"};
              await updateInitialSlForwardShadows(env);
              const rows:any=await env.DB.prepare(`
                SELECT * FROM initial_sl_forward_shadow
                ORDER BY sl_exit_ts DESC
                LIMIT 500
              `).all();
              const a:any[]=rows?.results??[];
              const completed=a.filter(x=>Number(x.completed)===1);
              const sum=(fn:(x:any)=>boolean)=>completed.filter(fn).length;
              const avg=(field:string)=>{
                const v=completed.map(x=>Number(x[field])).filter(Number.isFinite);
                return v.length?round(v.reduce((p,c)=>p+c,0)/v.length,4):null;
              };
              const entryReplay=await buildInitialSlEntryReplay(env,a);
              return {
                success:true,
                worker:"cryptobot",
                version:VERSION,
                mode:"INITIAL_SL_FORWARD_SHADOW_30M_PLUS_ENTRY_REPLAY",
                trading:"REAL_TRADING_UNCHANGED",
                methodology:{
                  cohort:"REAL hyperliquid_execution_ledger rows with close_reason=SL_HIT only",
                  shadow_start:"actual initial SL close timestamp",
                  reference:"original real entry price",
                  horizon_minutes:30,
                  checkpoints_minutes:[1,3,5,10,15,30],
                  recovery_levels_pct:[0.15,0.25,0.35,0.50],
                  wider_sl_tests_pct:[0.20,0.25,0.30,0.40],
                  wider_sl_legacy_note:"would_survive_* fields are post-SL recovery diagnostics only; use entry_based_counterfactual for SL comparison",
                  source:"existing market_snapshots",
                  limitation:"minute snapshots can miss intraminute extremes; research only; no real orders"
                },
                summary:{
                  shadows:a.length,
                  completed:completed.length,
                  open:a.length-completed.length,
                  recovered_plus_015:sum(x=>Number(x.hit_plus_015)===1),
                  recovered_plus_025:sum(x=>Number(x.hit_plus_025)===1),
                  recovered_plus_035:sum(x=>Number(x.hit_plus_035)===1),
                  recovered_plus_050:sum(x=>Number(x.hit_plus_050)===1),
                  survived_sl020:sum(x=>Number(x.would_survive_sl020)===1),
                  survived_sl025:sum(x=>Number(x.would_survive_sl025)===1),
                  survived_sl030:sum(x=>Number(x.would_survive_sl030)===1),
                  survived_sl040:sum(x=>Number(x.would_survive_sl040)===1),
                  avg_post_sl_mfe_pct:avg("post_sl_mfe_pct"),
                  avg_post_sl_mae_pct:avg("post_sl_mae_pct"),
                  avg_return_30m_pct:avg("return_30m_pct")
                },
                entry_based_counterfactual:entryReplay,
                trades:a
              };
            }


            async function real15mAlignmentAnalysis(env: Env): Promise<any> {
              if(!env.DB) return {success:false,error:"D1_NOT_BOUND"};
              await ensurePaperTables(env);

              const q:any=await env.DB.prepare(`
                SELECT
                  l.id AS ledger_id,l.crossing_id,l.coin,l.side,l.status,l.close_reason,
                  l.entry_fill_price,l.entry_filled_at,l.closed_at,l.realized_pnl,
                  d.score,d.trend_15m,d.htf_15m_alignment,d.trend_1h,d.htf_1h_alignment,
                  d.normal_range_1m_pct,d.normal_range_5m_pct,d.spread_pct
                FROM hyperliquid_execution_ledger l
                LEFT JOIN crossing_diagnostics d
                  ON d.cohort='65_PLUS'
                 AND CAST(d.crossing_id AS TEXT)=CAST(l.crossing_id AS TEXT)
                WHERE l.entry_fill_price IS NOT NULL AND l.entry_fill_price>0
                ORDER BY COALESCE(l.entry_filled_at,l.id) DESC
                LIMIT 3000
              `).all();

              const rows:any[]=q?.results??[];
              const closed=rows.filter(x=>!["CLAIMED","ENTRY_FILLED","PROTECTED","TPSL_FAILED_AFTER_RETRIES","MAX_HOLD_CLOSING"].includes(String(x.status??"")));
              const with15=closed.filter(x=>["ALIGNED","OPPOSED","NEUTRAL"].includes(String(x.htf_15m_alignment??"")));
              const bucket=(name:string)=>{
                const a=with15.filter(x=>String(x.htf_15m_alignment)===name);
                const count=(reason:string)=>a.filter(x=>String(x.close_reason??"")===reason).length;
                const early=a.filter(x=>String(x.close_reason??"")==="SL_HIT" && Number(x.closed_at)>0 && Number(x.entry_filled_at)>0 &&
                  (Number(x.closed_at)-Number(x.entry_filled_at))<=5*60000).length;
                const pnl=a.map(x=>Number(x.realized_pnl)).filter(Number.isFinite);
                return {
                  alignment:name,trades:a.length,
                  initial_sl:count("SL_HIT"),
                  early_initial_sl_le_5m:early,
                  progressive_sl:a.filter(x=>["PROGRESSIVE_SL_HIT","RUNNER_PROGRESSIVE_SL_HIT"].includes(String(x.close_reason??""))).length,
                  tp:count("TP_HIT"),
                  time:a.filter(x=>String(x.close_reason??"").includes("TIME")||String(x.close_reason??"").includes("MAX_HOLD")).length,
                  realized_pnl_usd:pnl.length?round(pnl.reduce((p,c)=>p+c,0),4):0,
                  avg_realized_pnl_usd:pnl.length?round(pnl.reduce((p,c)=>p+c,0)/pnl.length,4):null
                };
              };
              return {
                success:true,worker:"cryptobot",version:VERSION,
                mode:"REAL_15M_ALIGNMENT_ANALYSIS_READ_ONLY",
                trading:"REAL_TRADING_UNCHANGED",
                methodology:{
                  cohort:"REAL executed >=65 ledger trades joined to crossing_diagnostics at signal crossing",
                  context:"15m trend captured at crossing time",
                  groups:["ALIGNED","OPPOSED","NEUTRAL"],
                  purpose:"compare early Initial SL / Progressive SL / TP / TIME and realized P/L by 15m alignment",
                  limitation:"older real trades without crossing_diagnostics are reported as missing_15m_context"
                },
                summary:{
                  real_closed:closed.length,
                  with_15m_context:with15.length,
                  missing_15m_context:closed.length-with15.length,
                  groups:[bucket("ALIGNED"),bucket("OPPOSED"),bucket("NEUTRAL")]
                },
                trades:closed.map(x=>({
                  ledger_id:x.ledger_id,crossing_id:x.crossing_id,coin:x.coin,side:x.side,
                  close_reason:x.close_reason,entry_filled_at:x.entry_filled_at,closed_at:x.closed_at,
                  held_minutes:Number(x.closed_at)>0&&Number(x.entry_filled_at)>0?round((Number(x.closed_at)-Number(x.entry_filled_at))/60000,3):null,
                  realized_pnl:x.realized_pnl,trend_15m:x.trend_15m,alignment_15m:x.htf_15m_alignment,
                  trend_1h:x.trend_1h,alignment_1h:x.htf_1h_alignment
                }))
              };
            }


            // ============================================================
            // V1.11.0 SWING RESEARCH — PAPER/SHADOW ONLY, NO EXCHANGE ACTION
            // 15m / 30m / 1h / 4h context, 24h forward observation.
            // FAST LIVE execution is intentionally untouched.
            // ============================================================
            const SWING_ENTRY_SCORE = 65;
            const SWING_SCAN_MS = 15 * 60_000;
            const SWING_DEDUPE_MS = 4 * 60 * 60_000;
            const SWING_HORIZONS_H = [1,2,4,8,12,24] as const;
            const SWING_EXIT_MODELS = [
              {id:"A_TP075_SL050",tp:0.75,sl:0.50},
              {id:"B_TP100_SL050",tp:1.00,sl:0.50},
              {id:"C_TP100_SL075",tp:1.00,sl:0.75},
              {id:"D_TP150_SL075",tp:1.50,sl:0.75},
              {id:"E_TP200_SL100",tp:2.00,sl:1.00},
            ] as const;
            const SWING_PROGRESSIVE_STEPS = [
              {trigger:0.50,stop:0.00},
              {trigger:1.00,stop:0.50},
              {trigger:1.50,stop:1.00},
              {trigger:2.00,stop:1.50},
            ] as const;
            const SWING_PROGRESSIVE_INITIAL_SL = 0.75;

            async function ensureSwingResearchTables(env: Env): Promise<void> {
              if (!env.DB) return;
              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS swing_research_signals (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  coin TEXT NOT NULL, side TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'TRACKING',
                  entry_ts INTEGER NOT NULL, entry_datetime TEXT NOT NULL, entry_price REAL NOT NULL,
                  swing_score REAL NOT NULL, agreement_count INTEGER NOT NULL,
                  score_15m REAL, score_30m REAL, score_1h REAL, score_4h REAL,
                  dir_15m TEXT, dir_30m TEXT, dir_1h TEXT, dir_4h TEXT,
                  return_1h_pct REAL, return_2h_pct REAL, return_4h_pct REAL,
                  return_8h_pct REAL, return_12h_pct REAL, return_24h_pct REAL,
                  mfe_pct REAL NOT NULL DEFAULT 0, mae_pct REAL NOT NULL DEFAULT 0,
                  max_price REAL, min_price REAL, last_price REAL, last_update_ts INTEGER,
                  outcome_complete INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
              `).run();
              await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_swing_coin_ts ON swing_research_signals(coin,entry_ts DESC)`).run();
              await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_swing_status ON swing_research_signals(status,entry_ts ASC)`).run();
              await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_swing_pending_update ON swing_research_signals(outcome_complete,last_update_ts)`).run();
              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS swing_exit_model_shadow (
                  signal_id INTEGER NOT NULL, model_id TEXT NOT NULL, coin TEXT NOT NULL, side TEXT NOT NULL,
                  entry_ts INTEGER NOT NULL, entry_price REAL NOT NULL,
                  status TEXT NOT NULL DEFAULT 'TRACKING', exit_reason TEXT,
                  exit_ts INTEGER, exit_price REAL, exit_return_pct REAL,
                  mfe_pct REAL NOT NULL DEFAULT 0, mae_pct REAL NOT NULL DEFAULT 0,
                  progressive_stage INTEGER NOT NULL DEFAULT 0, active_stop_pct REAL,
                  last_update_ts INTEGER, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  PRIMARY KEY(signal_id,model_id)
                )
              `).run();
              await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_swing_exit_model ON swing_exit_model_shadow(model_id,status,entry_ts)`).run();
              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS swing_research_state (
                  key TEXT PRIMARY KEY, value TEXT, updated_at INTEGER NOT NULL
                )
              `).run();
            }

            function swingTfSigned(tf:any): number {
              return Number(tf?.directional_raw ?? 0);
            }

            async function buildSwingCandidate(coin:string): Promise<any> {
              const [c15,c30,c1h,c4h,mids] = await Promise.all([
                getCandles(coin,"15m",45), getCandles(coin,"30m",45),
                getCandles(coin,"1h",45), getCandles(coin,"4h",45), getAllMids()
              ]);
              const t15=calculateTimeframe(c15.candles,"15m");
              const t30=calculateTimeframe(c30.candles,"30m");
              const t1=calculateTimeframe(c1h.candles,"1h");
              const t4=calculateTimeframe(c4h.candles,"4h");
              const frames=[t15,t30,t1,t4];
              const signed=[swingTfSigned(t15),swingTfSigned(t30),swingTfSigned(t1),swingTfSigned(t4)];
              const weighted=signed[0]*0.15+signed[1]*0.20+signed[2]*0.30+signed[3]*0.35;
              const side=weighted>0?"LONG":weighted<0?"SHORT":"NEUTRAL";
              const agreement=side==="NEUTRAL"?0:frames.filter((x:any)=>x.direction===(side==="LONG"?"BULLISH":"BEARISH")).length;
              const score=round(Math.abs(weighted),2);
              return {
                coin,price:num(mids?.[coin]),side,score,agreement,
                qualifies:score>=SWING_ENTRY_SCORE && agreement>=3,
                timeframes:{"15m":t15,"30m":t30,"1h":t1,"4h":t4},
                weights:{"15m":0.15,"30m":0.20,"1h":0.30,"4h":0.35}
              };
            }

            async function recordSwingCandidate(env:Env,c:any):Promise<any>{
              if(!env.DB||!c?.qualifies||!c?.price||c.side==="NEUTRAL") return {recorded:false,reason:c?.qualifies?"INVALID_PRICE_OR_SIDE":"NOT_QUALIFIED"};
              await ensureSwingResearchTables(env);
              const now=Date.now();
              const prior:any=await env.DB.prepare(`SELECT id,entry_ts FROM swing_research_signals WHERE coin=? AND side=? AND entry_ts>=? ORDER BY entry_ts DESC LIMIT 1`)
                .bind(c.coin,c.side,now-SWING_DEDUPE_MS).first();
              if(prior) return {recorded:false,reason:"4H_DEDUPE",existing_id:prior.id};
              const tf=c.timeframes;
              const r:any=await env.DB.prepare(`
                INSERT INTO swing_research_signals(
                  coin,side,entry_ts,entry_datetime,entry_price,swing_score,agreement_count,
                  score_15m,score_30m,score_1h,score_4h,dir_15m,dir_30m,dir_1h,dir_4h,
                  max_price,min_price,last_price,last_update_ts
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) RETURNING id
              `).bind(c.coin,c.side,now,new Date(now).toISOString(),c.price,c.score,c.agreement,
                swingTfSigned(tf["15m"]),swingTfSigned(tf["30m"]),swingTfSigned(tf["1h"]),swingTfSigned(tf["4h"]),
                tf["15m"].direction,tf["30m"].direction,tf["1h"].direction,tf["4h"].direction,
                c.price,c.price,c.price,now).first();
              return {recorded:true,id:r?.id??null,coin:c.coin,side:c.side,score:c.score,price:c.price};
            }

            function replaySwingExitModel(x:any,a:any[],modelId:string,tp:number|null,sl:number|null,progressive=false):any{
              const entry=Number(x.entry_price), endTs=Number(x.entry_ts)+24*60*60_000;
              let stage=0, activeStop=progressive?-SWING_PROGRESSIVE_INITIAL_SL:(sl!=null?-sl:null);
              let mfe=-Infinity,mae=Infinity,last:any=null;
              for(const z of a){
                const ts=Number(z.ts), p=Number(z.price); if(!Number.isFinite(p)||p<=0||ts>endTs) continue;
                last=z; const r=directionalReturnPct(x.side,entry,p); mfe=Math.max(mfe,r); mae=Math.min(mae,r);
                if(progressive){
                  // Snapshot-order simulation: advance protection first when a sampled price reaches a milestone.
                  // Intraminute ordering cannot be reconstructed from minute snapshots.
                  while(stage<SWING_PROGRESSIVE_STEPS.length && r>=SWING_PROGRESSIVE_STEPS[stage].trigger){
                    activeStop=SWING_PROGRESSIVE_STEPS[stage].stop; stage++;
                  }
                  if(activeStop!=null && r<=activeStop){
                    return {status:"CLOSED",reason:stage===0?"SL":"PROGRESSIVE_SL",exit_ts:ts,exit_price:p,exit_return_pct:round(r,4),mfe:round(mfe,4),mae:round(mae,4),stage,active_stop_pct:activeStop};
                  }
                } else {
                  if(tp!=null && r>=tp) return {status:"CLOSED",reason:"TP",exit_ts:ts,exit_price:p,exit_return_pct:round(r,4),mfe:round(mfe,4),mae:round(mae,4),stage:0,active_stop_pct:activeStop};
                  if(sl!=null && r<=-sl) return {status:"CLOSED",reason:"SL",exit_ts:ts,exit_price:p,exit_return_pct:round(r,4),mfe:round(mfe,4),mae:round(mae,4),stage:0,active_stop_pct:activeStop};
                }
              }
              const complete=Date.now()>=endTs;
              const lr=last?directionalReturnPct(x.side,entry,Number(last.price)):0;
              return {status:complete?"CLOSED":"TRACKING",reason:complete?"TIME":null,exit_ts:complete&&last?Number(last.ts):null,exit_price:complete&&last?Number(last.price):null,exit_return_pct:complete?round(lr,4):null,mfe:Number.isFinite(mfe)?round(mfe,4):0,mae:Number.isFinite(mae)?round(mae,4):0,stage,active_stop_pct:activeStop};
            }

            async function updateSwingExitModels(env:Env,x:any,a:any[]):Promise<void>{
              const defs:any[]=[...SWING_EXIT_MODELS.map(m=>({id:m.id,tp:m.tp,sl:m.sl,progressive:false})),{id:"P_PROGRESSIVE",tp:null,sl:null,progressive:true}];
              for(const d of defs){
                const r=replaySwingExitModel(x,a,d.id,d.tp,d.sl,d.progressive);
                await env.DB.prepare(`INSERT INTO swing_exit_model_shadow(signal_id,model_id,coin,side,entry_ts,entry_price,status,exit_reason,exit_ts,exit_price,exit_return_pct,mfe_pct,mae_pct,progressive_stage,active_stop_pct,last_update_ts,updated_at)
                  VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,CURRENT_TIMESTAMP)
                  ON CONFLICT(signal_id,model_id) DO UPDATE SET status=excluded.status,exit_reason=excluded.exit_reason,exit_ts=excluded.exit_ts,exit_price=excluded.exit_price,exit_return_pct=excluded.exit_return_pct,mfe_pct=excluded.mfe_pct,mae_pct=excluded.mae_pct,progressive_stage=excluded.progressive_stage,active_stop_pct=excluded.active_stop_pct,last_update_ts=excluded.last_update_ts,updated_at=CURRENT_TIMESTAMP`)
                  .bind(x.id,d.id,x.coin,x.side,x.entry_ts,x.entry_price,r.status,r.reason,r.exit_ts,r.exit_price,r.exit_return_pct,r.mfe,r.mae,r.stage,r.active_stop_pct,Date.now()).run();
              }
            }

            async function updateSwingOutcomes(env:Env):Promise<void>{
              if(!env.DB) return;
              await ensureSwingResearchTables(env);
              // V1.11.60: index-friendly bounded incremental SWING research updates.
              // A pending signal is re-evaluated at most every 15 minutes; completed signals are untouched.
              const now=Date.now();
              const q:any=await env.DB.prepare(`SELECT * FROM swing_research_signals
                WHERE outcome_complete=0 AND (last_update_ts IS NULL OR last_update_ts<=?)
                ORDER BY COALESCE(last_update_ts,0) ASC LIMIT 40`)
                .bind(now-SWING_SCAN_MS).all();
              const rows:any[]=q?.results??[];
              for(const x of rows){
                const end=Math.min(now,Number(x.entry_ts)+24*60*60_000);
                const snaps:any=await env.DB.prepare(`SELECT ts,price FROM market_snapshots WHERE coin=? AND ts>=? AND ts<=? ORDER BY ts ASC LIMIT 2000`)
                  .bind(x.coin,x.entry_ts,end).all();
                const a:any[]=snaps?.results??[];
                if(!a.length) continue;
                let mfe=-Infinity,mae=Infinity,maxP=Number(x.entry_price),minP=Number(x.entry_price);
                for(const z of a){ const p=Number(z.price); if(!Number.isFinite(p)||p<=0) continue; const d=directionalReturnPct(x.side,Number(x.entry_price),p); mfe=Math.max(mfe,d); mae=Math.min(mae,d); maxP=Math.max(maxP,p); minP=Math.min(minP,p); }
                const vals:any={};
                for(const h of SWING_HORIZONS_H){
                  const target=Number(x.entry_ts)+h*60*60_000;
                  if(now<target) { vals[h]=null; continue; }
                  let best:any=null,dist=Infinity;
                  for(const z of a){ const d=Math.abs(Number(z.ts)-target); if(d<=120000&&d<dist){best=z;dist=d;} }
                  vals[h]=best?round(directionalReturnPct(x.side,Number(x.entry_price),Number(best.price)),4):null;
                }
                await updateSwingExitModels(env,x,a);
                const done=now>=Number(x.entry_ts)+24*60*60_000;
                await env.DB.prepare(`UPDATE swing_research_signals SET return_1h_pct=?,return_2h_pct=?,return_4h_pct=?,return_8h_pct=?,return_12h_pct=?,return_24h_pct=?,mfe_pct=?,mae_pct=?,max_price=?,min_price=?,last_price=?,last_update_ts=?,status=?,outcome_complete=?,updated_at=CURRENT_TIMESTAMP WHERE id=?`)
                  .bind(vals[1],vals[2],vals[4],vals[8],vals[12],vals[24],Number.isFinite(mfe)?round(mfe,4):0,Number.isFinite(mae)?round(mae,4):0,maxP,minP,Number(a[a.length-1].price),now,done?"COMPLETE":"TRACKING",done?1:0,x.id).run();
              }
            }

            async function runSwingResearch(env:Env,force=false):Promise<any>{
              if(!env.DB) return {success:false,error:"D1_NOT_BOUND"};
              await ensureSwingResearchTables(env);
              const now=Date.now();
              const st:any=await env.DB.prepare(`SELECT value FROM swing_research_state WHERE key='last_scan_ts'`).first();
              const last=Number(st?.value??0);
              if(!force && now-last<SWING_SCAN_MS) return {success:true,scanned:false,reason:"15M_SCAN_INTERVAL",next_in_ms:SWING_SCAN_MS-(now-last)};
              await updateSwingOutcomes(env);
              const settled=await Promise.allSettled(TRACKED_COINS.map(async coin=>{const c=await buildSwingCandidate(coin);const rec=await recordSwingCandidate(env,c);return {coin,candidate:{side:c.side,score:c.score,agreement:c.agreement,qualifies:c.qualifies},record:rec};}));
              await env.DB.prepare(`INSERT INTO swing_research_state(key,value,updated_at) VALUES('last_scan_ts',?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at`).bind(String(now),now).run();
              return {success:true,scanned:true,mode:"SWING_RESEARCH_ONLY",trading:"NO_SWING_ORDERS",results:settled.map((r:any)=>r.status==="fulfilled"?r.value:{error:String(r.reason)})};
            }


            // ============================================================
            // V1.11.1 FAST + SWING PULLBACK / ENTRY-RETEST SHADOW
            // RESEARCH ONLY. Replays existing minute market_snapshots so it can
            // backfill already-open research signals (including SWING #1).
            // No live order, TP, SL, progressive stage or execution change.
            // ============================================================
            const FAST_PULLBACK_LEVELS = [0.15,0.25,0.35,0.50] as const;
            const SWING_PULLBACK_LEVELS = [0.25,0.50,0.75,1.00,1.50,2.00,3.00,5.00] as const;

            async function ensurePullbackRetestTable(env:Env):Promise<void>{
              if(!env.DB) return;
              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS pullback_retest_shadow (
                  source TEXT NOT NULL,
                  source_id INTEGER NOT NULL,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  entry_ts INTEGER NOT NULL,
                  entry_price REAL NOT NULL,
                  horizon_ts INTEGER NOT NULL,
                  milestone_pct REAL NOT NULL,
                  milestone_hit INTEGER NOT NULL DEFAULT 0,
                  milestone_hit_ts INTEGER,
                  milestone_hit_price REAL,
                  best_run_pct REAL NOT NULL DEFAULT 0,
                  best_run_ts INTEGER,
                  deepest_pullback_pct REAL,
                  deepest_pullback_price REAL,
                  deepest_pullback_ts INTEGER,
                  pullback_from_best_pct REAL,
                  entry_retest INTEGER NOT NULL DEFAULT 0,
                  entry_retest_ts INTEGER,
                  entry_retest_price REAL,
                  entry_crossed_against INTEGER NOT NULL DEFAULT 0,
                  post_retest_best_run_pct REAL,
                  post_retest_best_run_ts INTEGER,
                  recovered_milestone_after_retest INTEGER NOT NULL DEFAULT 0,
                  completed INTEGER NOT NULL DEFAULT 0,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  PRIMARY KEY(source,source_id,milestone_pct)
                )
              `).run();
              await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_pullback_source ON pullback_retest_shadow(source,source_id)`).run();
              await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_pullback_coin ON pullback_retest_shadow(coin,entry_ts DESC)`).run();
            }

            function pullbackLevelKey(x:number):string { return x.toFixed(2); }

            async function replayPullbackOne(
              env:Env, source:string, sourceId:number, coin:string, side:string,
              entryTs:number, entryPrice:number, horizonTs:number, levels:readonly number[]
            ):Promise<void>{
              if(!env.DB || !entryPrice || !Number.isFinite(entryPrice)) return;
              const end=Math.min(Date.now(),horizonTs);
              const r:any=await env.DB.prepare(`
                SELECT ts,price FROM market_snapshots
                WHERE coin=? AND ts>=? AND ts<=?
                ORDER BY ts ASC LIMIT 5000
              `).bind(coin,entryTs,end).all();
              const snaps:any[]=r?.results??[];
              if(!snaps.length) return;
              const pts=snaps.map(z=>({ts:Number(z.ts),price:Number(z.price),ret:directionalReturnPct(side,entryPrice,Number(z.price))}))
                .filter(z=>Number.isFinite(z.price)&&z.price>0&&Number.isFinite(z.ret));
              if(!pts.length) return;
              for(const level of levels){
                const hitIndex=pts.findIndex(z=>z.ret>=level);
                let hit=0,hitTs:any=null,hitPrice:any=null,bestRun=0,bestRunTs:any=null;
                let deepest:any=null,deepestPrice:any=null,deepestTs:any=null,pullbackFromBest:any=null;
                let entryRetest=0,retestTs:any=null,retestPrice:any=null,crossedAgainst=0;
                let postRetestBest:any=null,postRetestBestTs:any=null,recovered=0;
                if(hitIndex>=0){
                  hit=1; hitTs=pts[hitIndex].ts; hitPrice=pts[hitIndex].price;
                  let peak=-Infinity,peakTs:any=null;
                  for(let i=0;i<=hitIndex;i++){ if(pts[i].ret>peak){peak=pts[i].ret;peakTs=pts[i].ts;} }
                  bestRun=peak; bestRunTs=peakTs;
                  let runningPeak=peak;
                  let maxSequentialPullback=0;
                  for(let i=hitIndex;i<pts.length;i++){
                    const z=pts[i];
                    if(z.ret>runningPeak) runningPeak=z.ret;
                    maxSequentialPullback=Math.max(maxSequentialPullback,runningPeak-z.ret);
                    if(z.ret>bestRun){bestRun=z.ret;bestRunTs=z.ts;}
                    if(deepest===null || z.ret<deepest){deepest=z.ret;deepestPrice=z.price;deepestTs=z.ts;}
                    if(!entryRetest && z.ret<=0){entryRetest=1;retestTs=z.ts;retestPrice=z.price;}
                    if(z.ret<0) crossedAgainst=1;
                  }
                  pullbackFromBest=maxSequentialPullback;
                  if(entryRetest){
                    for(const z of pts){
                      if(z.ts<Number(retestTs)) continue;
                      if(postRetestBest===null || z.ret>postRetestBest){postRetestBest=z.ret;postRetestBestTs=z.ts;}
                    }
                    recovered=postRetestBest!==null && postRetestBest>=level ? 1:0;
                  }
                } else {
                  for(const z of pts){ if(z.ret>bestRun){bestRun=z.ret;bestRunTs=z.ts;} }
                }
                await env.DB.prepare(`
                  INSERT INTO pullback_retest_shadow(
                    source,source_id,coin,side,entry_ts,entry_price,horizon_ts,milestone_pct,
                    milestone_hit,milestone_hit_ts,milestone_hit_price,best_run_pct,best_run_ts,
                    deepest_pullback_pct,deepest_pullback_price,deepest_pullback_ts,pullback_from_best_pct,
                    entry_retest,entry_retest_ts,entry_retest_price,entry_crossed_against,
                    post_retest_best_run_pct,post_retest_best_run_ts,recovered_milestone_after_retest,completed,updated_at
                  ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,CURRENT_TIMESTAMP)
                  ON CONFLICT(source,source_id,milestone_pct) DO UPDATE SET
                    milestone_hit=excluded.milestone_hit,milestone_hit_ts=excluded.milestone_hit_ts,
                    milestone_hit_price=excluded.milestone_hit_price,best_run_pct=excluded.best_run_pct,
                    best_run_ts=excluded.best_run_ts,deepest_pullback_pct=excluded.deepest_pullback_pct,
                    deepest_pullback_price=excluded.deepest_pullback_price,deepest_pullback_ts=excluded.deepest_pullback_ts,
                    pullback_from_best_pct=excluded.pullback_from_best_pct,entry_retest=excluded.entry_retest,
                    entry_retest_ts=excluded.entry_retest_ts,entry_retest_price=excluded.entry_retest_price,
                    entry_crossed_against=excluded.entry_crossed_against,post_retest_best_run_pct=excluded.post_retest_best_run_pct,
                    post_retest_best_run_ts=excluded.post_retest_best_run_ts,recovered_milestone_after_retest=excluded.recovered_milestone_after_retest,
                    completed=excluded.completed,updated_at=CURRENT_TIMESTAMP
                `).bind(source,sourceId,coin,side,entryTs,entryPrice,horizonTs,level,
                  hit,hitTs,hitPrice,round(bestRun,4),bestRunTs,
                  deepest===null?null:round(deepest,4),deepestPrice,deepestTs,pullbackFromBest===null?null:round(pullbackFromBest,4),
                  entryRetest,retestTs,retestPrice,crossedAgainst,
                  postRetestBest===null?null:round(postRetestBest,4),postRetestBestTs,recovered,Date.now()>=horizonTs?1:0).run();
              }
            }

            async function updatePullbackRetestShadow(env:Env):Promise<void>{
              if(!env.DB) return;
              await ensurePullbackRetestTable(env);
              const now=Date.now();
              const fast:any=await env.DB.prepare(`
                SELECT id,coin,side,crossing_ts entry_ts,crossing_price entry_price
                FROM signal_65_crossings
                WHERE crossing_ts>=? ORDER BY crossing_ts DESC LIMIT 300
              `).bind(now-30*60_000).all();
              for(const x of (fast?.results??[])){
                await replayPullbackOne(env,"FAST",Number(x.id),x.coin,x.side,Number(x.entry_ts),Number(x.entry_price),Number(x.entry_ts)+30*60_000,FAST_PULLBACK_LEVELS);
              }
              await ensureSwingResearchTables(env);
              const swing:any=await env.DB.prepare(`
                SELECT id,coin,side,entry_ts,entry_price FROM swing_research_signals
                WHERE entry_ts>=? ORDER BY entry_ts DESC LIMIT 300
              `).bind(now-24*60*60_000).all();
              for(const x of (swing?.results??[])){
                await replayPullbackOne(env,"SWING",Number(x.id),x.coin,x.side,Number(x.entry_ts),Number(x.entry_price),Number(x.entry_ts)+24*60*60_000,SWING_PULLBACK_LEVELS);
              }
            }

            async function pullbackRetestStatus(env:Env,sourceFilter?:string):Promise<any>{
              if(!env.DB) return {success:false,error:"D1_NOT_BOUND"};
              await updatePullbackRetestShadow(env);
              const src=(sourceFilter??"").toUpperCase();
              const where=src==="FAST"||src==="SWING"?"WHERE source=?":"";
              const q:any=src==="FAST"||src==="SWING"
                ? await env.DB.prepare(`SELECT * FROM pullback_retest_shadow ${where} ORDER BY entry_ts DESC,source_id DESC,milestone_pct ASC LIMIT 1000`).bind(src).all()
                : await env.DB.prepare(`SELECT * FROM pullback_retest_shadow ORDER BY entry_ts DESC,source_id DESC,milestone_pct ASC LIMIT 1000`).all();
              const rows:any[]=q?.results??[];
              const hit=rows.filter(x=>Number(x.milestone_hit)===1);
              const retest=hit.filter(x=>Number(x.entry_retest)===1);
              const recovered=retest.filter(x=>Number(x.recovered_milestone_after_retest)===1);
              return {success:true,worker:"cryptobot",version:VERSION,mode:"PULLBACK_ENTRY_RETEST_SHADOW",trading:"REAL_TRADING_UNCHANGED",
                methodology:{FAST:{horizon:"30m",levels_pct:FAST_PULLBACK_LEVELS},SWING:{horizon:"24h",levels_pct:SWING_PULLBACK_LEVELS},
                  meaning:"After first reaching each favorable milestone, track deepest later directional return, whether original Entry is retested/crossed, and whether the same milestone is recovered after the retest.",
                  source:"market_snapshots",limitation:"Minute snapshots can miss intraminute touches; WS tick shadow remains the higher-resolution source for FAST."},
                summary:{rows:rows.length,milestones_hit:hit.length,entry_retests_after_hit:retest.length,recovered_same_milestone_after_retest:recovered.length},rows};
            }


            // ============================================================
            // V1.11.2 INVERSE DIRECTION SHADOW — RESEARCH ONLY
            // For every FAST >=65 crossing, replay the exact same entry time
            // and entry price in BOTH the signal direction and the opposite
            // direction. No exchange action and no live-strategy changes.
            // Minute snapshots are used so intraminute touches can be missed.
            // ============================================================
            const INVERSE_TP_PCT = 0.50;
            const INVERSE_SL_PCT = 0.15;
            const INVERSE_HORIZON_MS = 30 * 60_000;

            function oppositeSide(side:string):"LONG"|"SHORT" {
              return String(side).toUpperCase()==="LONG" ? "SHORT" : "LONG";
            }

            function replayDirectionPath(side:string,entryPrice:number,entryTs:number,pts:any[]):any {
              let mfe=-Infinity,mae=Infinity,firstBarrier="TIME",firstBarrierTs:any=null,firstBarrierPrice:any=null;
              let exitRet:any=null,ret30:any=null,last:any=null;
              for(const z of pts){
                const p=Number(z.price),ts=Number(z.ts);
                if(!Number.isFinite(p)||p<=0||!Number.isFinite(ts)) continue;
                const r=directionalReturnPct(side,entryPrice,p);
                if(!Number.isFinite(r)) continue;
                last={ts,price:p,ret:r};
                mfe=Math.max(mfe,r); mae=Math.min(mae,r);
                if(firstBarrier==="TIME"){
                  if(r>=INVERSE_TP_PCT){ firstBarrier="TP"; firstBarrierTs=ts; firstBarrierPrice=p; exitRet=INVERSE_TP_PCT; }
                  else if(r<=-INVERSE_SL_PCT){ firstBarrier="SL"; firstBarrierTs=ts; firstBarrierPrice=p; exitRet=-INVERSE_SL_PCT; }
                }
              }
              if(last){ ret30=round(last.ret,4); }
              if(firstBarrier==="TIME") exitRet=ret30;
              return {
                side,first_barrier:firstBarrier,first_barrier_ts:firstBarrierTs,first_barrier_price:firstBarrierPrice,
                sampled_exit_return_pct:exitRet===null?null:round(exitRet,4),
                return_30m_pct:ret30,
                mfe_pct:Number.isFinite(mfe)?round(mfe,4):null,
                mae_pct:Number.isFinite(mae)?round(mae,4):null,
                samples:pts.length
              };
            }

            async function inverseDirectionShadow(env:Env,limit=300):Promise<any>{
              if(!env.DB) return {success:false,error:"D1_NOT_BOUND"};
              const safeLimit=Math.max(1,Math.min(1000,Math.floor(limit||300)));
              const q:any=await env.DB.prepare(`
                SELECT id,coin,side,crossing_ts,crossing_price,crossing_score,outcome_complete
                FROM signal_65_crossings
                WHERE crossing_price IS NOT NULL AND crossing_price>0
                ORDER BY crossing_ts DESC LIMIT ?
              `).bind(safeLimit).all();
              const rows:any[]=q?.results??[];
              const trades:any[]=[];
              const now=Date.now();
              for(const x of rows){
                const entryTs=Number(x.crossing_ts),entryPrice=Number(x.crossing_price);
                const end=Math.min(now,entryTs+INVERSE_HORIZON_MS);
                const sr:any=await env.DB.prepare(`
                  SELECT ts,price FROM market_snapshots
                  WHERE coin=? AND ts>=? AND ts<=?
                  ORDER BY ts ASC LIMIT 1000
                `).bind(x.coin,entryTs,end).all();
                const pts:any[]=(sr?.results??[]).filter((z:any)=>Number.isFinite(Number(z.ts))&&Number.isFinite(Number(z.price))&&Number(z.price)>0);
                if(!pts.length) continue;
                const originalSide=String(x.side).toUpperCase();
                const inverseSide=oppositeSide(originalSide);
                const original=replayDirectionPath(originalSide,entryPrice,entryTs,pts);
                const inverse=replayDirectionPath(inverseSide,entryPrice,entryTs,pts);
                trades.push({
                  crossing_id:x.id,coin:x.coin,signal_score:x.crossing_score,entry_ts:entryTs,entry_price:entryPrice,
                  signal_side:originalSide,inverse_side:inverseSide,
                  complete:now>=entryTs+INVERSE_HORIZON_MS,
                  original,inverse,
                  sampled_difference_pct:(original.sampled_exit_return_pct!==null&&inverse.sampled_exit_return_pct!==null)
                    ?round(Number(inverse.sampled_exit_return_pct)-Number(original.sampled_exit_return_pct),4):null
                });
              }
              const complete=trades.filter(t=>t.complete);
              const summarize=(key:"original"|"inverse")=>{
                const a=complete.map(t=>t[key]);
                const avg=(field:string)=>{const v=a.map(z=>Number(z?.[field])).filter(Number.isFinite);return v.length?round(v.reduce((p,c)=>p+c,0)/v.length,4):null;};
                return {
                  trades:a.length,
                  tp_first:a.filter(z=>z.first_barrier==="TP").length,
                  sl_first:a.filter(z=>z.first_barrier==="SL").length,
                  time:a.filter(z=>z.first_barrier==="TIME").length,
                  avg_sampled_exit_return_pct:avg("sampled_exit_return_pct"),
                  avg_mfe_pct:avg("mfe_pct"),avg_mae_pct:avg("mae_pct"),avg_return_30m_pct:avg("return_30m_pct")
                };
              };
              const bySignalSide=(signalSide:string)=>{
                const a=complete.filter(t=>t.signal_side===signalSide);
                const pack=(key:"original"|"inverse")=>({
                  trades:a.length,tp_first:a.filter(t=>t[key].first_barrier==="TP").length,
                  sl_first:a.filter(t=>t[key].first_barrier==="SL").length,time:a.filter(t=>t[key].first_barrier==="TIME").length,
                  avg_sampled_exit_return_pct:(()=>{const v=a.map(t=>Number(t[key].sampled_exit_return_pct)).filter(Number.isFinite);return v.length?round(v.reduce((p,c)=>p+c,0)/v.length,4):null;})()
                });
                return {signal_side:signalSide,original:pack("original"),inverse:pack("inverse")};
              };
              return {
                success:true,worker:"cryptobot",version:VERSION,mode:"INVERSE_DIRECTION_SHADOW_READ_ONLY",
                trading:"REAL_TRADING_UNCHANGED__NO_INVERSE_ORDERS",
                methodology:{
                  cohort:"FAST >=65 signal_65_crossings",
                  entry:"same crossing timestamp and crossing price for original and inverse",
                  original:"signal direction",inverse:"exact opposite direction",
                  horizon_minutes:30,tp_pct:INVERSE_TP_PCT,sl_pct:INVERSE_SL_PCT,
                  barrier_rule:"first sampled TP +0.50% versus sampled SL -0.15%; otherwise TIME at last available sample",
                  source:"market_snapshots",
                  limitation:"Minute snapshots can miss intraminute TP/SL touches. This is research evidence, not an executable/live P&L reconstruction; fees, slippage, partial TP and progressive runner are intentionally excluded from the simple direction comparison."
                },
                summary:{complete:complete.length,tracking:trades.length-complete.length,original:summarize("original"),inverse:summarize("inverse"),by_signal_side:[bySignalSide("LONG"),bySignalSide("SHORT")]},
                trades
              };
            }

            async function swingResearchStatus(env:Env):Promise<any>{
              if(!env.DB) return {success:false,error:"D1_NOT_BOUND"};
              // Read-only status must not replay 24h snapshots on every dashboard refresh.
              await ensureSwingResearchTables(env);
              const q:any=await env.DB.prepare(`SELECT * FROM swing_research_signals ORDER BY entry_ts DESC LIMIT 200`).all();
              const rows:any[]=q?.results??[];
              const complete=rows.filter(x=>Number(x.outcome_complete)===1);
              const avg=(key:string)=>{const v=complete.map(x=>Number(x[key])).filter(Number.isFinite);return v.length?round(v.reduce((a,b)=>a+b,0)/v.length,4):null;};
              const mq:any=await env.DB.prepare(`SELECT model_id,status,exit_reason,exit_return_pct,coin,side,signal_id,progressive_stage,active_stop_pct FROM swing_exit_model_shadow ORDER BY signal_id DESC,model_id ASC`).all();
              const mr:any[]=mq?.results??[];
              const modelIds=[...SWING_EXIT_MODELS.map(x=>x.id),"P_PROGRESSIVE"];
              const exit_models=modelIds.map(id=>{const a=mr.filter(x=>x.model_id===id),closed=a.filter(x=>x.status==="CLOSED"),vals=closed.map(x=>Number(x.exit_return_pct)).filter(Number.isFinite);return {model_id:id,signals:a.length,tracking:a.length-closed.length,closed:closed.length,tp:closed.filter(x=>x.exit_reason==="TP").length,sl:closed.filter(x=>x.exit_reason==="SL").length,progressive_sl:closed.filter(x=>x.exit_reason==="PROGRESSIVE_SL").length,time:closed.filter(x=>x.exit_reason==="TIME").length,avg_exit_return_pct:vals.length?round(vals.reduce((u,v)=>u+v,0)/vals.length,4):null,positive:vals.filter(v=>v>0).length,negative:vals.filter(v=>v<0).length};});
              return {success:true,worker:"cryptobot",version:VERSION,mode:"SWING_RESEARCH_ONLY",trading:"FAST_LIVE_UNCHANGED__SWING_NO_ORDERS",
                methodology:{timeframes:["15m","30m","1h","4h"],weights:{"15m":0.15,"30m":0.20,"1h":0.30,"4h":0.35},entry_score:SWING_ENTRY_SCORE,min_direction_agreement:"3 of 4",dedupe_hours:4,horizon_hours:[1,2,4,8,12,24],source:"Hyperliquid closed candles + existing market_snapshots forward tracking",exit_model_shadow:{fixed:SWING_EXIT_MODELS,progressive:{initial_sl_pct:SWING_PROGRESSIVE_INITIAL_SL,steps:SWING_PROGRESSIVE_STEPS,max_hold_hours:24},barrier_rule:"first sampled touch in market_snapshots; minute sampling can miss intraminute ordering"},note:"research only; no exchange action; FAST LIVE unchanged"},
                exit_models,
                summary:{signals:rows.length,tracking:rows.length-complete.length,complete:complete.length,avg_return_1h_pct:avg("return_1h_pct"),avg_return_2h_pct:avg("return_2h_pct"),avg_return_4h_pct:avg("return_4h_pct"),avg_return_8h_pct:avg("return_8h_pct"),avg_return_12h_pct:avg("return_12h_pct"),avg_return_24h_pct:avg("return_24h_pct"),avg_mfe_pct:avg("mfe_pct"),avg_mae_pct:avg("mae_pct")},signals:rows};
            }

            async function researchTrackingStatus(env: Env): Promise<any> {
              const a15=await real15mAlignmentAnalysis(env);
              let sl:any=null;
              try { sl=await initialSlForwardShadowReport(env); } catch(e:any) {
                sl={success:false,error:e?.message??String(e)};
              }
              return {
                success:true,worker:"cryptobot",version:VERSION,
                mode:"RESEARCH_TRACKING_STATUS",
                trading:"REAL_TRADING_UNCHANGED",
                tracking:[
                  {
                    id:"INITIAL_SL_ENTRY_REPLAY",
                    status:"ACTIVE",
                    endpoint:"/live-sl-recovery-analysis",
                    tests:["SL 0.15","SL 0.20","SL 0.25","SL 0.30","SL 0.40"],
                    source:"market_snapshots",
                    note:"minute replay; keep as historical comparison"
                  },
                  {
                    id:"15M_ALIGNMENT",
                    status:"ACTIVE",
                    endpoint:"/15m-alignment-analysis",
                    source:"crossing_diagnostics + real execution ledger",
                    groups:["ALIGNED","OPPOSED","NEUTRAL"],
                    note:"observation only; does not filter live entries"
                  },
                  {
                    id:"WS_TICK_SL_SHADOW",
                    status:"ACTIVE",
                    endpoint:"/progressive-monitor/shadow-status",
                    tests:["SL 0.15","SL 0.20","SL 0.25","SL 0.30","SL 0.40"],
                    source:"Hyperliquid activeAssetCtx markPx",
                    note:"tick shadow starts at real entry and continues after real close until entry+30m; no real order changes"
                  },
                  {
                    id:"SWING_RESEARCH",status:"ACTIVE",endpoint:"/swing-research",
                    timeframes:["15m","30m","1h","4h"],horizons:["1h","2h","4h","8h","12h","24h"],
                    source:"Hyperliquid closed candles + market_snapshots",
                    note:"paper/shadow only; FAST LIVE and real execution unchanged"
                  },
                  {
                    id:"INVERSE_DIRECTION_SHADOW",status:"ACTIVE",endpoint:"/inverse-direction-shadow",
                    tests:["SIGNAL DIRECTION","EXACT OPPOSITE DIRECTION"],
                    horizon:"30m",tp_pct:0.50,sl_pct:0.15,source:"market_snapshots",
                    note:"research only; same entry time/price, opposite side; no inverse real orders"
                  },
                  {
                    id:"PULLBACK_ENTRY_RETEST",status:"ACTIVE",endpoint:"/pullback-retest-shadow",
                    filters:["?source=FAST","?source=SWING"],
                    fast_levels_pct:[0.15,0.25,0.35,0.50],swing_levels_pct:[0.25,0.50,0.75,1.00,1.50,2.00,3.00,5.00],
                    source:"market_snapshots",
                    note:"research-only: after a favorable run, tracks pullback depth, Entry retest/cross, and recovery after retest"
                  }
                ],
                current:{
                  sl_shadow_summary:sl?.entry_based_counterfactual?.summary??null,
                  alignment_15m_summary:a15?.summary??null
                },
                next:"Collect WS tick shadow + inverse-direction comparison + pullback/Entry-retest paths + 15m context + SWING research; do not change FAST LIVE from research-only data prematurely."
              };
            }

            async function getOpenPaperTrade(
              env: Env,
              coin: string
            ): Promise<any | null> {
              if (!env.DB) return null;
              await ensurePaperTables(env);

              const row = await env.DB.prepare(`
                SELECT *
                FROM paper_trades
                WHERE coin = ? AND status = 'OPEN'
                ORDER BY entry_ts DESC
                LIMIT 1
              `).bind(coin).first();

              return row ?? null;
            }

            async function openPaperTrade(
              env: Env,
              signal: any,
              finalSignal?: any
            ): Promise<any> {
              await ensurePaperTables(env);

              const existing = await getOpenPaperTrade(env, signal.coin);
              if (existing) {
                return {
                  opened: false,
                  reason: "OPEN_TRADE_ALREADY_EXISTS",
                  trade_id: existing.id,
                };
              }

              const marketSigned = Number(
                signal.market?.signed_score ?? 0
              );

              const finalSigned = Number(
                finalSignal?.final?.signed_score ??
                marketSigned
              );

              const score = Math.abs(finalSigned);
              const side = finalSigned >= 0 ? "LONG" : "SHORT";

              if (score < PAPER_ENTRY_SCORE) {
                return {
                  opened: false,
                  reason: "SCORE_BELOW_ENTRY_THRESHOLD",
                  score: round(score),
                  required: PAPER_ENTRY_SCORE,
                };
              }

              // V1.9.29: the old `abs(finalSigned)` duplicated the >=65 score
              // check and could never fail a 20-point gap threshold. Use the
              // independently computed 1m/5m chart LONG-vs-SHORT separation.
              // PAPER ONLY — live >=65 execution remains unchanged.
              const chartLong = Number(signal?.chart?.final?.long_score ?? 0);
              const chartShort = Number(signal?.chart?.final?.short_score ?? 0);
              const finalGap = Math.abs(chartLong - chartShort);

              if (finalGap < PAPER_MIN_SCORE_GAP) {
                return {
                  opened: false,
                  reason: "SCORE_GAP_TOO_SMALL",
                  required_gap: PAPER_MIN_SCORE_GAP,
                };
              }

              const price = Number(signal.price ?? 0);
              if (!Number.isFinite(price) || price <= 0) {
                return {
                  opened: false,
                  reason: "INVALID_ENTRY_PRICE",
                };
              }

              const levels = paperLevels(side, price);
              const now = Date.now();

              const result = await env.DB.prepare(`
                INSERT INTO paper_trades (
                  coin, side, status,
                  entry_ts, entry_datetime, entry_price,
                  entry_score, entry_market_status,
                  chart_signed,
                  order_flow_raw_signed,
                  order_flow_persistent_signed,
                  oi_change_signed,
                  funding_premium_signed,
                  history_mode,
                  news_signed,
                  final_signed,
                  tp_price, sl_price,
                  max_hold_minutes,
                  max_price, min_price
                ) VALUES (
                  ?, ?, 'OPEN',
                  ?, ?, ?,
                  ?, ?,
                  ?, ?, ?, ?, ?, ?,
                  ?, ?,
                  ?, ?, ?,
                  ?, ?
                )
              `).bind(
                signal.coin,
                side,
                now,
                new Date(now).toISOString(),
                price,
                score,
                signal.market?.status ?? null,
                signal.market?.components?.chart_signed ?? null,
                signal.market?.components?.order_flow_raw_signed ?? null,
                signal.market?.components?.order_flow_persistent_signed ?? null,
                signal.market?.components?.oi_change_signed ?? null,
                signal.market?.components?.funding_premium_signed ?? null,
                finalSignal?.final?.mode
                  ? `${signal.market?.weights?.mode ?? "UNKNOWN"}|FINAL:${finalSignal.final.mode}`
                  : signal.market?.weights?.mode ?? null,
                finalSignal?.news_x?.signed_score ?? null,
                finalSigned,
                levels.tp,
                levels.sl,
                PAPER_MAX_HOLD_MINUTES,
                price,
                price
              ).run();

              return {
                opened: true,
                trade_id:
                  result?.meta?.last_row_id ??
                  result?.meta?.lastRowId ??
                  null,
                coin: signal.coin,
                side,
                entry_price: round(price),
                score: round(score),
                tp_price: round(levels.tp),
                sl_price: round(levels.sl),
                max_hold_minutes: PAPER_MAX_HOLD_MINUTES,
              };
            }

            async function updatePaperTrade(
              env: Env,
              trade: any,
              currentPrice: number
            ): Promise<any> {
              const now = Date.now();
              const side = String(trade.side);
              const entry = Number(trade.entry_price);
              const currentReturn = paperReturnPct(
                side,
                entry,
                currentPrice
              );

              const oldMfe = Number(trade.mfe_pct ?? 0);
              const oldMae = Number(trade.mae_pct ?? 0);

              const mfe = Math.max(oldMfe, currentReturn);
              const mae = Math.min(oldMae, currentReturn);

              const maxPrice = Math.max(
                Number(trade.max_price ?? entry),
                currentPrice
              );
              const minPrice = Math.min(
                Number(trade.min_price ?? entry),
                currentPrice
              );

              const ageMinutes =
                (now - Number(trade.entry_ts)) / 60_000;

              let exitReason: string | null = null;

              if (side === "LONG") {
                if (currentPrice >= Number(trade.tp_price)) {
                  exitReason = "TAKE_PROFIT";
                } else if (currentPrice <= Number(trade.sl_price)) {
                  exitReason = "STOP_LOSS";
                }
              } else {
                if (currentPrice <= Number(trade.tp_price)) {
                  exitReason = "TAKE_PROFIT";
                } else if (currentPrice >= Number(trade.sl_price)) {
                  exitReason = "STOP_LOSS";
                }
              }

              if (
                !exitReason &&
                ageMinutes >= Number(trade.max_hold_minutes)
              ) {
                exitReason = "TIME_EXIT";
              }

              if (!exitReason) {
                await env.DB.prepare(`
                  UPDATE paper_trades
                  SET
                    mfe_pct = ?,
                    mae_pct = ?,
                    max_price = ?,
                    min_price = ?,
                    updated_at = CURRENT_TIMESTAMP
                  WHERE id = ? AND status = 'OPEN'
                `).bind(
                  mfe,
                  mae,
                  maxPrice,
                  minPrice,
                  trade.id
                ).run();

                return {
                  updated: true,
                  closed: false,
                  trade_id: trade.id,
                  current_return_pct: round(currentReturn, 4),
                  mfe_pct: round(mfe, 4),
                  mae_pct: round(mae, 4),
                  age_minutes: round(ageMinutes, 2),
                };
              }

              const gross = currentReturn;
              const feePct = PAPER_FEE_RATE_PER_SIDE * 2 * 100;
              const net = gross - feePct;
              const pnlUsd = PAPER_NOTIONAL_USD * (net / 100);

              await env.DB.prepare(`
                UPDATE paper_trades
                SET
                  status = 'CLOSED',
                  exit_ts = ?,
                  exit_datetime = ?,
                  exit_price = ?,
                  exit_reason = ?,
                  gross_return_pct = ?,
                  fee_pct = ?,
                  net_return_pct = ?,
                  pnl_usd = ?,
                  mfe_pct = ?,
                  mae_pct = ?,
                  max_price = ?,
                  min_price = ?,
                  updated_at = CURRENT_TIMESTAMP
                WHERE id = ? AND status = 'OPEN'
              `).bind(
                now,
                new Date(now).toISOString(),
                currentPrice,
                exitReason,
                gross,
                feePct,
                net,
                pnlUsd,
                mfe,
                mae,
                maxPrice,
                minPrice,
                trade.id
              ).run();

              return {
                updated: true,
                closed: true,
                trade_id: trade.id,
                exit_reason: exitReason,
                exit_price: round(currentPrice),
                gross_return_pct: round(gross, 4),
                fee_pct: round(feePct, 4),
                net_return_pct: round(net, 4),
                pnl_usd: round(pnlUsd, 4),
                mfe_pct: round(mfe, 4),
                mae_pct: round(mae, 4),
              };
            }

            async function processPaperCoin(
              env: Env,
              signal: any,
              finalSignal?: any
            ): Promise<any> {
              if (!env.DB) {
                return {
                  success: false,
                  reason: "D1_NOT_BOUND",
                };
              }

              await ensurePaperTables(env);

              const open = await getOpenPaperTrade(env, signal.coin);

              if (open) {
                return {
                  action: "UPDATE_OPEN",
                  result: await updatePaperTrade(
                    env,
                    open,
                    Number(signal.price)
                  ),
                };
              }

              return {
                action: "CHECK_ENTRY",
                result: await openPaperTrade(
                  env,
                  signal,
                  finalSignal
                ),
              };
            }

            async function paperSummary(env: Env) {
              await ensurePaperTables(env);

              const totals = await env.DB.prepare(`
                SELECT
                  COUNT(*) AS total,
                  SUM(CASE WHEN status = 'OPEN' THEN 1 ELSE 0 END) AS open,
                  SUM(CASE WHEN status = 'CLOSED' THEN 1 ELSE 0 END) AS closed,
                  SUM(CASE WHEN status = 'CLOSED' AND net_return_pct > 0 THEN 1 ELSE 0 END) AS wins,
                  SUM(CASE WHEN status = 'CLOSED' AND net_return_pct <= 0 THEN 1 ELSE 0 END) AS losses,
                  AVG(CASE WHEN status = 'CLOSED' THEN net_return_pct END) AS avg_net_return_pct,
                  SUM(CASE WHEN status = 'CLOSED' THEN pnl_usd ELSE 0 END) AS pnl_usd,
                  AVG(CASE WHEN status = 'CLOSED' THEN mfe_pct END) AS avg_mfe_pct,
                  AVG(CASE WHEN status = 'CLOSED' THEN mae_pct END) AS avg_mae_pct
                FROM paper_trades
              `).first();

              const closed = Number(totals?.closed ?? 0);
              const wins = Number(totals?.wins ?? 0);

              return {
                total: Number(totals?.total ?? 0),
                open: Number(totals?.open ?? 0),
                closed,
                wins,
                losses: Number(totals?.losses ?? 0),
                win_rate:
                  closed > 0 ? round((wins / closed) * 100, 2) : null,
                avg_net_return_pct:
                  totals?.avg_net_return_pct == null
                    ? null
                    : round(Number(totals.avg_net_return_pct), 4),
                pnl_usd: round(Number(totals?.pnl_usd ?? 0), 4),
                avg_mfe_pct:
                  totals?.avg_mfe_pct == null
                    ? null
                    : round(Number(totals.avg_mfe_pct), 4),
                avg_mae_pct:
                  totals?.avg_mae_pct == null
                    ? null
                    : round(Number(totals.avg_mae_pct), 4),
                assumptions: {
                  paper_notional_usd: PAPER_NOTIONAL_USD,
                  entry_score: PAPER_ENTRY_SCORE,
                  min_score_gap: PAPER_MIN_SCORE_GAP,
                  take_profit_pct: PAPER_TP_PCT,
                  stop_loss_pct: PAPER_SL_PCT,
                  max_hold_minutes: PAPER_MAX_HOLD_MINUTES,
                  fee_rate_per_side: PAPER_FEE_RATE_PER_SIDE,
                  fee_pct_round_trip:
                    round(PAPER_FEE_RATE_PER_SIDE * 2 * 100, 4),
                },
              };
            }


            // ============================================================
            // MARKET SIGNAL
            // ============================================================

            function chartSigned(chart: any): number {
              return clampSigned(
                Number(chart?.long_score ?? 0) -
                  Number(chart?.short_score ?? 0)
              );
            }

            function buildMarketScore(
              chart: any,
              book: any,
              derivatives: any,
              history?: any
            ) {
              const c = chartSigned(chart);

              const rawOf = clampSigned(
                Number(book?.order_flow?.signed_score ?? 0)
              );

              const persistentOf =
                history?.order_flow_persistence?.available
                  ? clampSigned(
                      Number(
                        history.order_flow_persistence.signed_score ?? rawOf
                      )
                    )
                  : rawOf;

              const oiAvailable =
                history?.oi_change?.available === true;

              const oi = oiAvailable
                ? clampSigned(
                    Number(history?.oi_change?.signed_score ?? 0)
                  )
                : 0;

              const fundingContext = clampSigned(
                Number(derivatives?.contextual_signed_score ?? 0)
              );

              // Until enough OI history exists, preserve V1.3 weights.
              // Once ΔOI becomes available, switch automatically to:
              // Chart 55 / persistent Order Flow 25 / ΔOI 15 / Funding 5.
              // V1.4.1: Do not give ΔOI the full 15% weight as soon as
              // only the 1m window becomes available.
              //
              // History maturity:
              //   no OI windows      -> OI 0%
              //   1m only            -> OI 5%
              //   1m + 5m            -> OI 10%
              //   1m + 5m + 15m      -> OI 15%
              //
              // The unused OI weight stays with Chart / persistent L2.
              const oiWindows = history?.oi_change?.windows ?? {};

              const oi1m =
                oiWindows?.["1m"]?.available === true;
              const oi5m =
                oiWindows?.["5m"]?.available === true;
              const oi15m =
                oiWindows?.["15m"]?.available === true;

              let oiMaturity = 0;

              if (oi1m) oiMaturity = 1;
              if (oi1m && oi5m) oiMaturity = 2;
              if (oi1m && oi5m && oi15m) oiMaturity = 3;

              const weights =
                oiMaturity === 3
                  ? {
                      chart: 0.55,
                      order_flow: 0.25,
                      oi_change: 0.15,
                      funding_premium: 0.05,
                    }
                  : oiMaturity === 2
                  ? {
                      chart: 0.58,
                      order_flow: 0.27,
                      oi_change: 0.10,
                      funding_premium: 0.05,
                    }
                  : oiMaturity === 1
                  ? {
                      chart: 0.61,
                      order_flow: 0.29,
                      oi_change: 0.05,
                      funding_premium: 0.05,
                    }
                  : {
                      chart: 0.65,
                      order_flow: 0.30,
                      oi_change: 0,
                      funding_premium: 0.05,
                    };

              const signed =
                c * weights.chart +
                persistentOf * weights.order_flow +
                oi * weights.oi_change +
                fundingContext * weights.funding_premium;

              const signedClamped = clampSigned(signed);

              const longScore =
                signedClamped > 0 ? clamp(signedClamped) : 0;

              const shortScore =
                signedClamped < 0
                  ? clamp(Math.abs(signedClamped))
                  : 0;

              const strength = Math.max(longScore, shortScore);
              const difference = longScore - shortScore;

              let status = "NO_TRADE";

              if (strength >= 80 && Math.abs(difference) >= 25) {
                status = "STRONG";
              } else if (strength >= 65 && Math.abs(difference) >= 20) {
                status = "WATCH";
              } else if (strength >= 50) {
                status = "WEAK";
              }

              return {
                weights: {
                  ...weights,
                  mode:
                    oiMaturity === 3
                      ? "HISTORY_FULL"
                      : oiMaturity === 2
                      ? "HISTORY_1M_5M"
                      : oiMaturity === 1
                      ? "HISTORY_1M"
                      : "HISTORY_COLLECTING",
                  oi_maturity: {
                    level: oiMaturity,
                    available_windows: {
                      "1m": oi1m,
                      "5m": oi5m,
                      "15m": oi15m,
                    },
                  },
                },

                components: {
                  chart_signed: round(c),
                  order_flow_raw_signed: round(rawOf),
                  order_flow_persistent_signed: round(persistentOf),
                  oi_change_signed: round(oi),
                  funding_premium_signed: round(fundingContext),
                },

                signed_score: round(signedClamped),
                long_score: round(longScore),
                short_score: round(shortScore),
                difference: round(difference),
                bias: sideLabel(signedClamped, 10),
                status,
                meaning:
                  "Market alignment/strength score, not probability of profit",
              };
            }

            async function buildSignal(coin: string, env?: Env) {
              const started = Date.now();

              const [chart, book, asset] = await Promise.all([
                buildChart(coin),
                getBook(coin),
                getAssetContext(coin),
              ]);

              const derivatives = buildDerivatives(asset.context);

              const currentTs = Date.now();

              const history = await buildHistoryContext(
                env,
                coin,
                {
                  ts: currentTs,
                  price: Number(chart.price ?? 0),
                  oi:
                    derivatives?.open_interest === null ||
                    derivatives?.open_interest === undefined
                      ? null
                      : Number(derivatives.open_interest),
                  orderFlowSigned: Number(
                    book?.order_flow?.signed_score ?? 0
                  ),
                }
              );

              derivatives.open_interest_change =
                history?.oi_change?.available
                  ? history.oi_change
                  : null;

              derivatives.open_interest_change_status =
                history?.oi_change?.status ??
                "WAITING_FOR_HISTORICAL_SNAPSHOTS";

              const market = buildMarketScore(
                chart.chart,
                book,
                derivatives,
                history
              );

              return {
                source: "HYPERLIQUID",
                coin,
                timestamp: Date.now(),
                datetime: new Date().toISOString(),
                processing_ms: Date.now() - started,

                price: chart.price,

                chart: {
                  timeframe_1m: chart.timeframe_1m,
                  timeframe_5m: chart.timeframe_5m,
                  final: chart.chart,
                },

                microstructure: {
                  best_bid: book.best_bid,
                  best_ask: book.best_ask,
                  spread: book.spread,
                  spread_pct: book.spread_pct,
                  liquidity: book.liquidity,
                  order_flow: book.order_flow,
                },

                derivatives,

                history,

                market,

                execution: {
                  enabled: false,
                  paper_trade: false,
                  real_trade: false,
                },
              };
            }


            // ============================================================
            // V1.3 NEWS + X ENGINE
            //
            // Official feeds:
            // - SEC Press Releases RSS
            // - Federal Reserve All Press Releases RSS
            // - Federal Reserve Monetary Policy RSS
            //
            // Optional X:
            // - X API v2 recent search
            // - Requires X_API_BEARER_TOKEN Cloudflare secret
            //
            // This first News Engine is deterministic/rule-based.
            // It does NOT pretend to be an LLM. We first validate ingestion,
            // timestamps, source weighting, relevance, direction and decay.
            // A later version can replace/enhance classification with an AI API.
            // ============================================================

            const NEWS_FEEDS = [
              {
                id: "SEC_PRESS",
                name: "SEC Press Releases",
                url: "https://www.sec.gov/news/pressreleases.rss",
                trust: 100,
                type: "OFFICIAL",
              },
              {
                id: "FED_ALL",
                name: "Federal Reserve Press Releases",
                url: "https://www.federalreserve.gov/feeds/press_all.xml",
                trust: 100,
                type: "OFFICIAL",
              },
              {
                id: "FED_MONETARY",
                name: "Federal Reserve Monetary Policy",
                url: "https://www.federalreserve.gov/feeds/press_monetary.xml",
                trust: 100,
                type: "OFFICIAL",
              },
              {
                id: "CFTC_GENERAL",
                name: "CFTC General Press Releases",
                url: "https://www.cftc.gov/RSS/RSSGP/rssgp.xml",
                trust: 100,
                type: "OFFICIAL",
              },
              {
                id: "CFTC_ENFORCEMENT",
                name: "CFTC Enforcement Press Releases",
                url: "https://www.cftc.gov/RSS/RSSENF/rssenf.xml",
                trust: 100,
                type: "OFFICIAL",
              },
            ] as const;

            // Keep X queries narrow to control noise and API usage.
            // We search crypto/macro terms plus selected primary accounts.
            const X_QUERY =
              '((bitcoin OR BTC OR ethereum OR ETH OR solana OR SOL OR XRP OR BNB OR crypto OR cryptocurrency OR stablecoin OR ETF OR "interest rates" OR FOMC) ' +
              '(from:SECGov OR from:federalreserve OR from:CFTC OR from:WhiteHouse OR from:Ripple OR from:solana OR from:ethereum)) -is:retweet';

            type NewsItem = {
              id: string;
              source_id: string;
              source_name: string;
              source_type: string;
              source_trust: number;
              title: string;
              text: string;
              url: string | null;
              published_at: string | null;
              published_ms: number | null;
              age_minutes: number | null;
              origin: "RSS" | "X";
              author?: string | null;
              metrics?: AnyObj | null;
            };

            function decodeXml(s: string): string {
              return s
                .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, "$1")
                .replace(/&amp;/g, "&")
                .replace(/&lt;/g, "<")
                .replace(/&gt;/g, ">")
                .replace(/&quot;/g, '"')
                .replace(/&#39;/g, "'")
                .replace(/<[^>]*>/g, " ")
                .replace(/\s+/g, " ")
                .trim();
            }

            function firstXml(block: string, tag: string): string {
              const re = new RegExp(
                `<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)<\\/${tag}>`,
                "i"
              );
              const m = block.match(re);
              return m ? decodeXml(m[1]) : "";
            }

            function parseDateMs(value: string): number | null {
              if (!value) return null;
              const ms = Date.parse(value);
              return Number.isFinite(ms) ? ms : null;
            }

            function ageMinutes(ms: number | null): number | null {
              if (ms === null) return null;
              return Math.max(0, (Date.now() - ms) / 60_000);
            }

            function parseRssItems(
              xml: string,
              source: (typeof NEWS_FEEDS)[number],
              limit = 20
            ): NewsItem[] {
              const blocks =
                xml.match(/<item(?:\s[^>]*)?>[\s\S]*?<\/item>/gi) ??
                xml.match(/<entry(?:\s[^>]*)?>[\s\S]*?<\/entry>/gi) ??
                [];

              return blocks.slice(0, limit).map((block, i) => {
                const title = firstXml(block, "title");
                const description =
                  firstXml(block, "description") ||
                  firstXml(block, "summary") ||
                  firstXml(block, "content");

                let link = firstXml(block, "link");

                if (!link) {
                  const href = block.match(
                    /<link[^>]+href=["']([^"']+)["'][^>]*>/i
                  );
                  link = href?.[1] ?? "";
                }

                const date =
                  firstXml(block, "pubDate") ||
                  firstXml(block, "updated") ||
                  firstXml(block, "published");

                const publishedMs = parseDateMs(date);

                const guid =
                  firstXml(block, "guid") ||
                  link ||
                  `${source.id}:${title}:${i}`;

                return {
                  id: guid,
                  source_id: source.id,
                  source_name: source.name,
                  source_type: source.type,
                  source_trust: source.trust,
                  title,
                  text: `${title} ${description}`.trim(),
                  url: link || null,
                  published_at:
                    publishedMs !== null
                      ? new Date(publishedMs).toISOString()
                      : date || null,
                  published_ms: publishedMs,
                  age_minutes: ageMinutes(publishedMs),
                  origin: "RSS" as const,
                };
              });
            }

            async function fetchOfficialFeed(
              source: (typeof NEWS_FEEDS)[number]
            ): Promise<{
              ok: boolean;
              source: string;
              status: number;
              items: NewsItem[];
              error?: string;
            }> {
              try {
                const response = await fetch(source.url, {
                  headers: {
                    "user-agent":
                      "cryptobot-readonly/1.3 contact=market-research",
                    accept:
                      "application/rss+xml, application/xml, text/xml, */*",
                  },
                });

                const text = await response.text();

                if (!response.ok) {
                  return {
                    ok: false,
                    source: source.id,
                    status: response.status,
                    items: [],
                    error: text.slice(0, 250),
                  };
                }

                return {
                  ok: true,
                  source: source.id,
                  status: response.status,
                  items: parseRssItems(text, source),
                };
              } catch (error: any) {
                return {
                  ok: false,
                  source: source.id,
                  status: 0,
                  items: [],
                  error: error?.message ?? String(error),
                };
              }
            }

            function xTrust(username: string): number {
              const u = username.toLowerCase();

              const primary = new Set([
                "secgov",
                "federalreserve",
                "cftc",
                "whitehouse",
                "ripple",
                "solana",
                "ethereum",
              ]);

              return primary.has(u) ? 100 : 70;
            }

            async function fetchXRecent(env: Env): Promise<{
              enabled: boolean;
              ok: boolean;
              status: number | null;
              query: string;
              items: NewsItem[];
              error?: string;
            }> {
              const token = env?.X_API_BEARER_TOKEN;

              if (!token) {
                return {
                  enabled: false,
                  ok: false,
                  status: null,
                  query: X_QUERY,
                  items: [],
                  error: "X_API_BEARER_TOKEN_NOT_CONFIGURED",
                };
              }

              const params = new URLSearchParams({
                query: X_QUERY,
                "tweet.fields":
                  "created_at,author_id,public_metrics",
                expansions: "author_id",
                "user.fields": "username,verified,name",
                max_results: "20",
              });

              try {
                const response = await fetch(
                  `https://api.x.com/2/tweets/search/recent?${params.toString()}`,
                  {
                    headers: {
                      authorization: `Bearer ${token}`,
                    },
                  }
                );

                const body = await response.json<any>().catch(() => null);

                if (!response.ok) {
                  return {
                    enabled: true,
                    ok: false,
                    status: response.status,
                    query: X_QUERY,
                    items: [],
                    error:
                      body?.detail ??
                      body?.title ??
                      JSON.stringify(body)?.slice(0, 300) ??
                      "X_API_ERROR",
                  };
                }

                const users = new Map<string, any>();

                for (const user of body?.includes?.users ?? []) {
                  users.set(String(user?.id ?? ""), user);
                }

                const items: NewsItem[] = (body?.data ?? []).map(
                  (post: any) => {
                    const user = users.get(String(post?.author_id ?? ""));
                    const username = String(user?.username ?? "unknown");
                    const publishedMs = parseDateMs(post?.created_at ?? "");

                    return {
                      id: `x:${post?.id}`,
                      source_id: `X_${username}`,
                      source_name: `@${username}`,
                      source_type: "X_PRIMARY",
                      source_trust: xTrust(username),
                      title: String(post?.text ?? "").slice(0, 180),
                      text: String(post?.text ?? ""),
                      url:
                        username !== "unknown" && post?.id
                          ? `https://x.com/${username}/status/${post.id}`
                          : null,
                      published_at:
                        publishedMs !== null
                          ? new Date(publishedMs).toISOString()
                          : post?.created_at ?? null,
                      published_ms: publishedMs,
                      age_minutes: ageMinutes(publishedMs),
                      origin: "X" as const,
                      author: username,
                      metrics: post?.public_metrics ?? null,
                    };
                  }
                );

                return {
                  enabled: true,
                  ok: true,
                  status: response.status,
                  query: X_QUERY,
                  items,
                };
              } catch (error: any) {
                return {
                  enabled: true,
                  ok: false,
                  status: 0,
                  query: X_QUERY,
                  items: [],
                  error: error?.message ?? String(error),
                };
              }
            }

            function dedupeNews(items: NewsItem[]): NewsItem[] {
              const seen = new Set<string>();
              const out: NewsItem[] = [];

              for (const item of items) {
                const key = (
                  item.id ||
                  `${item.source_id}:${item.title}`
                ).toLowerCase();

                if (seen.has(key)) continue;
                seen.add(key);
                out.push(item);
              }

              return out.sort(
                (a, b) => (b.published_ms ?? 0) - (a.published_ms ?? 0)
              );
            }

            function escapeRegExp(value: string): string {
              return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
            }

            function phraseMatch(text: string, phrase: string): boolean {
              const normalizedText = text.toLowerCase();
              const normalizedPhrase = phrase.toLowerCase().trim();

              // $TOKEN forms are handled literally.
              if (normalizedPhrase.startsWith("$")) {
                return normalizedText.includes(normalizedPhrase);
              }

              // Use alphanumeric boundaries so "sues" does NOT match "issues".
              const escaped = escapeRegExp(normalizedPhrase).replace(/\s+/g, "\\s+");
              const re = new RegExp(`(^|[^a-z0-9])${escaped}([^a-z0-9]|$)`, "i");
              return re.test(normalizedText);
            }

            function textHas(text: string, words: string[]): boolean {
              return words.some((w) => phraseMatch(text, w));
            }

            function coinRelevance(
              coin: string,
              text: string,
              sourceId: string
            ): number {
              const t = text.toLowerCase();

              const direct: Record<string, string[]> = {
                BTC: ["bitcoin", " btc", "btc ", "$btc"],
                ETH: ["ethereum", " ether", " eth", "$eth", "staking"],
                SOL: ["solana", " sol", "$sol"],
                XRP: ["xrp", "ripple", "$xrp"],
                BNB: ["bnb", "binance", "$bnb"],
                DOGE: ["dogecoin", " doge", "doge ", "$doge"],
                AVAX: ["avalanche", " avax", "avax ", "$avax"],
                LINK: ["chainlink", " link", "link ", "$link"],
                SUI: ["sui network", " sui", "sui ", "$sui"],
                HYPE: ["hyperliquid", " hype", "hype ", "$hype"],
              };

              if (textHas(t, direct[coin] ?? [])) return 100;

              // Macro / regulatory stories can affect the whole crypto complex.
              const broadCrypto = [
                "crypto",
                "crypto asset",
                "crypto assets",
                "cryptocurrency",
                "digital asset",
                "digital assets",
                "digital commodity",
                "digital commodities",
                "stablecoin",
                "stablecoins",
                "spot etf",
                "exchange-traded fund",
                "blockchain",
                "perpetual contract",
                "perpetual contracts",
                "self-custodial",
                "self custody",
              ];

              if (textHas(t, broadCrypto)) {
                return coin === "BTC" || coin === "ETH" ? 80 : 65;
              }

              const macro = [
                "fomc",
                "federal funds",
                "interest rate",
                "rate cut",
                "rate hike",
                "monetary policy",
                "inflation",
                "liquidity",
              ];

              if (
                sourceId.startsWith("CFTC") &&
                textHas(t, broadCrypto)
              ) {
                if (coin === "BTC" || coin === "ETH") return 85;
                return 70;
              }

              if (
                sourceId.startsWith("FED") &&
                textHas(t, macro)
              ) {
                if (coin === "BTC") return 75;
                if (coin === "ETH") return 65;
                return 50;
              }

              return 0;
            }

            function classifyDirection(text: string): {
              signed: number;
              direction: string;
              matched_positive: string[];
              matched_negative: string[];
            } {
              const positive = [
                "approve",
                "approved",
                "approval",
                "launch",
                "adoption",
                "partnership",
                "rate cut",
                "cuts rates",
                "easing",
                "legal clarity",
                "dismiss",
                "dismissed",
                "settlement",
                "wins",
                "victory",
                "inflows",
                "record inflow",
              ];

              const negative = [
                "charges",
                "charged",
                "lawsuit",
                "sues",
                "fraud",
                "hack",
                "hacked",
                "exploit",
                "ban",
                "banned",
                "reject",
                "rejected",
                "rate hike",
                "raises rates",
                "enforcement",
                "investigation",
                "outflows",
                "liquidation",
                "sanction",
              ];

              const p = positive.filter((x) => phraseMatch(text, x));
              const n = negative.filter((x) => phraseMatch(text, x));

              const raw = clampSigned((p.length - n.length) * 25);

              const policyUnchanged = textHas(text, [
                "maintain the target range",
                "kept rates unchanged",
                "rates unchanged",
                "unchanged target range",
              ]);

              return {
                signed: raw,
                direction:
                  raw === 0 && policyUnchanged
                    ? "NEUTRAL_POLICY_UNCHANGED"
                    : sideLabel(raw, 5),
                matched_positive: p,
                matched_negative: n,
                policy_unchanged: policyUnchanged,
              };
            }

            function estimateImpact(
              item: NewsItem,
              relevance: number,
              directionStrength: number
            ): number {
              const t = item.text.toLowerCase();

              let impact = 25;

              if (
                textHas(t, [
                  "bitcoin",
                  "ethereum",
                  "xrp",
                  "ripple",
                  "solana",
                  "bnb",
                  "binance",
                  "crypto",
                  "digital asset",
                ])
              ) {
                impact += 20;
              }

              if (
                textHas(t, [
                  "sec",
                  "federal reserve",
                  "fomc",
                  "interest rate",
                  "etf",
                  "enforcement",
                  "lawsuit",
                  "approve",
                  "approved",
                  "hack",
                  "exploit",
                  "ban",
                ])
              ) {
                impact += 25;
              }

              if (item.source_trust >= 95) impact += 10;
              if (relevance >= 90) impact += 10;
              if (directionStrength >= 50) impact += 10;

              return clamp(impact);
            }

            function newsDecay(
              ageMin: number | null,
              highImpactContext = false
            ): number {
              if (ageMin === null) return 0;

              // Scalping engine: stale news must not influence a live entry.
              // Normal stories expire after 6h. Major macro/regulatory context
              // may retain a decaying tail for up to 24h.
              const hardExpiryMin = highImpactContext ? 24 * 60 : 6 * 60;

              if (ageMin > hardExpiryMin) return 0;

              const tau = highImpactContext ? 90 : 14;
              return Math.exp(-ageMin / tau);
            }

            function classifyNewsForCoin(item: NewsItem, coin: string) {
              const relevance = coinRelevance(
                coin,
                item.text,
                item.source_id
              );

              const dir = classifyDirection(item.text);
              const impact = estimateImpact(
                item,
                relevance,
                Math.abs(dir.signed)
              );

              // Deterministic confidence: primary-source + explicit directional terms.
              let confidence = 45;
              if (item.source_trust >= 95) confidence += 25;
              if (relevance >= 80) confidence += 15;
              if (Math.abs(dir.signed) >= 25) confidence += 15;
              confidence = clamp(confidence);

              const highImpactContext =
                item.source_trust >= 95 &&
                relevance >= 75 &&
                impact >= 75;

              const freshness =
                item.age_minutes === null
                  ? "UNKNOWN"
                  : item.age_minutes <= 5
                  ? "BREAKING_0_5M"
                  : item.age_minutes <= 30
                  ? "FRESH_5_30M"
                  : item.age_minutes <= 120
                  ? "RECENT_30_120M"
                  : item.age_minutes <= 360
                  ? "AGING_2_6H"
                  : "STALE";

              const decay = newsDecay(
                item.age_minutes,
                highImpactContext
              );

              const base =
                (item.source_trust / 100) *
                (relevance / 100) *
                (impact / 100) *
                (confidence / 100) *
                decay *
                100;

              const signed =
                dir.signed === 0
                  ? 0
                  : Math.sign(dir.signed) * base;

              return {
                id: item.id,
                origin: item.origin,
                source: item.source_name,
                source_trust: item.source_trust,
                title: item.title,
                url: item.url,
                published_at: item.published_at,
                age_minutes:
                  item.age_minutes === null
                    ? null
                    : round(item.age_minutes, 2),

                coin,
                relevance,
                impact,
                confidence,
                decay: round(decay, 4),
                freshness,
                active_for_live_signal: decay > 0,
                expired: decay === 0,

                direction: sideLabel(signed, 1),
                raw_direction_score: dir.signed,
                score_signed: round(signed),
                score_long: signed > 0 ? round(signed) : 0,
                score_short: signed < 0 ? round(Math.abs(signed)) : 0,

                matched_positive: dir.matched_positive,
                matched_negative: dir.matched_negative,
                policy_unchanged: dir.policy_unchanged,
              };
            }

            function aggregateNewsForCoin(
              coin: string,
              items: NewsItem[]
            ) {
              const classified = items
                .map((x) => classifyNewsForCoin(x, coin))
                .filter((x) => x.relevance > 0)
                .sort(
                  (a, b) =>
                    Math.abs(b.score_signed) -
                    Math.abs(a.score_signed)
                );

              // Prevent many similar low-value stories from simply summing to 100.
              // Strongest item dominates, next items provide confirmation.
              const active = classified.filter(
                (x) => x.active_for_live_signal
              );

              const top = active.slice(0, 5);

              let signed = 0;

              const weights = [1.0, 0.45, 0.25, 0.15, 0.10];

              for (let i = 0; i < top.length; i++) {
                signed += top[i].score_signed * weights[i];
              }

              signed = clampSigned(signed);

              const strongest = top[0] ?? null;

              const breaking =
                strongest !== null &&
                strongest.source_trust >= 95 &&
                strongest.relevance >= 80 &&
                strongest.impact >= 75 &&
                strongest.confidence >= 80 &&
                (strongest.age_minutes ?? 9999) <= 15;

              return {
                coin,
                items_considered: classified.length,
                active_items: active.length,
                expired_items: classified.length - active.length,
                top_items: top,
                signed_score: round(signed),
                long_score: signed > 0 ? round(signed) : 0,
                short_score: signed < 0 ? round(Math.abs(signed)) : 0,
                bias: sideLabel(signed, 5),
                breaking_high_impact: breaking,
              };
            }

            async function collectNews(env: Env) {
              const [feedResults, x] = await Promise.all([
                Promise.all(NEWS_FEEDS.map((feed) => fetchOfficialFeed(feed))),
                fetchXRecent(env),
              ]);

              const official = feedResults.flatMap((x) => x.items);

              const all = dedupeNews([
                ...official,
                ...x.items,
              ]);

              return {
                timestamp: Date.now(),
                datetime: new Date().toISOString(),
                official_feeds: feedResults.map((x) => ({
                  source: x.source,
                  ok: x.ok,
                  status: x.status,
                  items: x.items.length,
                  error: x.error ?? null,
                })),
                x: {
                  enabled: x.enabled,
                  ok: x.ok,
                  status: x.status,
                  items: x.items.length,
                  error: x.error ?? null,
                  query: x.query,
                },
                total_items: all.length,
                items: all,
              };
            }

            function combineMarketAndNews(
              market: any,
              news: any
            ) {
              const marketSigned = clampSigned(
                Number(market?.signed_score ?? 0)
              );

              const newsSigned = clampSigned(
                Number(news?.signed_score ?? 0)
              );

              // V1.5.1:
              // No active news = do not dilute a valid market signal with zero.
              // Active normal news = 70/30.
              // Breaking high-impact news = 40/60.
              const activeNewsItems = Number(
                news?.active_items ?? 0
              );

              let marketWeight = 1.00;
              let newsWeight = 0.00;
              let mode = "MARKET_ONLY_NO_ACTIVE_NEWS";

              if (activeNewsItems > 0) {
                marketWeight = 0.70;
                newsWeight = 0.30;
                mode = "NORMAL_NEWS_ACTIVE";
              }

              if (
                activeNewsItems > 0 &&
                news?.breaking_high_impact
              ) {
                marketWeight = 0.40;
                newsWeight = 0.60;
                mode = "BREAKING_NEWS";
              }

              const signed = clampSigned(
                marketSigned * marketWeight +
                newsSigned * newsWeight
              );

              const longScore = signed > 0 ? clamp(signed) : 0;
              const shortScore = signed < 0 ? clamp(Math.abs(signed)) : 0;
              const strength = Math.max(longScore, shortScore);

              let status = "NO_TRADE";

              if (strength >= 80) status = "STRONG";
              else if (strength >= 65) status = "WATCH";
              else if (strength >= 50) status = "WEAK";

              return {
                mode,
                weights: {
                  market: marketWeight,
                  news_x: newsWeight,
                },
                components: {
                  market_signed: round(marketSigned),
                  news_x_signed: round(newsSigned),
                },
                signed_score: round(signed),
                long_score: round(longScore),
                short_score: round(shortScore),
                bias: sideLabel(signed, 10),
                status,
                execution_allowed: false,
                meaning:
                  "Combined market/news alignment score, not probability of profit",
              };
            }

            async function buildNewsOnly(env: Env) {
              const collected = await collectNews(env);

              const sourceHealth = {
                configured_official_feeds: NEWS_FEEDS.length,
                working_official_feeds: collected.official_feeds.filter(
                  (x: any) => x.ok
                ).length,
                failed_official_feeds: collected.official_feeds.filter(
                  (x: any) => !x.ok
                ).length,
                x_enabled: collected.x.enabled,
                x_ok: collected.x.ok,
              };

              return {
                ...collected,
                source_health: sourceHealth,
                scores: Object.fromEntries(
                  TRACKED_COINS.map((coin) => [
                    coin,
                    aggregateNewsForCoin(coin, collected.items),
                  ])
                ),
              };
            }

            async function buildFinalSignal(
              coin: string,
              env: Env,
              preloadedNews?: any
            ) {
              const started = Date.now();

              const [marketSignal, newsData] = await Promise.all([
                buildSignal(coin, env),
                preloadedNews
                  ? Promise.resolve(preloadedNews)
                  : buildNewsOnly(env),
              ]);

              const news =
                newsData?.scores?.[coin] ??
                aggregateNewsForCoin(coin, newsData?.items ?? []);

              const final = combineMarketAndNews(
                marketSignal.market,
                news
              );

              return {
                source: {
                  market: "HYPERLIQUID",
                  news: "OFFICIAL_RSS",
                  x:
                    newsData?.x?.enabled
                      ? "X_API_V2"
                      : "DISABLED_NO_TOKEN",
                },
                coin,
                timestamp: Date.now(),
                datetime: new Date().toISOString(),
                processing_ms: Date.now() - started,

                price: marketSignal.price,

                market: marketSignal.market,
                chart: marketSignal.chart,
                microstructure: marketSignal.microstructure,
                derivatives: marketSignal.derivatives,

                news_x: news,

                final,

                execution: {
                  enabled: false,
                  paper_trade: false,
                  real_trade: false,
                },
              };
            }


            // ============================================================
            // DEBUG
            // ============================================================

            async function debugHyperliquid() {
              const started = Date.now();

              try {
                const [mids, meta] = await Promise.all([
                  getAllMids(),
                  getMetaAndContexts(),
                ]);

                return {
                  success: true,
                  source: "HYPERLIQUID",
                  endpoint: HYPERLIQUID_INFO,
                  latency_ms: Date.now() - started,
                  tracked_coins: TRACKED_COINS,
                  mids_found: Object.fromEntries(
                    TRACKED_COINS.map((coin) => [
                      coin,
                      mids?.[coin] ?? null,
                    ])
                  ),
                  meta_response: Array.isArray(meta),
                  meta_parts: Array.isArray(meta) ? meta.length : 0,
                };
              } catch (error: any) {
                return {
                  success: false,
                  source: "HYPERLIQUID",
                  latency_ms: Date.now() - started,
                  error: error?.message ?? String(error),
                };
              }
            }

            // ============================================================
            // WORKER
            // ============================================================


            // ============================================================
            // V1.6.9 SAFE LEGACY REPAIR
            // Repairs historical CLOSED episodes whose stored signal lifetime
            // exceeded the hard 30-minute episode cap. This is research/data
            // cleanup only; it does not change scoring or trading thresholds.
            // ============================================================
            async function repairLegacyOver30mEpisodes(
              env: Env,
              requestedCoin: string | null = null,
              limit = 100
            ): Promise<any> {
              if (!env.DB) return { success:false, error:"D1_NOT_BOUND", legacy_found:0, repaired:0, unrecoverable:0, failed:0, diagnostics:[] };

              await ensurePaperTables(env);
              const where = requestedCoin
                ? `status='CLOSED' AND coin=? AND (signal_lifetime_minutes > 30 OR (end_ts IS NOT NULL AND end_ts-start_ts > 1800000) OR (end_reason='MAX_30M' AND (end_ts IS NULL OR end_ts < start_ts OR signal_lifetime_minutes < 0)))`
                : `status='CLOSED' AND (signal_lifetime_minutes > 30 OR (end_ts IS NOT NULL AND end_ts-start_ts > 1800000) OR (end_reason='MAX_30M' AND (end_ts IS NULL OR end_ts < start_ts OR signal_lifetime_minutes < 0)))`;
              const sql = `SELECT * FROM signal_episodes WHERE ${where} ORDER BY start_ts ASC LIMIT ?`;
              const rows:any = requestedCoin
                ? await env.DB.prepare(sql).bind(requestedCoin, limit).all()
                : await env.DB.prepare(sql).bind(limit).all();
              const legacy:any[] = rows?.results ?? [];
              const diagnostics:any[] = [];
              let repaired=0, unrecoverable=0, failed=0;
              const MAX_DISTANCE_MS = 90 * 1000; // must be genuinely near +30m

              for (const ep of legacy) {
                try {
                  const startTs=Number(ep.start_ts);
                  const targetTs=startTs + 30*60000;
                  const snap:any = await nearestSnapshotPrice(env, String(ep.coin), targetTs, MAX_DISTANCE_MS);

                  const snapTs = snap ? Number(snap.ts) : NaN;
                  const snapPrice = snap ? Number(snap.price) : NaN;
                  const valid = Number.isFinite(snapTs) && Number.isFinite(snapPrice) && snapTs >= startTs && Math.abs(snapTs-targetTs) <= MAX_DISTANCE_MS;

                  if (!valid) {
                    // Do not invent a 30m close. Quarantine corrupted/overlong legacy row
                    // from lifetime research while preserving its start and fixed-horizon fields.
                    await env.DB.prepare(`UPDATE signal_episodes SET
                      end_ts=NULL, end_datetime=NULL, end_price=NULL,
                      end_reason='LEGACY_30M_UNRECOVERABLE',
                      signal_lifetime_minutes=NULL, lifetime_return_pct=NULL,
                      lifetime_mfe_pct=NULL, lifetime_mae_pct=NULL,
                      lifetime_tp_hit=0, lifetime_sl_hit=0,
                      lifetime_first_barrier=NULL, lifetime_first_barrier_ts=NULL,
                      updated_at=CURRENT_TIMESTAMP
                      WHERE id=? AND status='CLOSED'`).bind(ep.id).run();
                    unrecoverable++;
                    diagnostics.push({id:ep.id,coin:ep.coin,success:false,quarantined:true,reason:'NO_SNAPSHOT_WITHIN_90S_OF_30M',target_ts:targetTs,target_datetime:new Date(targetTs).toISOString()});
                    continue;
                  }

                  const synthetic={...ep,end_ts:snapTs,end_datetime:new Date(snapTs).toISOString(),end_price:snapPrice,end_reason:'MAX_30M'};
                  const lifetime=await computeSignalLifetimeOutcome(env, synthetic);
                  if (!lifetime || Number(lifetime.signal_lifetime_minutes) < 0 || Number(lifetime.signal_lifetime_minutes) > 31.5) {
                    failed++;
                    diagnostics.push({id:ep.id,coin:ep.coin,success:false,reason:'SAFE_LIFETIME_VALIDATION_FAILED'});
                    continue;
                  }
                  await env.DB.prepare(`UPDATE signal_episodes SET
                    end_ts=?, end_datetime=?, end_price=?, end_reason='MAX_30M',
                    signal_lifetime_minutes=?, lifetime_return_pct=?, lifetime_mfe_pct=?, lifetime_mae_pct=?,
                    lifetime_tp_hit=?, lifetime_sl_hit=?, lifetime_first_barrier=?, lifetime_first_barrier_ts=?,
                    updated_at=CURRENT_TIMESTAMP WHERE id=? AND status='CLOSED'`).bind(
                      snapTs,new Date(snapTs).toISOString(),snapPrice,
                      lifetime.signal_lifetime_minutes,lifetime.lifetime_return_pct,lifetime.lifetime_mfe_pct,lifetime.lifetime_mae_pct,
                      lifetime.lifetime_tp_hit,lifetime.lifetime_sl_hit,lifetime.lifetime_first_barrier,lifetime.lifetime_first_barrier_ts,ep.id
                    ).run();
                  repaired++;
                  diagnostics.push({id:ep.id,coin:ep.coin,success:true,target_30m_ts:targetTs,snapshot_ts:snapTs,snapshot_distance_seconds:round(Math.abs(snapTs-targetTs)/1000),signal_lifetime_minutes:lifetime.signal_lifetime_minutes});
                } catch(error:any) {
                  failed++;
                  diagnostics.push({id:ep.id,coin:ep.coin,success:false,error:error?.message ?? String(error)});
                }
              }
              return {success:failed===0,legacy_found:legacy.length,repaired,unrecoverable,failed,diagnostics};
            }


            // ============================================================
            // V1.11.6 — CONTINUOUS 0–5M PULLBACK → TREND RECONFIRM SHADOW
            // Research only. LIVE execution remains unchanged:
            // FAST >=65 -> real resting LIMIT ±0.20%.
            //
            // For every NEW FAST >=65 crossing, shadow three pullback levels:
            // 0.20 / 0.30 / 0.50% during the ENTIRE first 5 minutes.
            // We continuously retain the deepest pullback and its timestamp.
            // Once a level has been touched, a virtual MARKET entry is accepted only when:
            // 1) FAST is again >=65 in the ORIGINAL direction; AND
            // 2) price has started recovering from the deepest pullback seen so far.
            // LONG recovery = current price > pullback low.
            // SHORT recovery = current price < pullback high.
            // The first valid reconfirm wins for that level.
            // Then shadow TP +0.50%, SL -0.20%, MAX HOLD 60m.
            // No exchange order is signed/sent here.
            // ============================================================
            async function updatePullbackReconfirmShadow(
              env: Env,
              signal: any,
              finalSignal: any,
              newCrossing?: any
            ): Promise<void> {
              if (!env.DB) return;

              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS pullback_reconfirm_window_shadow (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  crossing_id INTEGER NOT NULL,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  crossing_ts INTEGER NOT NULL,
                  crossing_price REAL NOT NULL,
                  crossing_score REAL NOT NULL,
                  pullback_pct REAL NOT NULL,
                  window_end_ts INTEGER NOT NULL,
                  deepest_pullback_pct REAL NOT NULL DEFAULT 0,
                  deepest_pullback_ts INTEGER,
                  deepest_pullback_price REAL,
                  pullback_touched INTEGER NOT NULL DEFAULT 0,
                  pullback_touch_ts INTEGER,
                  pullback_touch_price REAL,
                  score_at_touch REAL,
                  side_at_touch TEXT,
                  reconfirm_ts INTEGER,
                  reconfirm_price REAL,
                  reconfirm_score REAL,
                  reconfirm_side TEXT,
                  recovery_from_extreme_pct REAL,
                  entry_ts INTEGER,
                  entry_price REAL,
                  status TEXT NOT NULL DEFAULT 'WATCHING',
                  first_barrier TEXT,
                  first_barrier_ts INTEGER,
                  exit_ts INTEGER,
                  exit_price REAL,
                  gross_return_pct REAL,
                  return_1m_pct REAL,
                  return_5m_pct REAL,
                  return_15m_pct REAL,
                  return_30m_pct REAL,
                  return_60m_pct REAL,
                  mfe_pct REAL,
                  mae_pct REAL,
                  created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
                  UNIQUE(crossing_id, pullback_pct)
                )
              `).run();
              await env.DB.prepare(`CREATE INDEX IF NOT EXISTS idx_pullback_window_coin_status ON pullback_reconfirm_window_shadow(coin,status,window_end_ts)`).run();

              // New signals only; no historical backfill and no effect on LIVE execution.
              if (newCrossing?.recorded === true && Number(newCrossing?.crossing_id) > 0) {
                for (const pullbackPct of [0.20,0.30,0.50]) {
                  await env.DB.prepare(`
                    INSERT OR IGNORE INTO pullback_reconfirm_window_shadow
                    (crossing_id,coin,side,crossing_ts,crossing_price,crossing_score,pullback_pct,window_end_ts,status)
                    VALUES(?,?,?,?,?,?,?,?,'WATCHING')
                  `).bind(
                    Number(newCrossing.crossing_id), String(newCrossing.coin), String(newCrossing.side),
                    Number(newCrossing.crossing_ts), Number(newCrossing.crossing_price), Number(newCrossing.crossing_score),
                    pullbackPct, Number(newCrossing.crossing_ts)+5*60_000
                  ).run();
                }
              }

              const coin=String(signal?.coin??'').toUpperCase();
              if(!coin) return;
              const now=Date.now();
              const signed=Number(finalSignal?.final?.signed_score ?? signal?.market?.signed_score ?? 0);
              const currentScore=Math.abs(signed);
              const currentSide=signed>=0?'LONG':'SHORT';
              const currentPrice=Number(signal?.price);

              // Continuously update every active 0–5m window for this coin.
              const watching:any=await env.DB.prepare(`
                SELECT * FROM pullback_reconfirm_window_shadow
                WHERE coin=? AND status='WATCHING'
                ORDER BY crossing_ts ASC,pullback_pct ASC
              `).bind(coin).all();

              for(const row of (watching?.results??[])){
                const crossingTs=Number(row.crossing_ts);
                const windowEnd=Number(row.window_end_ts);
                const crossingPrice=Number(row.crossing_price);
                const side=String(row.side);
                const level=Number(row.pullback_pct);

                // Pullback depth is adverse movement from the ORIGINAL >=65 price.
                let deepestPct=Number(row.deepest_pullback_pct??0);
                let deepestTs=Number(row.deepest_pullback_ts)||null;
                let deepestPrice=Number(row.deepest_pullback_price)||null;

                // Use all minute snapshots currently available inside the 0–5m window,
                // plus current live signal price when still inside the window.
                const until=Math.min(now,windowEnd);
                const snaps:any=await env.DB.prepare(`
                  SELECT ts,price FROM market_snapshots
                  WHERE coin=? AND ts>=? AND ts<=?
                  ORDER BY ts ASC
                `).bind(coin,crossingTs,until).all();
                const pts:any[]=[...(snaps?.results??[])];
                if(now<=windowEnd && Number.isFinite(currentPrice) && currentPrice>0){
                  pts.push({ts:now,price:currentPrice});
                }

                for(const x of pts){
                  const px=Number(x.price); if(!Number.isFinite(px)||px<=0) continue;
                  const adverse=side==='LONG'
                    ? ((crossingPrice-px)/crossingPrice)*100
                    : ((px-crossingPrice)/crossingPrice)*100;
                  if(adverse>deepestPct){
                    deepestPct=adverse; deepestTs=Number(x.ts); deepestPrice=px;
                  }
                }

                const wasTouched=Number(row.pullback_touched)===1;
                const touched=wasTouched || deepestPct+1e-9>=level;
                let touchTs=Number(row.pullback_touch_ts)||null;
                let touchPrice=Number(row.pullback_touch_price)||null;
                let scoreAtTouch=Number.isFinite(Number(row.score_at_touch))?Number(row.score_at_touch):null;
                let sideAtTouch=row.side_at_touch?String(row.side_at_touch):null;

                // First observed level touch.
                if(!wasTouched && touched){
                  const target=side==='LONG'
                    ? crossingPrice*(1-level/100)
                    : crossingPrice*(1+level/100);
                  let first:any=null;
                  for(const x of pts){
                    const px=Number(x.price);
                    if((side==='LONG'&&px<=target)||(side==='SHORT'&&px>=target)){ first=x; break; }
                  }
                  touchTs=first?Number(first.ts):(deepestTs??now);
                  touchPrice=first?Number(first.price):(deepestPrice??currentPrice);
                  scoreAtTouch=round(currentScore);
                  sideAtTouch=currentSide;
                }

                // Reconfirm only AFTER a touched pullback has begun to recover.
                const recovered=touched && Number.isFinite(currentPrice) && Number.isFinite(Number(deepestPrice)) && (
                  side==='LONG' ? currentPrice>Number(deepestPrice) : currentPrice<Number(deepestPrice)
                );
                const sameSide=currentSide===side;
                const reconfirmed=touched && recovered && sameSide && currentScore>=65 && now<=windowEnd;
                const recoveryPct=recovered
                  ? Math.max(0, side==='LONG'
                      ? ((currentPrice/Number(deepestPrice))-1)*100
                      : ((Number(deepestPrice)/currentPrice)-1)*100)
                  : 0;

                if(reconfirmed){
                  await env.DB.prepare(`
                    UPDATE pullback_reconfirm_window_shadow SET
                      deepest_pullback_pct=?,deepest_pullback_ts=?,deepest_pullback_price=?,
                      pullback_touched=1,pullback_touch_ts=?,pullback_touch_price=?,score_at_touch=?,side_at_touch=?,
                      reconfirm_ts=?,reconfirm_price=?,reconfirm_score=?,reconfirm_side=?,recovery_from_extreme_pct=?,
                      entry_ts=?,entry_price=?,status='OPEN',updated_at=CURRENT_TIMESTAMP
                    WHERE id=?
                  `).bind(
                    round(deepestPct,4),deepestTs,deepestPrice,touchTs,touchPrice,scoreAtTouch,sideAtTouch,
                    now,currentPrice,round(currentScore),currentSide,round(recoveryPct,4),
                    now,currentPrice,row.id
                  ).run();
                } else if(now>windowEnd){
                  await env.DB.prepare(`
                    UPDATE pullback_reconfirm_window_shadow SET
                      deepest_pullback_pct=?,deepest_pullback_ts=?,deepest_pullback_price=?,
                      pullback_touched=?,pullback_touch_ts=?,pullback_touch_price=?,score_at_touch=?,side_at_touch=?,
                      status=?,updated_at=CURRENT_TIMESTAMP
                    WHERE id=?
                  `).bind(
                    round(deepestPct,4),deepestTs,deepestPrice,touched?1:0,touchTs,touchPrice,scoreAtTouch,sideAtTouch,
                    touched?'NO_RECONFIRM_5M':'NO_PULLBACK_5M',row.id
                  ).run();
                } else {
                  await env.DB.prepare(`
                    UPDATE pullback_reconfirm_window_shadow SET
                      deepest_pullback_pct=?,deepest_pullback_ts=?,deepest_pullback_price=?,
                      pullback_touched=?,pullback_touch_ts=?,pullback_touch_price=?,score_at_touch=?,side_at_touch=?,
                      updated_at=CURRENT_TIMESTAMP
                    WHERE id=?
                  `).bind(
                    round(deepestPct,4),deepestTs,deepestPrice,touched?1:0,touchTs,touchPrice,scoreAtTouch,sideAtTouch,row.id
                  ).run();
                }
              }

              // Follow accepted virtual entries for 60m. Measurement only.
              const open:any=await env.DB.prepare(`
                SELECT * FROM pullback_reconfirm_window_shadow WHERE coin=? AND status='OPEN' ORDER BY entry_ts ASC
              `).bind(coin).all();
              for(const row of (open?.results??[])){
                const entry=Number(row.entry_price), entryTs=Number(row.entry_ts), side=String(row.side);
                if(!Number.isFinite(entry)||entry<=0||!Number.isFinite(entryTs)) continue;
                const end=Math.min(now,entryTs+60*60_000);
                const pts:any=await env.DB.prepare(`SELECT ts,price FROM market_snapshots WHERE coin=? AND ts>=? AND ts<=? ORDER BY ts ASC`).bind(coin,entryTs,end).all();
                const arr:any[]=pts?.results??[];
                let mfe=0,mae=0,barrier:string|null=null,barrierTs:number|null=null,exitPrice:number|null=null;
                const tp=side==='LONG'?entry*1.005:entry*0.995;
                const sl=side==='LONG'?entry*0.998:entry*1.002;
                for(const x of arr){
                  const px=Number(x.price); if(!Number.isFinite(px)) continue;
                  const ret=directionalReturnPct(side,entry,px); mfe=Math.max(mfe,ret); mae=Math.min(mae,ret);
                  if(!barrier){
                    if((side==='LONG'&&px>=tp)||(side==='SHORT'&&px<=tp)){barrier='TP';barrierTs=Number(x.ts);exitPrice=tp;}
                    else if((side==='LONG'&&px<=sl)||(side==='SHORT'&&px>=sl)){barrier='SL';barrierTs=Number(x.ts);exitPrice=sl;}
                  }
                }
                const returns:any={};
                for(const m of [1,5,15,30,60]){
                  if(now<entryTs+m*60_000){returns[m]=null;continue;}
                  const q:any=await nearestSnapshotPrice(env, coin, entryTs+m*60_000, null);
                  returns[m]=q&&Number.isFinite(Number(q.price))?round(directionalReturnPct(side,entry,Number(q.price))):null;
                }
                if(barrier){
                  const gross=barrier==='TP'?0.50:-0.20;
                  await env.DB.prepare(`UPDATE pullback_reconfirm_window_shadow SET status='CLOSED',first_barrier=?,first_barrier_ts=?,exit_ts=?,exit_price=?,gross_return_pct=?,return_1m_pct=?,return_5m_pct=?,return_15m_pct=?,return_30m_pct=?,return_60m_pct=?,mfe_pct=?,mae_pct=?,updated_at=CURRENT_TIMESTAMP WHERE id=?`)
                    .bind(barrier,barrierTs,barrierTs,exitPrice,gross,returns[1],returns[5],returns[15],returns[30],returns[60],round(mfe),round(mae),row.id).run();
                } else if(now>=entryTs+60*60_000){
                  const last=arr.length?arr[arr.length-1]:null;
                  if(last){
                    const gross=directionalReturnPct(side,entry,Number(last.price));
                    await env.DB.prepare(`UPDATE pullback_reconfirm_window_shadow SET status='CLOSED',first_barrier='TIME_60M',exit_ts=?,exit_price=?,gross_return_pct=?,return_1m_pct=?,return_5m_pct=?,return_15m_pct=?,return_30m_pct=?,return_60m_pct=?,mfe_pct=?,mae_pct=?,updated_at=CURRENT_TIMESTAMP WHERE id=?`)
                      .bind(Number(last.ts),Number(last.price),round(gross),returns[1],returns[5],returns[15],returns[30],returns[60],round(mfe),round(mae),row.id).run();
                  }
                } else {
                  await env.DB.prepare(`UPDATE pullback_reconfirm_window_shadow SET return_1m_pct=?,return_5m_pct=?,return_15m_pct=?,return_30m_pct=?,return_60m_pct=?,mfe_pct=?,mae_pct=?,updated_at=CURRENT_TIMESTAMP WHERE id=?`)
                    .bind(returns[1],returns[5],returns[15],returns[30],returns[60],round(mfe),round(mae),row.id).run();
                }
              }
            }

            async function updateForwardLongShadow(env:any):Promise<void>{
              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS forward_long_shadow (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  crossing_id INTEGER UNIQUE,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  crossing_ts INTEGER NOT NULL,
                  crossing_datetime TEXT,
                  entry_price REAL NOT NULL,
                  score REAL,
                  tp_pct REAL NOT NULL DEFAULT 0.50,
                  sl_pct REAL NOT NULL DEFAULT 0.15,
                  tp_price REAL,
                  sl_price REAL,
                  status TEXT NOT NULL DEFAULT 'OPEN',
                  exit_type TEXT,
                  exit_ts INTEGER,
                  exit_datetime TEXT,
                  exit_price REAL,
                  gross_return_pct REAL,
                  fee_pct REAL NOT NULL DEFAULT 0.07,
                  net_return_pct REAL,
                  created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
              `).run();

              // A crossing is eligible only while still incomplete, so deployment does not backfill historical completed rows.
              const fresh:any=await env.DB.prepare(`
                SELECT id, coin, side, crossing_ts, crossing_datetime, crossing_price, crossing_score
                FROM signal_65_crossings
                WHERE side='LONG' AND outcome_complete=0
                ORDER BY crossing_ts ASC
              `).all();

              for(const c of (fresh?.results??[])){
                const entry=Number(c.crossing_price);
                if(!Number.isFinite(entry)||entry<=0) continue;
                await env.DB.prepare(`
                  INSERT OR IGNORE INTO forward_long_shadow
                  (crossing_id,coin,side,crossing_ts,crossing_datetime,entry_price,score,tp_pct,sl_pct,tp_price,sl_price,status,fee_pct)
                  VALUES(?,?,?,?,?,?,?,0.50,0.15,?,?,'OPEN',0.07)
                `).bind(
                  c.id,c.coin,"LONG",c.crossing_ts,c.crossing_datetime,entry,Number(c.crossing_score??0),
                  entry*1.005,entry*0.9985
                ).run();
              }

              const open:any=await env.DB.prepare(`
                SELECT * FROM forward_long_shadow WHERE status='OPEN' ORDER BY crossing_ts ASC
              `).all();

              for(const t of (open?.results??[])){
                const snaps:any=await env.DB.prepare(`
                  SELECT ts, datetime, price
                  FROM market_snapshots
                  WHERE coin=? AND ts>? AND ts<=?
                  ORDER BY ts ASC
                `).bind(t.coin,t.crossing_ts,t.crossing_ts+30*60*1000).all();

                const arr:any[]=snaps?.results??[];
                let exitType:string|null=null, exitPrice:number|null=null, exitTs:number|null=null, exitDt:string|null=null;
                for(const s of arr){
                  const px=Number(s.price);
                  if(px>=Number(t.tp_price)){ exitType="TP"; exitPrice=Number(t.tp_price); exitTs=s.ts; exitDt=s.datetime; break; }
                  if(px<=Number(t.sl_price)){ exitType="SL"; exitPrice=Number(t.sl_price); exitTs=s.ts; exitDt=s.datetime; break; }
                }

                const now=Date.now();
                if(!exitType && now>=Number(t.crossing_ts)+30*60*1000){
                  const last=arr.length?arr[arr.length-1]:null;
                  if(last){
                    exitType="TIME_30M"; exitPrice=Number(last.price); exitTs=last.ts; exitDt=last.datetime;
                  }
                }
                if(!exitType||exitPrice===null) continue;

                const gross=(exitPrice/Number(t.entry_price)-1)*100;
                const net=gross-0.07;
                await env.DB.prepare(`
                  UPDATE forward_long_shadow
                  SET status='CLOSED',exit_type=?,exit_ts=?,exit_datetime=?,exit_price=?,
                      gross_return_pct=?,net_return_pct=?,updated_at=CURRENT_TIMESTAMP
                  WHERE id=?
                `).bind(exitType,exitTs,exitDt,exitPrice,gross,net,t.id).run();
              }
            }

            async function updateForwardShortShadow(env:any):Promise<void>{
              await env.DB.prepare(`
                CREATE TABLE IF NOT EXISTS forward_short_shadow (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  crossing_id INTEGER UNIQUE,
                  coin TEXT NOT NULL,
                  side TEXT NOT NULL,
                  crossing_ts INTEGER NOT NULL,
                  crossing_datetime TEXT,
                  entry_price REAL NOT NULL,
                  score REAL,
                  tp_pct REAL NOT NULL DEFAULT 0.50,
                  sl_pct REAL NOT NULL DEFAULT 0.40,
                  tp_price REAL,
                  sl_price REAL,
                  status TEXT NOT NULL DEFAULT 'OPEN',
                  exit_type TEXT,
                  exit_ts INTEGER,
                  exit_datetime TEXT,
                  exit_price REAL,
                  gross_return_pct REAL,
                  fee_pct REAL NOT NULL DEFAULT 0.07,
                  net_return_pct REAL,
                  created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                  updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
              `).run();

              // A crossing is eligible only while still incomplete, so deployment does not backfill historical completed rows.
              const fresh:any=await env.DB.prepare(`
                SELECT id, coin, side, crossing_ts, crossing_datetime, crossing_price, crossing_score
                FROM signal_65_crossings
                WHERE side='SHORT' AND outcome_complete=0
                ORDER BY crossing_ts ASC
              `).all();

              for(const c of (fresh?.results??[])){
                const entry=Number(c.crossing_price);
                if(!Number.isFinite(entry)||entry<=0) continue;
                await env.DB.prepare(`
                  INSERT OR IGNORE INTO forward_short_shadow
                  (crossing_id,coin,side,crossing_ts,crossing_datetime,entry_price,score,tp_pct,sl_pct,tp_price,sl_price,status,fee_pct)
                  VALUES(?,?,?,?,?,?,?,0.50,0.40,?,?,'OPEN',0.07)
                `).bind(
                  c.id,c.coin,"SHORT",c.crossing_ts,c.crossing_datetime,entry,Number(c.crossing_score??0),
                  entry*0.995,entry*1.004
                ).run();
              }

              const open:any=await env.DB.prepare(`
                SELECT * FROM forward_short_shadow WHERE status='OPEN' ORDER BY crossing_ts ASC
              `).all();

              for(const t of (open?.results??[])){
                const snaps:any=await env.DB.prepare(`
                  SELECT ts, datetime, price
                  FROM market_snapshots
                  WHERE coin=? AND ts>? AND ts<=?
                  ORDER BY ts ASC
                `).bind(t.coin,t.crossing_ts,t.crossing_ts+30*60*1000).all();

                const arr:any[]=snaps?.results??[];
                let exitType:string|null=null, exitPrice:number|null=null, exitTs:number|null=null, exitDt:string|null=null;
                for(const s of arr){
                  const px=Number(s.price);
                  if(px<=Number(t.tp_price)){ exitType="TP"; exitPrice=Number(t.tp_price); exitTs=s.ts; exitDt=s.datetime; break; }
                  if(px>=Number(t.sl_price)){ exitType="SL"; exitPrice=Number(t.sl_price); exitTs=s.ts; exitDt=s.datetime; break; }
                }

                const now=Date.now();
                if(!exitType && now>=Number(t.crossing_ts)+30*60*1000){
                  const last=arr.length?arr[arr.length-1]:null;
                  if(last){
                    exitType="TIME_30M"; exitPrice=Number(last.price); exitTs=last.ts; exitDt=last.datetime;
                  }
                }
                if(!exitType||exitPrice===null) continue;

                const gross=(Number(t.entry_price)/exitPrice-1)*100;
                const net=gross-0.07;
                await env.DB.prepare(`
                  UPDATE forward_short_shadow
                  SET status='CLOSED',exit_type=?,exit_ts=?,exit_datetime=?,exit_price=?,
                      gross_return_pct=?,net_return_pct=?,updated_at=CURRENT_TIMESTAMP
                  WHERE id=?
                `).bind(exitType,exitTs,exitDt,exitPrice,gross,net,t.id).run();
              }
            }


            async function autoSyncProgressiveWsMonitor(env: Env): Promise<any> {
      if (!env.DB || !env.PROGRESSIVE_MONITOR) return { success:false, reason:"BINDING_MISSING" };
      const stub = env.PROGRESSIVE_MONITOR.getByName("cryptobot-progressive-dry-run-v1");

      // Priority 1: real/open execution ledger with actual fill price.
      const open:any = await env.DB.prepare(`
        SELECT id, crossing_id, coin, side, status, entry_fill_price,
               progressive_stage, progressive_stop_oid, entry_filled_at, updated_at
        FROM hyperliquid_execution_ledger
        WHERE status IN ('ENTRY_FILLED','PROTECTED','TPSL_FAILED_AFTER_RETRIES','MAX_HOLD_CLOSING')
          AND entry_fill_price IS NOT NULL AND entry_fill_price > 0
        ORDER BY COALESCE(entry_filled_at, updated_at, id) DESC LIMIT 1
      `).first();

      let current:any=null;
      try { current=await (await stub.fetch("https://progressive-monitor/status")).json(); } catch {}
      const active=current?.status?.active===true;
      const activeLedgerId=Number(current?.status?.ledger?.id);
      const activeCrossingId=Number(current?.status?.ledger?.crossing_id);

      if (open) {
        const openId=Number(open.id);
        if (active && Number.isInteger(activeLedgerId) && activeLedgerId===openId)
          return {success:true,action:"ALREADY_MONITORING_LEDGER",ledger_id:openId};

        const res=await stub.fetch("https://progressive-monitor/start",{
          method:"POST",
          headers:{"content-type":"application/json"},
          body:JSON.stringify({mode:"LEDGER",ledgerId:openId})
        });
        return {
          success:res.ok,
          action:active?"AUTO_SWITCH_LEDGER":"AUTO_START_LEDGER",
          ledger_id:openId
        };
      }

      // Priority 2: DRY-RUN fallback. When no filled ledger exists, monitor the
      // newest fresh >=65 crossing directly. No signing or exchange action.
      const now=Date.now();
      const DRY_RUN_MAX_AGE_MS=30*60*1000;
      const crossing:any = await env.DB.prepare(`
        SELECT id, episode_id, coin, side, crossing_ts, crossing_price, crossing_score
        FROM signal_65_crossings
        WHERE crossing_ts >= ?
        ORDER BY crossing_ts DESC, id DESC
        LIMIT 1
      `).bind(now-DRY_RUN_MAX_AGE_MS).first();

      if (!crossing) {
        if (active) {
          await stub.fetch("https://progressive-monitor/stop",{method:"POST"});
          return {success:true,action:"AUTO_STOP_NO_OPEN_LEDGER_OR_FRESH_CROSSING"};
        }
        return {success:true,action:"IDLE_NO_OPEN_LEDGER_OR_FRESH_CROSSING"};
      }

      const crossingId=Number(crossing.id);
      const coin=String(crossing.coin??"").toUpperCase();
      const side=String(crossing.side??"").toUpperCase();
      const entry=Number(crossing.crossing_price);

      // V1.9.27 — never start AUTO_DRY_RUN_CROSSING for a crossing that has
      // already had a REAL execution-ledger row. This covers both an open
      // trade and a trade that closed before the next monitor reconciliation.
      // It prevents the exact Crossing #114 case: real SL closed, then the
      // same crossing was incorrectly replayed as a dry-run monitor.
      const priorRealLedger:any = Number.isInteger(crossingId) && crossingId > 0
        ? await env.DB.prepare(`
            SELECT id, status, crossing_id
            FROM hyperliquid_execution_ledger
            WHERE CAST(crossing_id AS TEXT) = ?
            ORDER BY id DESC
            LIMIT 1
          `).bind(String(crossingId)).first()
        : null;

      if (priorRealLedger) {
        if (active) {
          await stub.fetch("https://progressive-monitor/stop",{method:"POST"});
        }
        return {
          success:true,
          action:"SKIP_DRY_RUN_CROSSING_ALREADY_REAL_EXECUTED",
          crossing_id:crossingId,
          execution_ledger_id:Number(priorRealLedger.id),
          execution_ledger_status:String(priorRealLedger.status??"UNKNOWN"),
          monitor_stopped:active
        };
      }

      if (
        !Number.isInteger(crossingId) ||
        !coin ||
        (side!=="LONG" && side!=="SHORT") ||
        !Number.isFinite(entry) ||
        entry<=0
      ) {
        return {success:false,action:"INVALID_DRY_RUN_CROSSING",crossing_id:crossingId};
      }

      if (active && Number.isInteger(activeCrossingId) && activeCrossingId===crossingId)
        return {success:true,action:"ALREADY_MONITORING_DRY_RUN_CROSSING",crossing_id:crossingId};

      const res=await stub.fetch("https://progressive-monitor/start",{
        method:"POST",
        headers:{"content-type":"application/json"},
        body:JSON.stringify({
          mode:"MANUAL",
          coin,
          side,
          entry,
          crossingId,
          bridgeMode:"AUTO_DRY_RUN_CROSSING"
        })
      });

      return {
        success:res.ok,
        action:active?"AUTO_SWITCH_DRY_RUN_CROSSING":"AUTO_START_DRY_RUN_CROSSING",
        crossing_id:crossingId,
        coin,
        side,
        entry_price:entry,
        trading:"REAL_TRADING_DISABLED"
      };
    }

    // ============================================================
    // V1.11.55 — D1 RESEARCH EXPORT
    // Uses Cloudflare's D1 Export API. No SQL SELECT scan is performed here.
    // This module does not DELETE/UPDATE/INSERT any D1 rows and does not alter
    // BTC1M signal/execution logic.
    // ============================================================
    const RESEARCH_EXPORT_TABLES = new Set([
      "market_snapshots",
      "pre_move_observations",
      "hyperliquid_execution_ledger",
      "live_ab_execution_audit",
    ]);

    function researchExportPage(): Response {
      const html = `<!doctype html><html lang="bg"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>CryptoBot Research Export</title><style>body{margin:0;background:#09101e;color:#eef3fb;font-family:system-ui}.w{max-width:720px;margin:auto;padding:18px}.c{background:#111a2d;border:1px solid #26334d;border-radius:14px;padding:16px;margin-top:12px}input,select,button{width:100%;padding:12px;margin-top:9px;border-radius:9px;border:1px solid #34435f;background:#0a1323;color:#fff}button{background:#263d69;font-weight:700}.ok{color:#62dc9d}.bad{color:#ff7f8d}a{color:#7aa7ff;word-break:break-all}.small{color:#8292aa;font-size:13px}</style></head><body><main class="w"><h1>📦 CryptoBot Research Export</h1><div class="c"><div class="small">Export-ва само избраната таблица чрез официалния Cloudflare D1 Export API. Не трие/редактира D1 и не изпълнява research SELECT.</div><select id="table"><option>market_snapshots</option><option>pre_move_observations</option><option>hyperliquid_execution_ledger</option><option>live_ab_execution_audit</option></select><input id="key" type="password" placeholder="RESEARCH_EXPORT_KEY"><button id="go">START EXPORT</button><div id="status" class="c">Готов.</div></div></main><script>
      const st=document.getElementById('status'),btn=document.getElementById('go');
      const sleep=ms=>new Promise(r=>setTimeout(r,ms));
      async function call(bookmark){const body={key:document.getElementById('key').value,table:document.getElementById('table').value};if(bookmark)body.bookmark=bookmark;const r=await fetch('/admin/research-export',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)});const j=await r.json();if(!r.ok||!j.success)throw new Error(j.error||('HTTP '+r.status));return j;}
      btn.onclick=async()=>{btn.disabled=true;try{st.className='c';st.textContent='Стартирам export…';let j=await call(null);for(let i=0;i<180;i++){if(j.status==='complete'&&j.download_url){st.className='c ok';const dl='/admin/research-export/download?url='+encodeURIComponent(j.download_url)+'&filename='+encodeURIComponent(j.filename||'export.sql')+'&key='+encodeURIComponent(document.getElementById('key').value);st.innerHTML='<b>✅ EXPORT READY</b><br><br><a href="'+dl+'">⬇️ DOWNLOAD '+(j.filename||'export.sql')+'</a><br><br><span class="small">Файлът се изтегля автоматично.</span>';window.location.href=dl;return;}if(j.status==='error')throw new Error(j.error||'EXPORT_ERROR');st.textContent='Export: '+(j.status||'running')+' · изчаквам…';if(!j.bookmark)throw new Error('EXPORT_BOOKMARK_MISSING');await sleep(2000);j=await call(j.bookmark);}throw new Error('EXPORT_POLL_TIMEOUT — натисни START EXPORT отново.');}catch(e){st.className='c bad';st.textContent='❌ '+(e&&e.message?e.message:String(e));}finally{btn.disabled=false;}};
      </script></body></html>`;
      return new Response(html,{headers:{"content-type":"text/html; charset=utf-8","cache-control":"no-store"}});
    }

    async function handleResearchExport(request: Request, env: Env): Promise<Response> {
      if (!env.CLOUDFLARE_ACCOUNT_ID || !env.D1_DATABASE_ID || !env.D1_EXPORT_API_TOKEN || !env.RESEARCH_EXPORT_KEY) {
        return json({success:false,error:"RESEARCH_EXPORT_CONFIG_MISSING",required:["CLOUDFLARE_ACCOUNT_ID","D1_DATABASE_ID","D1_EXPORT_API_TOKEN","RESEARCH_EXPORT_KEY"]},503);
      }
      let body:any={};
      try { body=await request.json(); } catch { return json({success:false,error:"INVALID_JSON"},400); }
      if (!body || String(body.key||"") !== String(env.RESEARCH_EXPORT_KEY)) return json({success:false,error:"UNAUTHORIZED"},401);
      const table=String(body.table||"").trim();
      if (!RESEARCH_EXPORT_TABLES.has(table)) return json({success:false,error:"TABLE_NOT_ALLOWED",allowed:[...RESEARCH_EXPORT_TABLES]},400);
      const bookmark=String(body.bookmark||"").trim();
      const payload:any={output_format:"polling"};
      if (bookmark) payload.current_bookmark=bookmark;
      else payload.dump_options={tables:[table]};
      const api=`https://api.cloudflare.com/client/v4/accounts/${encodeURIComponent(String(env.CLOUDFLARE_ACCOUNT_ID))}/d1/database/${encodeURIComponent(String(env.D1_DATABASE_ID))}/export`;
      let resp:Response;
      try {
        resp=await fetch(api,{method:"POST",headers:{"content-type":"application/json","authorization":`Bearer ${env.D1_EXPORT_API_TOKEN}`},body:JSON.stringify(payload)});
      } catch (e:any) { return json({success:false,error:"CLOUDFLARE_EXPORT_FETCH_FAILED",detail:e?.message??String(e)},502); }
      let cf:any=null;
      try { cf=await resp.json(); } catch { return json({success:false,error:"CLOUDFLARE_EXPORT_NON_JSON",http_status:resp.status},502); }
      if (!resp.ok || cf?.success===false) return json({success:false,error:"CLOUDFLARE_EXPORT_API_ERROR",http_status:resp.status,errors:cf?.errors??null,messages:cf?.messages??null},resp.status>=400&&resp.status<600?resp.status:502);
      const r=cf?.result??{};
      return json({success:true,worker:"cryptobot",version:VERSION,module:"D1_RESEARCH_EXPORT",table,status:r?.status??"running",bookmark:(r?.at_bookmark ?? bookmark ?? null),filename:r?.result?.filename??null,download_url:r?.result?.signed_url??null,error:r?.error??null,messages:r?.messages??[],safety:{sql_query_executed:false,d1_rows_modified:false,live_strategy_changed:false}});
    }

    export default {
              async fetch(request: Request, env: Env): Promise<Response> {
                const url = new URL(request.url);
                // Convenient alias for the original Stage15 dashboard, not a new trading API.
                if (request.method === 'GET' && (url.pathname === '/live-copy-dashboard' || url.pathname === '/live-copy-dashboard/')) {
                  return Response.redirect(new URL('/live-copy', request.url).toString(), 302);
                }
                const liveCopyResponse = await serveLiveCopyDashboard(request, env as any);
                if (liveCopyResponse) return liveCopyResponse;
                // Mobile-friendly, read-only control page. Token stays in browser memory only.
                if (request.method === "GET" && (url.pathname === "/trader-watch" || url.pathname === "/trader-watch/")) {
                  return new Response("<!doctype html><html lang=\"bg\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>Multi-Coin Trader Watch V2 PRE-LIVE</title><style>\n:root{color-scheme:dark}body{background:#0d1523;color:#e5ecf6;font:14px system-ui;margin:auto;max-width:1400px;padding:16px}h1{font-size:24px}small,.muted{color:#9eafc8}button,input{padding:10px;border-radius:9px;border:1px solid #38506e;background:#182b43;color:white}button{cursor:pointer;background:#2464bd}button:disabled{opacity:.5}.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px;margin:14px 0}.card{background:#17283d;padding:14px;border:1px solid #2c4561;border-radius:12px}.card b{display:block;font-size:23px;margin-top:5px}section{margin-top:22px;background:#121f31;padding:14px;border-radius:12px;overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap}td,th{padding:10px;border-bottom:1px solid #30445f;text-align:left}th{color:#9bb3d4}pre{max-height:220px;overflow:auto;white-space:pre-wrap}.pos{color:#6ce0ab}.neg{color:#ff8888}.bar{display:flex;gap:8px;flex-wrap:wrap;align-items:center}.tag{background:#274464;border-radius:6px;padding:5px 8px}</style></head><body>\n<h1>📊 MULTI-COIN TRADER WATCH <small>V2 PRE-LIVE · VIRTUAL ONLY</small></h1><p>Един адрес · всички PERP монети · $50 капитал · $1.10 маржин × 10x = $11 начален размер · без лимит на броя позиции · увеличения пропорционално · без реални поръчки</p><p class=\"muted\" id=\"wallet\">0x34fb5ec7d4e939161946340ea2a1f29254b893de</p>\n<div class=\"bar\"><input id=\"token\" type=\"password\" placeholder=\"TRADER_WATCH_TOKEN\" autocomplete=\"off\"><button onclick=\"act('start')\">▶ START</button><button onclick=\"act('stop')\">■ STOP</button><button onclick=\"reload()\">↻ REFRESH</button><button onclick=\"newSession()\">🆕 NEW SESSION</button><span class=\"tag\" id=\"state\">Зареждане...</span></div><p id=\"message\"></p>\n<section><h2>OVERVIEW</h2><div class=\"cards\" id=\"cards\"></div></section>\n<section><h2>TARGET LIVE POSITIONS · READ ONLY</h2><p class=\"muted\">Реални позиции на наблюдавания трейдър, директно от Hyperliquid. Не се копират автоматично. „Наблюдавана от“ не е действителното време на отваряне.</p><div class=\"bar\"><button onclick=\"loadTargetPositions()\">↻ Обнови TARGET</button><span class=\"tag\" id=\"targetPositionsState\">Зареждане...</span></div><table><thead><tr><th>Монета</th><th>Посока</th><th>Ливъридж</th><th>Количество</th><th>Стойност</th><th>Вход</th><th>Маркет</th><th>Маржин</th><th>Unrealized P/L</th><th>ROE</th><th>Наблюдавана от</th><th>Последна промяна</th><th>Активност</th></tr></thead><tbody id=\"targetLivePositions\"><tr><td colspan=\"13\">Зареждане...</td></tr></tbody></table></section>\n<section><h2>PRE-LIVE ACCUMULATION · V2.1 <span class=\"tag\">VIRTUAL ONLY</span></h2><p class=\"muted\">Отделна симулация с натрупване на ADD и PARTIAL_CLOSE до допустим размер. DIRECT V2 остава непроменен. Данните се появяват само ако Worker-ът връща pre_live_accumulation.</p><div class=\"cards\" id=\"preLiveCards\"><div class=\"card\">Очакване на данни от V2.1 Worker...</div></div><h3>PRE-LIVE OPEN POSITIONS</h3><table><thead><tr><th>Монета</th><th>Посока</th><th>Количество</th><th>Вход</th><th>Маркет</th><th>Маржин</th><th>Unrealized</th><th>Чакаща разлика $</th></tr></thead><tbody id=\"preLivePositions\"><tr><td colspan=\"8\">Няма заредени данни</td></tr></tbody></table><p class=\"muted\" id=\"preLiveNote\"></p></section>\n<section><h2>PRE-LIVE COMPARISON · $2 MARGIN × 10 = $20 <span class=\"tag\">VIRTUAL ONLY</span></h2><p class=\"muted\">Независима симулация върху същите нови сделки на трейдъра. Начален капитал $50; прагът за поръчка остава $10.40. Не променя V2.1 или DIRECT.</p><div class=\"cards\" id=\"preLive2Cards\"><div class=\"card\">Очакване на V2.2 Worker...</div></div><h3>$2 OPEN POSITIONS</h3><table><thead><tr><th>Монета</th><th>Посока</th><th>Количество</th><th>Вход</th><th>Маркет</th><th>Маржин</th><th>Unrealized</th><th>Чакаща разлика $</th></tr></thead><tbody id=\"preLive2Positions\"><tr><td colspan=\"8\">Няма данни</td></tr></tbody></table><p class=\"muted\" id=\"preLive2Note\"></p></section>\n<section><h2>OUR OPEN POSITIONS</h2><table><thead><tr><th>Монета</th><th>Посока</th><th>Размер $</th><th>Количество</th><th>Вход</th><th>Маркет</th><th>Маржин</th><th>Unrealized</th><th>Отворена</th></tr></thead><tbody id=\"positions\"></tbody></table></section>\n<section><h2>TARGET OPEN ORDERS · OBSERVER ONLY</h2><p class=\"muted\">Брой активни LIMIT поръчки на трейдъра: <b id=\"targetOpenOrderCount\">0</b>. Това не са отворени позиции.</p><p class=\"muted\">Поръчките са наблюдавани при последния poll. Изчезнала поръчка не доказва изпълнение.</p><table><thead><tr><th>Монета</th><th>BUY/SELL</th><th>Limit</th><th>Количество</th><th>OID</th><th>Забелязана</th></tr></thead><tbody id=\"targetOrders\"></tbody></table><h3>ORDER CHANGES</h3><table><thead><tr><th>София</th><th>Монета</th><th>Събитие</th><th>Цена</th><th>Количество</th><th>OID</th></tr></thead><tbody id=\"orderHistory\"></tbody></table><div class=\"bar\" style=\"margin-top:12px\"><button onclick=\"changeLogPage('orders',-1)\">◀ Предишна</button><span class=\"tag\" id=\"ordersPage\">1 / 1</span><button onclick=\"changeLogPage('orders',1)\">Следваща ▶</button></div></section>\n<section><h2>COIN PERFORMANCE</h2><table><thead><tr><th>Монета</th><th>Затворени</th><th>Печеливши</th><th>Брутен P/L</th><th>Такси</th><th>Нетен P/L</th></tr></thead><tbody id=\"coins\"></tbody></table></section>\n<section><h2>CLOSED TRADES</h2><table><thead><tr><th>Монета</th><th>Посока</th><th>Отворена</th><th>Затворена</th><th>Вход</th><th>Изход</th><th>Бруто</th><th>Такси</th><th>Нето</th></tr></thead><tbody id=\"closed\"></tbody></table><div class=\"bar\" style=\"margin-top:12px\"><button onclick=\"changeLogPage(\'closed\',-1)\">◀ Предишна</button><span class=\"tag\" id=\"closedPage\">1 / 1</span><button onclick=\"changeLogPage(\'closed\',1)\">Следваща ▶</button></div></section>\n<section><h2>ACTIVITY LOG</h2><table><thead><tr><th>София</th><th>Монета</th><th>Действие</th><th>Цена</th><th>Target преди → след</th><th>Нашето Δ</th><th>Оборот</th><th>Такса</th><th>Причина</th></tr></thead><tbody id=\"events\"></tbody></table><div class=\"bar\" style=\"margin-top:12px\"><button onclick=\"changeLogPage('events',-1)\">◀ Предишна</button><span class=\"tag\" id=\"eventsPage\">1 / 1</span><button onclick=\"changeLogPage('events',1)\">Следваща ▶</button></div></section>\n<section><h2>🔵 MULTI-COIN · ORDER/FILL MIRROR</h2><p class=\"muted\">Виртуално копиране на LIMIT поръчките и свързаните FILLS. Без реални поръчки.</p><button onclick=\"loadMultiMirror()\">↻ Обнови Mirror</button><span class=\"tag\" id=\"multiMirrorState\">Не е заредено</span><pre id=\"multiMirrorJson\" style=\"max-height:560px;white-space:pre-wrap;overflow:auto\">Натисни „Обнови Mirror“, за да видиш JSON.</pre></section>\n<section><h2>DIAGNOSTICS</h2><div class=\"bar\"><button onclick=\"loadMultiDiagnostics()\">🔎 Multi-Coin диагностика</button><span class=\"tag\" id=\"multiDiagState\">Не е проверено</span></div><pre id=\"multiDiagJson\" style=\"max-height:550px\">Натисни бутона за проверка.</pre><pre id=\"diagnostics\"></pre></section>\n<script>\nconst $=id=>document.getElementById(id),esc=x=>String(x??'—').replace(/[&<>\"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','\"':'&quot;','\\'':'&#39;'}[c]));const money=x=>Number.isFinite(+x)?'$'+(+x).toFixed(2):'—',num=x=>Number.isFinite(+x)?(+x).toFixed(6):'—',date=x=>x?new Date(x).toLocaleString('bg-BG',{timeZone:'Europe/Sofia'})+' София':'—';\nasync function api(path,method='GET'){const t=$('token').value.trim();if(!t)throw Error('Въведи TRADER_WATCH_TOKEN');const r=await fetch('/trader-watch/multi/'+path,{method,headers:{authorization:'Bearer '+t},cache:'no-store'});const d=await r.json();if(!r.ok||d.ok===false)throw Error(d.error||JSON.stringify(d));return d;}\nfunction card(k,v){return '<div class=\"card\">'+esc(k)+'<b>'+esc(v)+'</b></div>'}function tr(cols){return '<tr>'+cols.map(c=>'<td>'+esc(c)+'</td>').join('')+'</tr>'}\nlet targetPositionsCount=\"—\";\nconst logPager={orders:{rows:[],page:0},events:{rows:[],page:0},closed:{rows:[],page:0}};const LOG_PAGE_SIZE=10;\nfunction changeLogPage(kind,delta){const p=logPager[kind];const max=Math.max(1,Math.ceil(p.rows.length/LOG_PAGE_SIZE));p.page=Math.max(0,Math.min(max-1,p.page+delta));renderLogPage(kind);}\nfunction renderLogPage(kind){const p=logPager[kind],max=Math.max(1,Math.ceil(p.rows.length/LOG_PAGE_SIZE));p.page=Math.min(p.page,max-1);const rows=p.rows.slice(p.page*LOG_PAGE_SIZE,(p.page+1)*LOG_PAGE_SIZE);if(kind==='closed'){$('closed').innerHTML=rows.map(p=>tr([p.coin,p.direction,date(p.opened),date(p.closed),num(p.entry),num(p.exit),money(p.gross),money(p.fees),money(p.net)])).join('')||'<tr><td colspan=\"9\">Няма затворени сделки</td></tr>';}else if(kind==='orders'){$('orderHistory').innerHTML=rows.map(x=>tr([date(x.at),x.coin,x.action,num(x.limitPx),num(x.size),x.oid])).join('')||'<tr><td colspan=\"6\">Няма промени</td></tr>';}else{$('events').innerHTML=rows.map(x=>tr([date(x.at),x.coin,x.action,num(x.price),num(x.target_before)+' → '+num(x.target_after),num(x.virtual_delta),money(x.notional),money(x.fee),x.reason||'—'])).join('')||'<tr><td colspan=\"9\">Няма събития</td></tr>';}$(kind+'Page').textContent='Страница '+(p.page+1)+' / '+max+' · '+p.rows.length+' записа';}\nfunction renderPreLive(s){const v=s.pre_live_accumulation;if(!v){$('preLiveCards').innerHTML='<div class=\"card\">PRE-LIVE не е наличен в текущия Worker. Не са показани измислени резултати.</div>';$('preLivePositions').innerHTML='<tr><td colspan=\"8\">Необходим е V2.1 Worker</td></tr>';$('preLiveNote').textContent='DIRECT V2 продължава да работи.';return;}const m=(n)=>money(Number(n)||0),pct=(n)=>Number(n||0).toFixed(2)+'%',fields=[['EQUITY',m(v.equity_usd)],['ROI',pct(v.roi_pct)],['REALIZED NET',m(v.realized_net_usd)],['FEES',m(v.fees_usd)],['UNREALIZED',m(v.unrealized_usd)],['FREE MARGIN',m(v.free_margin_usd)],['USED MARGIN',m(v.used_margin_usd)],['TURNOVER',m(v.turnover_usd)],['EXECUTED ORDERS',v.executed_orders||0],['DEFERRED ADD',v.deferred_add_events||0],['DEFERRED CLOSE',v.deferred_reduction_events||0],['MARGIN BLOCKS',v.blocked_margin_events||0],['CLOSED',v.closed||0],['WIN RATE',pct(v.win_rate_pct)],['AVG PENDING DELAY',v.average_pending_delay_ms==null?'—':(v.average_pending_delay_ms/1000).toFixed(1)+'s'],['MIN ORDER',m(v.minimum_notional_usd)]];$('preLiveCards').innerHTML=fields.map(([k,val])=>'<div class=\"card\">'+k+'<b>'+val+'</b></div>').join('');$('preLivePositions').innerHTML=(v.positions||[]).map(p=>tr([p.coin,Number(p.qty)>0?'LONG':'SHORT',num(p.qty),num(p.avg),num(p.mark),money(Math.abs(p.qty*p.mark)/10),money(p.unrealized),money(p.pending_delta_usd)])).join('')||'<tr><td colspan=\"8\">Няма отворени позиции</td></tr>';$('preLiveNote').textContent='Metadata '+(v.metadata_loaded?'заредена':'не е заредена')+' · Симулация, не реални изпълнения. Funding и slippage не са включени.';}\nfunction renderPreLive2(s){const v=s.pre_live_comparison_2usd;if(!v){$('preLive2Cards').innerHTML='<div class=\"card\">Няма данни от V2.2 Worker</div>';$('preLive2Positions').innerHTML='<tr><td colspan=\"8\">Очакване на Worker</td></tr>';return;}const b=s.pre_live_accumulation;const fields=[['EQUITY',money(v.equity_usd)],['ROI',Number(v.roi_pct||0).toFixed(2)+'%'],['REALIZED NET',money(v.realized_net_usd)],['FEES',money(v.fees_usd)],['UNREALIZED',money(v.unrealized_usd)],['FREE MARGIN',money(v.free_margin_usd)],['USED MARGIN',money(v.used_margin_usd)],['TURNOVER',money(v.turnover_usd)],['EXECUTED ORDERS',v.executed_orders||0],['DEFERRED ADD',v.deferred_add_events||0],['DEFERRED CLOSE',v.deferred_reduction_events||0],['MARGIN BLOCKS',v.blocked_margin_events||0],['CLOSED',v.closed||0],['WIN RATE',Number(v.win_rate_pct||0).toFixed(2)+'%'],['MIN ORDER',money(v.minimum_notional_usd)],['Δ EXECUTED vs $1.04',b?(v.executed_orders||0)-(b.executed_orders||0):'—'],['Δ NET vs $1.04',b?money((v.realized_net_usd||0)-(b.realized_net_usd||0)):'—']];$('preLive2Cards').innerHTML=fields.map(([k,val])=>card(k,val)).join('');$('preLive2Positions').innerHTML=(v.positions||[]).map(p=>tr([p.coin,Number(p.qty)>0?'LONG':'SHORT',num(p.qty),num(p.avg),num(p.mark),money(Math.abs(p.qty*p.mark)/10),money(p.unrealized),money(p.pending_delta_usd)])).join('')||'<tr><td colspan=\"8\">Няма отворени позиции</td></tr>';$('preLive2Note').textContent='Обработени събития: '+(v.events_processed||0)+' · При съществуваща сесия $2 започва от момента на внедряване; за честно сравнение стартирай NEW SESSION.';}\nasync function reload(){try{const [s,e,c,o]=await Promise.all([api('status'),api('events?limit=200'),api('closed?limit=200'),api('orders?limit=100')]);renderPreLive(s);renderPreLive2(s);$('state').textContent=s.active?'🟢 RUNNING':'⚪ STOPPED';$('cards').innerHTML=[['Капитал',money(s.initial_usd)],['EQUITY',money(s.equity_usd)],['ROI',(s.roi_pct??0).toFixed(2)+'%'],['Свободен маржин',money(s.free_margin_usd)],['Използван маржин',money(s.used_margin_usd)],['Реализиран бруто',money(s.realized_gross_usd)],['Такси',money(s.fees_usd)],['Реализиран нето',money(s.net_realized_usd)],['Нереализиран',money(s.unrealized_usd)],['Оборот',money(s.turnover_usd)],['НАШИ OPEN POSITIONS',s.open_count||0],['Затворени',s.closed_count||0],['WIN RATE',(s.win_rate_pct??0).toFixed(2)+'%'],['Обработени изпълнения',s.processed_fills||0],['Пропуснати',s.skipped_fills||0],['COPY ACCURACY',s.copy_accuracy_pct==null?'—':s.copy_accuracy_pct.toFixed(2)+'%'],['Accuracy sample',s.copy_accuracy_sample||0],['Target Maker fills',s.maker_target_fills||0],['Target Taker fills',s.taker_target_fills||0],['TARGET OPEN ORDERS',(o.active||[]).length],['TARGET OPEN POSITIONS',targetPositionsCount]].map(x=>card(...x)).join('');$('positions').innerHTML=(s.open_positions||[]).map(p=>tr([p.coin,p.direction,money(p.notional),num(p.qty),num(p.avg),num(p.mark),money(p.margin),money(p.unrealized),date(p.opened)])).join('')||'<tr><td colspan=\"9\">Няма отворени виртуални позиции</td></tr>';\n$('targetOpenOrderCount').textContent=(o.active||[]).length;$('targetOrders').innerHTML=(o.active||[]).map(p=>tr([p.coin,p.side,num(p.limitPx),num(p.size),p.oid,date(p.firstSeen)])).join('')||'<tr><td colspan=\"6\">Няма наблюдавани отворени поръчки</td></tr>';logPager.orders.rows=o.history||[];renderLogPage('orders');logPager.closed.rows=c.rows||[];renderLogPage('closed');\nlogPager.events.rows=e.rows||[];renderLogPage('events');\nconst coins={};for(const p of c.rows||[]){const z=coins[p.coin]||(coins[p.coin]={n:0,w:0,g:0,f:0,net:0});z.n++;z.w+=p.net>0?1:0;z.g+=p.gross;z.f+=p.fees;z.net+=p.net;}$('coins').innerHTML=Object.entries(coins).map(([coin,p])=>tr([coin,p.n,p.w,money(p.g),money(p.f),money(p.net)])).join('')||'<tr><td colspan=\"6\">Няма затворени сделки</td></tr>';\n$('diagnostics').textContent=JSON.stringify({session:s.session_id,last_poll:date(s.last_poll),last_error:s.last_error,ignored_inherited_coins:s.ignored_inherited_coins,fee_assumptions:s.fee_assumptions,orders_last_poll:date(s.open_orders_last_poll),orders_error:s.open_orders_error,copy_accuracy_note:\"Only actionable fills observed after upgrade; excludes inherited baseline; not a real maker fill probability\",limitations:s.limitations},null,2);$('message').textContent='Обновено '+new Date().toLocaleTimeString('bg-BG',{timeZone:'Europe/Sofia'});loadTargetPositions();}catch(e){$('message').textContent='Грешка: '+e;}}\n\nasync function loadTargetPositions(){const st=$('targetPositionsState');st.textContent='Зареждане...';try{const d=await api('target-positions');targetPositionsCount=d.count;$('targetLivePositions').innerHTML=(d.positions||[]).map(p=>tr([p.coin,p.direction,p.leverage?p.leverage+'x':'—',num(p.qty),money(p.notional),num(p.entry),num(p.mark),money(p.margin),money(p.unrealized),(Number(p.roe)||0).toFixed(2)+'%',date(p.first_seen),date(p.last_observed_change),p.activity])).join('')||'<tr><td colspan=\"13\">Няма отворени позиции</td></tr>';st.textContent='✓ '+d.count+' позиции · '+new Date().toLocaleTimeString('bg-BG',{timeZone:'Europe/Sofia'});const cards=$('cards');const labels=Array.from(document.querySelectorAll('#cards .card'));for(const el of labels){if(el.firstChild?.textContent==='TARGET OPEN POSITIONS'){const b=el.querySelector('b');if(b)b.textContent=d.count;}}}catch(e){st.textContent='Грешка: '+e;$('targetLivePositions').innerHTML='<tr><td colspan=\"13\">'+esc(String(e))+'</td></tr>';}}\nasync function loadMultiDiagnostics(){\n const state=$('multiDiagState'),out=$('multiDiagJson');\n state.textContent='Проверява...';\n // Independent calls: a failing events endpoint must not hide status diagnostics.\n const [sr,er]=await Promise.allSettled([api('status'),api('events?limit=10')]);\n const result={checked_at:new Date().toISOString()};\n if(sr.status==='fulfilled'){\n   const s=sr.value;\n   Object.assign(result,{session_id:s.session_id,active:s.active,version:s.version,\n     last_poll:s.last_poll,last_poll_sofia:date(s.last_poll),\n     last_error:s.last_error,pending_audit_writes:s.pending_audit_writes??'НЕ СЕ ВРЪЩА ОТ WORKER',\n     processed_fills:s.processed_fills,skipped_fills:s.skipped_fills,\n     open_count:s.open_count,closed_count:s.closed_count});\n }else result.status_error=String(sr.reason);\n if(er.status==='fulfilled'){\n   result.events_count_returned=(er.value.rows||[]).length;\n   result.last_event=(er.value.rows||[])[0]||null;\n }else result.events_error=String(er.reason);\n out.textContent=JSON.stringify(result,null,2);\n state.textContent=sr.status==='fulfilled'&&er.status==='fulfilled'?'✓ Диагностиката е готова':'⚠ Частична грешка';\n}\nasync function loadMultiMirror(){const state=$('multiMirrorState'),out=$('multiMirrorJson');state.textContent='Зареждане...';try{const data=await api('mirror?limit=100');out.textContent=JSON.stringify(data,null,2);state.textContent='✓ Обновено '+new Date().toLocaleTimeString('bg-BG',{timeZone:'Europe/Sofia'});}catch(e){state.textContent='Грешка';out.textContent=String(e);}}\nasync function act(a){try{await api(a,'POST');await reload()}catch(e){$('message').textContent='Грешка: '+e}}async function newSession(){if(!confirm('Спри първо наблюдението. Създай нова V2 PRE-LIVE сесия $50? Старите данни остават в D1. Старата история остава в D1.'))return;await act('new-session')}\nsetInterval(()=>{if($('token').value&&!document.hidden){reload();loadTargetPositions();}},15000);\n</script></body></html>\n", {headers:{"content-type":"text/html; charset=utf-8","cache-control":"no-store","content-security-policy":"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'"}});
                }
                if (url.pathname.startsWith('/trader-watch/')) {
                  if (!env.TRADER_WATCH) return json({ok:false,error:'TRADER_WATCH_BINDING_MISSING'},503);
                  const expected = (env as any).TRADER_WATCH_TOKEN;
                  if (!expected || request.headers.get('authorization') !== `Bearer ${expected}`)
                    return json({ok:false,error:'UNAUTHORIZED'},401);
                  const action=url.pathname.slice('/trader-watch/'.length);
                  if (!['start','stop','status','audit','mirror','v4','actions','reset','execution-audit','pipeline-audit','snapshot-audit','virtual-pl','virtual-new-session','virtual-v46-archive','virtual-v465-archive','multi/start','multi/stop','multi/status','multi/events','multi/orders','multi/closed','multi/mirror','multi/target-positions','multi/new-session'].includes(action))return json({ok:false,error:'NOT_FOUND'},404);
                  const stub=env.TRADER_WATCH.getByName('btc-trader-watch-v1');
                  const upstream = await stub.fetch(`https://trader-watch/${action}${url.search}`, {method:request.method});
                  if (action === 'pipeline-audit' && upstream.status === 404) {
                    let detail: any = null;
                    try { detail = await upstream.clone().json(); } catch {}
                    let deployedVersion: string | null = null;
                    try {
                      const probe = await stub.fetch('https://trader-watch/status', {method:'GET'});
                      const status: any = await probe.json();
                      deployedVersion = status?.version ?? null;
                    } catch {}
                    return json({ok:false,error:'PIPELINE_AUDIT_NOT_IN_DEPLOYED_DURABLE_OBJECT',
                      detail:'The index route is present, but the bound TraderWatch Durable Object returned HTTP 404. Deploy the V4.4 trader-watch.ts module with the index.ts in the SAME Worker deployment.',
                      index_route:'pipeline-audit',do_http_status:404,do_response:detail,
                      do_reported_version:deployedVersion,expected_do_version:'BTC TRADER WATCH V4.5.2 SNAPSHOT VERIFICATION',
                      reset_required:false,history_preserved:true},409);
                  }
                  return upstream;
                }

                // HYPERLIQUID TOP 50 — public, read-only market diagnostics.
                // No D1 access, no trading, no changes to the SWING universe.
                if (request.method === "GET" && url.pathname === "/hyperliquid-top50") {
                  try {
                    const [meta, contexts] = await hyperliquid({ type: "metaAndAssetCtxs" });
                    if (!Array.isArray(meta?.universe) || !Array.isArray(contexts)) {
                      return json({ success: false, error: "INVALID_HYPERLIQUID_RESPONSE" }, 502);
                    }
                    const existing = new Set([
                      "BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "AVAX", "LINK", "SUI", "HYPE",
                      "ADA", "LTC", "BCH", "AAVE", "UNI", "NEAR", "OP", "ARB", "WIF", "TRX"
                    ]);
                    const all = meta.universe.map((asset: any, i: number) => {
                      const ctx = contexts[i];
                      if (!ctx || asset?.isDelisted === true) return null;
                      const volume = Number(ctx.dayNtlVlm);
                      const mark = Number(ctx.markPx);
                      const oiUnits = Number(ctx.openInterest);
                      if (!Number.isFinite(volume) || volume < 0) return null;
                      return {
                        coin: String(asset.name), volume_24h_usd: volume,
                        open_interest_usd: Number.isFinite(mark) && Number.isFinite(oiUnits) ? mark * oiUnits : null,
                        max_leverage: asset.maxLeverage ?? null,
                        current_swing: existing.has(String(asset.name))
                      };
                    }).filter((x: any) => x !== null).sort((a: any, b: any) => b.volume_24h_usd - a.volume_24h_usd);
                    // Apply eligibility BEFORE ranking, then fill 50 from all active markets.
                    const filters = { min_volume_24h_usd: 1_000_000, min_open_interest_usd: 1_000_000, min_max_leverage: 5 };
                    const eligible = all.filter((x: any) =>
                      x.volume_24h_usd >= filters.min_volume_24h_usd &&
                      typeof x.open_interest_usd === "number" && x.open_interest_usd >= filters.min_open_interest_usd &&
                      Number(x.max_leverage) >= filters.min_max_leverage
                    );
                    const top50 = eligible.slice(0, 50).map((x: any, i: number) => ({ rank: i + 1, ...x }));
                    const included = top50.filter((x: any) => x.current_swing).map((x: any) => x.coin);
                    const missing = [...existing].filter(x => !included.includes(x));
                    const output = {
                      success: true, source: "Hyperliquid native perpetuals / metaAndAssetCtxs",
                      ranked_by: "24h notional volume (USD)", fetched_at: new Date().toISOString(),
                      total_active_markets: all.length, eligible_markets: eligible.length, filters, selected_markets: top50.length, current_swing_in_top50: included.length,
                      current_swing_outside_top50: missing, top50,
                      safety: { read_only: true, d1_queries: 0, trading_changed: false, universe_changed: false }
                    };
                    if (url.searchParams.get("format") === "json") return json(output);
                    const esc = (v: any) => String(v ?? "—").replace(/[&<>"']/g, (c: string) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;", "'": "&#39;" } as Record<string,string>)[c]);
                    const usd = (v: number | null) => v === null ? "—" : new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 }).format(v);
                    const rows = top50.map((x: any) => `<tr><td>${x.rank}</td><td><b>${esc(x.coin)}</b></td><td>${usd(x.volume_24h_usd)}</td><td>${usd(x.open_interest_usd)}</td><td>${x.current_swing ? "✅ EXISTING" : "🆕 NEW"}</td></tr>`).join("");
                    const html = `<!doctype html><html lang="bg"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Hyperliquid TOP 50</title><style>body{font-family:system-ui;background:#0b1220;color:#eef3fb;margin:0;padding:16px}main{max-width:1000px;margin:auto}a{color:#8fc5ff}table{border-collapse:collapse;width:100%;font-size:13px}td,th{padding:10px 7px;border-bottom:1px solid #26364d;text-align:left;white-space:nowrap}th{position:sticky;top:0;background:#17243a}.wrap{overflow-x:auto}.muted{color:#9fb1c9}</style></head><body><main><h1>📊 Hyperliquid TOP 50</h1><p>Подредени по 24h Volume след филтри · ${esc(output.fetched_at)}</p><p><b>Филтри:</b> Volume ≥ $1M · OI ≥ $1M · Max leverage ≥ 5x · <b>Избрани:</b> ${top50.length}/50 · <b>Подходящи пазари:</b> ${eligible.length}</p><p><b>Сегашни SWING в TOP 50:</b> ${included.length}/20 · <b>Извън TOP 50:</b> ${esc(missing.join(", ") || "няма")}</p><p class="muted">Само основните perpetual пазари. Филтриране преди TOP 50. Няма D1 заявки, промени по стратегията или сделки.</p><p><a href="?format=json">Покажи JSON за копиране</a></p><div class="wrap"><table><thead><tr><th>#</th><th>Монета</th><th>Volume 24h ($)</th><th>Open Interest ($)</th><th>SWING</th></tr></thead><tbody>${rows}</tbody></table></div></main></body></html>`;
                    return new Response(html, { headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" } });
                  } catch (error: any) {
                    return json({ success: false, error: "TOP50_FETCH_FAILED", detail: String(error?.message ?? error) }, 502);
                  }
                }

                // SWING HUNTER V1 — all future module routes are delegated here.
                // Separate module; no changes to existing LIVE strategy code.
                if (url.pathname === "/swing-hunter" ||
                    url.pathname === "/swing-hunter/monitor" ||
                    url.pathname === "/swing-hunter/live-monitor" ||
                    url.pathname === "/swing-hunter/ab" ||
                    url.pathname === "/api/swing" ||
                    url.pathname.startsWith("/api/swing/")) {
                  return handleSwingHunterRequest(request, env);
                }


                // V1.11.55 — mobile-friendly D1 research export.
                // GET renders the control page; POST starts/polls the Cloudflare export.
                if (url.pathname === "/admin/research-export/download") {
                  if (request.method !== "GET") return json({success:false,error:"METHOD_NOT_ALLOWED"},405);
                  if (!env.RESEARCH_EXPORT_KEY || String(url.searchParams.get("key")||"") !== String(env.RESEARCH_EXPORT_KEY)) return json({success:false,error:"UNAUTHORIZED"},401);
                  const signedUrl=String(url.searchParams.get("url")||"");
                  if (!signedUrl) return json({success:false,error:"DOWNLOAD_URL_MISSING"},400);
                  let parsed:URL;
                  try { parsed=new URL(signedUrl); } catch { return json({success:false,error:"INVALID_DOWNLOAD_URL"},400); }
                  if (parsed.protocol !== "https:") return json({success:false,error:"INVALID_DOWNLOAD_PROTOCOL"},400);
                  const requested=String(url.searchParams.get("filename")||"research-export.sql");
                  const filename=(requested.replace(/[^a-zA-Z0-9._-]+/g,"_").slice(0,120)||"research-export.sql");
                  let upstream:Response;
                  try { upstream=await fetch(signedUrl,{method:"GET",redirect:"follow"}); }
                  catch(e:any){ return json({success:false,error:"EXPORT_DOWNLOAD_FETCH_FAILED",detail:e?.message??String(e)},502); }
                  if (!upstream.ok || !upstream.body) return json({success:false,error:"EXPORT_DOWNLOAD_UPSTREAM_ERROR",http_status:upstream.status},502);
                  const h=new Headers();
                  h.set("content-type","application/octet-stream");
                  h.set("content-disposition",`attachment; filename="${filename}"`);
                  h.set("cache-control","no-store");
                  const len=upstream.headers.get("content-length"); if(len) h.set("content-length",len);
                  return new Response(upstream.body,{status:200,headers:h});
                }

                if (url.pathname === "/admin/research-export") {
                  if (request.method === "GET") return researchExportPage();
                  if (request.method === "POST") return handleResearchExport(request, env);
                  return json({success:false,error:"METHOD_NOT_ALLOWED"},405);
                }

                if (request.method === "OPTIONS") {
                  return new Response(null, {
                    headers: {
                      "access-control-allow-origin": "*",
                      "access-control-allow-methods": "GET, OPTIONS",
                      "access-control-allow-headers": "content-type",
                    },
                  });
                }

                // V1.9.26 SAFE BRIDGE DIAGNOSTIC
                // Tests Worker -> SELF -> Worker routing only.
                // It NEVER calls executeProgressiveWsTrigger, never reads the private key,
                // never signs, and never calls Hyperliquid /exchange.
                if (request.method === "GET" && url.pathname === "/progressive-bridge-diagnostic") {
                  if (!env.SELF) {
                    return json({
                      success:false,
                      worker:"cryptobot",
                      version:VERSION,
                      diagnostic:"PROGRESSIVE_BRIDGE_DIAGNOSTIC",
                      error:"SELF_BINDING_MISSING",
                      safety:{
                        execution_function_called:false,
                        private_key_read:false,
                        signing_performed:false,
                        exchange_endpoint_called:false,
                        order_sent:false,
                        order_modified:false,
                        order_cancelled:false
                      }
                    },503);
                  }

                  try {
                    const probe=await env.SELF.fetch("https://cryptobot.internal/internal/progressive-bridge-probe",{
                      method:"GET",
                      headers:{"x-cryptobot-internal-probe":"v1.9.26"}
                    });
                    const probeJson:any=await probe.json().catch(()=>null);
                    const ok=probe.ok && probeJson?.probe==="SELF_ROUTE_OK";
                    return json({
                      success:ok,
                      worker:"cryptobot",
                      version:VERSION,
                      diagnostic:"PROGRESSIVE_BRIDGE_DIAGNOSTIC",
                      self_binding:true,
                      self_route:{
                        http_status:probe.status,
                        ok,
                        response:probeJson
                      },
                      execution_module:{
                        wired:true,
                        live_execution_invoked:false,
                        expected_live_gate:"LIVE_TRADING_DISABLED"
                      },
                      safety:{
                        execution_function_called:false,
                        private_key_read:false,
                        signing_performed:false,
                        exchange_endpoint_called:false,
                        order_sent:false,
                        order_modified:false,
                        order_cancelled:false
                      }
                    },ok?200:502);
                  } catch(error:any) {
                    return json({
                      success:false,
                      worker:"cryptobot",
                      version:VERSION,
                      diagnostic:"PROGRESSIVE_BRIDGE_DIAGNOSTIC",
                      error:"SELF_ROUTE_FAILED",
                      message:error?.message??String(error),
                      safety:{
                        execution_function_called:false,
                        private_key_read:false,
                        signing_performed:false,
                        exchange_endpoint_called:false,
                        order_sent:false,
                        order_modified:false,
                        order_cancelled:false
                      }
                    },502);
                  }
                }

                // Internal probe target. Harmless routing acknowledgement only.
                if (
                  request.method === "GET" &&
                  url.pathname === "/internal/progressive-bridge-probe" &&
                  request.headers.get("x-cryptobot-internal-probe") === "v1.9.26"
                ) {
                  return json({
                    success:true,
                    probe:"SELF_ROUTE_OK",
                    worker:"cryptobot",
                    version:VERSION,
                    execution_function_called:false,
                    exchange_request_sent:false
                  });
                }

                if (request.method === "POST" && url.pathname === "/internal/progressive-execute") {
                  try {
                    const body:any=await request.json().catch(()=>({}));
                    const ledgerId=Number(body?.ledgerId??body?.ledger_id);
                    const targetStage=Number(body?.targetStage??body?.target_stage);
                    if(!Number.isInteger(ledgerId)||ledgerId<=0||!Number.isInteger(targetStage)||targetStage<=0)
                      return json({success:false,error:"INVALID_LEDGER_OR_STAGE"},400);
                    const result=await executeProgressiveWsTrigger(env as any,ledgerId,targetStage);
                    return json({success:result?.success===true,worker:"cryptobot",version:VERSION,module:"WS_LIVE_PROGRESSIVE_BRIDGE",...result},result?.success===true?200:409);
                  } catch(error:any) {
                    return json({success:false,worker:"cryptobot",version:VERSION,error:"PROGRESSIVE_EXECUTION_BRIDGE_FAILED",message:error?.message??String(error)},500);
                  }
                }

                if (request.method !== "GET") {
                  return json(
                    {
                      success: false,
                      error: "METHOD_NOT_ALLOWED",
                    },
                    405
                  );
                }

                // ROOT
                if (url.pathname === "/") {
                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "READ_ONLY",
                    trading: "LIVE_EXECUTION_MODULE",
                    source: "HYPERLIQUID",
                    tracked_coins: TRACKED_COINS,

                    engines: {
                      chart: true,
                      closed_candle_fix: true,
                      order_book: true,
                      derivatives_context: true,
                      oi_change: true,
                      d1_snapshot_history: true,
                      l2_persistence: true,
                      news_x: true,
                      x_optional_bearer_token: true,
                      official_rss: true,
                      fast_news_engine: true,
                      cftc_rss: true,
                      stale_news_hard_expiry: true,
                      paper_trading: true,
                      real_trading: false,
                    },

                    endpoints: {
                      health: "/health",
                      market: "/market",
                      candles:
                        "/candles?coin=BTC&interval=1m&limit=60",
                      book: "/book?coin=BTC",
                      chart: "/chart?coin=BTC",
                      charts: "/charts",
                      signal: "/signal?coin=BTC",
                      signals: "/signals",
                      news: "/news",
                      news_score: "/news-score?coin=BTC",
                      final_signal: "/final-signal?coin=BTC",
                      final_signals: "/final-signals",
                      history: "/history?coin=BTC&minutes=20",
                      snapshot_status: "/snapshot-status?coin=BTC",
                      paper_status: "/paper-status",
                      paper_candidate: "/paper-candidate?coin=BTC",
                      paper_trades: "/paper-trades?status=ALL&limit=50",
                      paper_summary: "/paper-summary",
                      paper_analytics: "/paper-analytics",
                      paper_observations: "/paper-observations?limit=100",
                      episodes: "/episodes?limit=50",
                      episode_analytics: "/episode-analytics",
                      episode_candidates: "/episode-candidates",
                      crossings_65: "/crossings-65?limit=100",
                      mechanical_vs_raw: "/mechanical-vs-raw?limit=30",
                      control_crossings_60_64: "/crossings-60-64?limit=100",
                      control_60_64_analytics: "/crossing-60-64-analytics",
                      control_60_64_tp_sl_matrix: "/tp-sl-matrix-60-64",
                      crossing_65_analytics: "/crossing-65-analytics",
                      tp_sl_matrix: "/tp-sl-matrix",
                      tp_sl_matrix_by_side: "/tp-sl-matrix-by-side",
                      time_exit_analysis: "/time-exit-analysis?side=ALL",
                      be_extend_analysis: "/be-extend-analysis?side=ALL",
                      progressive_sl_analysis: "/progressive-sl-analysis?side=ALL",
                      short_sl015_analysis: "/short-sl015-analysis",
                      forward_long_shadow: "/forward-long-shadow",
                      forward_long_shadow_dashboard: "/forward-long-shadow-dashboard",
                      initial_sl_forward_shadow: "/live-sl-recovery-analysis",
                      alignment_15m_analysis: "/15m-alignment-analysis",
                      order_wire_audit: "/order-wire-audit?limit=500",
                      debug: "/debug-hyperliquid",
                      progressive_ws_shadow: "/progressive-monitor/shadow-status",
                      swing_research: "/swing-research",
                      swing_scan_manual: "/swing-scan?force=1",
                      inverse_direction_shadow: "/inverse-direction-shadow?limit=300",
                      pullback_retest_shadow: "/pullback-retest-shadow",
                      research_tracking_keep_last: "/research-tracking",
                    },

                    next_version:
                      "V1.9.13 — ACTIVE ASSET READ ONLY DIAGNOSTIC",
                  });
                }

                // HEALTH
                if (url.pathname === "/health") {
                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    status: "ONLINE",
                    mode: "READ_ONLY",
                    trading: false,
                    timestamp: Date.now(),
                  });
                }

                // MARKET
                if (url.pathname === "/market") {
                  try {
                    return json({
                      success: true,
                      ...(await getMarket()),
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "MARKET_FETCH_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // CANDLES
                if (url.pathname === "/candles") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  const interval =
                    url.searchParams.get("interval") ?? "1m";

                  let limit = Number(
                    url.searchParams.get("limit") ?? "60"
                  );

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  if (
                    !(ALLOWED_INTERVALS as readonly string[]).includes(
                      interval
                    )
                  ) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_INTERVAL",
                        allowed: ALLOWED_INTERVALS,
                      },
                      400
                    );
                  }

                  if (!Number.isFinite(limit)) limit = 60;

                  limit = Math.max(
                    1,
                    Math.min(500, Math.floor(limit))
                  );

                  try {
                    return json({
                      success: true,
                      ...(await getCandles(coin, interval, limit)),
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "CANDLE_FETCH_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // BOOK
                if (url.pathname === "/book") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  try {
                    return json({
                      success: true,
                      ...(await getBook(coin)),
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "BOOK_FETCH_FAILED",
                        coin,
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // CHART
                if (url.pathname === "/chart") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  try {
                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "READ_ONLY",
                      ...(await buildChart(coin)),
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "CHART_ENGINE_FAILED",
                        coin,
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // CHARTS
                if (url.pathname === "/charts") {
                  const started = Date.now();

                  try {
                    const results = await Promise.all(
                      TRACKED_COINS.map((coin) => buildChart(coin))
                    );

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "READ_ONLY",
                      source: "HYPERLIQUID",
                      trading: "DISABLED",
                      timestamp: Date.now(),
                      processing_ms: Date.now() - started,
                      total: results.length,
                      charts: results,
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "ALL_CHARTS_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // SIGNAL
                if (url.pathname === "/signal") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  try {
                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "READ_ONLY",
                      trading: "DISABLED",
                      ...(await buildSignal(coin, env)),
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "SIGNAL_ENGINE_FAILED",
                        coin,
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // SIGNALS
                if (url.pathname === "/signals") {
                  const started = Date.now();

                  try {
                    const results = await Promise.all(
                      TRACKED_COINS.map((coin) => buildSignal(coin, env))
                    );

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "READ_ONLY",
                      source: "HYPERLIQUID",
                      trading: "DISABLED",
                      timestamp: Date.now(),
                      processing_ms: Date.now() - started,
                      total: results.length,
                      signals: results,
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "ALL_SIGNALS_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // NEWS RAW + SCORES
                if (url.pathname === "/news") {
                  try {
                    const data = await buildNewsOnly(env);

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "READ_ONLY",
                      ...data,
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "NEWS_ENGINE_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // NEWS SCORE FOR ONE COIN
                if (url.pathname === "/news-score") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  try {
                    const data = await buildNewsOnly(env);

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "READ_ONLY",
                      coin,
                      x: data.x,
                      official_feeds: data.official_feeds,
                      news_x: data.scores[coin],
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "NEWS_SCORE_FAILED",
                        coin,
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // FINAL MARKET + NEWS SIGNAL
                if (url.pathname === "/final-signal") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  try {
                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "READ_ONLY",
                      trading: "DISABLED",
                      ...(await buildFinalSignal(coin, env)),
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "FINAL_SIGNAL_FAILED",
                        coin,
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // ALL FINAL SIGNALS
                if (url.pathname === "/final-signals") {
                  const started = Date.now();

                  try {
                    // Load news once and reuse it for all five coins.
                    const newsData = await buildNewsOnly(env);

                    const results = await Promise.all(
                      TRACKED_COINS.map((coin) =>
                        buildFinalSignal(coin, env, newsData)
                      )
                    );

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "READ_ONLY",
                      trading: "DISABLED",
                      timestamp: Date.now(),
                      processing_ms: Date.now() - started,
                      total: results.length,
                      x: newsData.x,
                      official_feeds: newsData.official_feeds,
                      signals: results,
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "ALL_FINAL_SIGNALS_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // V1.6.6 EPISODE CANDIDATES DIAGNOSTIC
                // Shows why each tracked coin is or is not creating an episode.
                // READ ONLY: does not create/close episodes or paper trades.
                if (url.pathname === "/episode-candidates") {
                  if (!env.DB) {
                    return json(
                      { success: false, error: "D1_NOT_BOUND" },
                      503
                    );
                  }

                  await ensurePaperTables(env);
                  const started = Date.now();

                  try {
                    // One news load reused across all five coins, matching /final-signals.
                    const newsData = await buildNewsOnly(env);
                    const finalSignals = await Promise.all(
                      TRACKED_COINS.map((coin) =>
                        buildFinalSignal(coin, env, newsData)
                      )
                    );

                    const candidates: any[] = [];

                    for (let i = 0; i < TRACKED_COINS.length; i++) {
                      const coin = TRACKED_COINS[i];
                      const fs: any = finalSignals[i];
                      const signed = Number(fs?.final?.signed_score ?? 0);
                      const absScore = Math.abs(signed);
                      const side = signed >= 0 ? "LONG" : "SHORT";

                      const activeEpisode: any = await env.DB.prepare(`
                        SELECT *
                        FROM signal_episodes
                        WHERE coin = ? AND status = 'ACTIVE'
                        ORDER BY start_ts DESC
                        LIMIT 1
                      `).bind(coin).first();

                      const lastEpisode: any = await env.DB.prepare(`
                        SELECT *
                        FROM signal_episodes
                        WHERE coin = ?
                        ORDER BY start_ts DESC
                        LIMIT 1
                      `).bind(coin).first();

                      const lastObservation: any = await env.DB.prepare(`
                        SELECT *
                        FROM paper_signal_observations
                        WHERE coin = ?
                        ORDER BY ts DESC
                        LIMIT 1
                      `).bind(coin).first();

                      const lastSnapshot: any = await env.DB.prepare(`
                        SELECT *
                        FROM market_snapshots
                        WHERE coin = ?
                        ORDER BY ts DESC
                        LIMIT 1
                      `).bind(coin).first();

                      let episodeAction = "NO_EPISODE";
                      let reason = "BELOW_50";

                      if (activeEpisode) {
                        const ageMin =
                          (Date.now() - Number(activeEpisode.start_ts)) / 60000;

                        if (absScore < PAPER_OBSERVATION_MIN_SCORE) {
                          episodeAction = "WOULD_CLOSE_ACTIVE";
                          reason = "SCORE_BELOW_50";
                        } else if (String(activeEpisode.side) !== side) {
                          episodeAction = "WOULD_CLOSE_AND_FLIP";
                          reason = "DIRECTION_FLIP";
                        } else if (ageMin >= 30) {
                          episodeAction = "WOULD_CLOSE_ACTIVE";
                          reason = "MAX_30M";
                        } else {
                          episodeAction = "EPISODE_CONTINUES";
                          reason = "ACTIVE_SAME_DIRECTION";
                        }
                      } else if (absScore >= PAPER_OBSERVATION_MIN_SCORE) {
                        episodeAction = "WOULD_START_EPISODE";
                        reason = "SCORE_AT_OR_ABOVE_50";
                      }

                      candidates.push({
                        coin,
                        price: fs?.price ?? null,
                        current_final_score: round(signed),
                        side,
                        abs_score: round(absScore),
                        episode_threshold: PAPER_OBSERVATION_MIN_SCORE,
                        episode_eligible: absScore >= PAPER_OBSERVATION_MIN_SCORE,
                        paper_entry_threshold: PAPER_ENTRY_SCORE,
                        paper_entry_eligible: absScore >= PAPER_ENTRY_SCORE,
                        episode_action_now: episodeAction,
                        reason,
                        history_mode:
                          fs?.market?.weights?.mode ?? null,
                        market_signed:
                          fs?.market?.signed_score ?? null,
                        news_signed:
                          fs?.news_x?.signed_score ?? null,
                        components: {
                          chart_signed:
                            fs?.market?.components?.chart_signed ?? null,
                          order_flow_persistent_signed:
                            fs?.market?.components?.order_flow_persistent_signed ?? null,
                          oi_change_signed:
                            fs?.market?.components?.oi_change_signed ?? null,
                          funding_premium_signed:
                            fs?.market?.components?.funding_premium_signed ?? null,
                        },
                        current_episode: activeEpisode ?? null,
                        last_episode: lastEpisode ?? null,
                        last_raw_observation: lastObservation ?? null,
                        last_snapshot: lastSnapshot ?? null,
                      });
                    }

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "EPISODE_CANDIDATES_DIAGNOSTIC",
                      trading: "REAL_TRADING_DISABLED",
                      read_only: true,
                      timestamp: Date.now(),
                      processing_ms: Date.now() - started,
                      thresholds: {
                        episode_abs_score: PAPER_OBSERVATION_MIN_SCORE,
                        paper_entry_abs_score: PAPER_ENTRY_SCORE,
                      },
                      summary: {
                        tracked: candidates.length,
                        episode_eligible_now: candidates.filter(
                          (x) => x.episode_eligible
                        ).length,
                        active_episodes: candidates.filter(
                          (x) => x.current_episode !== null
                        ).length,
                        coins_with_any_episode: candidates.filter(
                          (x) => x.last_episode !== null
                        ).length,
                      },
                      candidates,
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        worker: "cryptobot",
                        version: VERSION,
                        error: "EPISODE_CANDIDATES_DIAGNOSTIC_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // V1.6.5 FORCE CLOSED EPISODE BACKFILL
                // READ/RESEARCH endpoint: recalculates lifetime fields for CLOSED episodes
                // whose lifetime outcome has not yet been measured, and returns each step.
                if (url.pathname === "/episode-backfill") {
                  if (!env.DB) {
                    return json(
                      { success: false, error: "D1_NOT_BOUND" },
                      503
                    );
                  }

                  await ensurePaperTables(env);

                  const requestedCoin = String(
                    url.searchParams.get("coin") ?? ""
                  ).trim().toUpperCase();

                  if (requestedCoin && !validCoin(requestedCoin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  const limit = Math.max(
                    1,
                    Math.min(
                      Number(url.searchParams.get("limit") ?? 20),
                      100
                    )
                  );

                  // V1.6.5 FIX: fetch CLOSED episodes without filtering on any
                  // lifetime column. Some D1 rows created before the lifetime migration
                  // were not being selected reliably by the previous SQL predicate.
                  // Missing lifetime fields are filtered in JavaScript instead.
                  const query = requestedCoin
                    ? `
                      SELECT *
                      FROM signal_episodes
                      WHERE coin = ?
                        AND status = 'CLOSED'
                      ORDER BY start_ts ASC
                      LIMIT ?
                    `
                    : `
                      SELECT *
                      FROM signal_episodes
                      WHERE status = 'CLOSED'
                      ORDER BY start_ts ASC
                      LIMIT ?
                    `;

                  const closed: any = requestedCoin
                    ? await env.DB.prepare(query).bind(requestedCoin, limit).all()
                    : await env.DB.prepare(query).bind(limit).all();

                  const closedRows: any[] = closed?.results ?? [];

                  // V1.6.5 FIX: force every CLOSED episode through the lifetime
                  // calculation. Do not depend on migrated lifetime column values here.
                  // The calculation is deterministic, so rerunning this endpoint is safe.
                  const pendingRows: any[] = closedRows;

                  const diagnostics: any[] = [];
                  let updated = 0;
                  let failed = 0;

                  for (const ep of pendingRows) {
                    try {
                      const snapshots: any = await env.DB.prepare(`
                        SELECT COUNT(*) AS count
                        FROM market_snapshots
                        WHERE coin = ?
                          AND ts >= ?
                          AND ts <= ?
                      `).bind(
                        ep.coin,
                        Number(ep.start_ts),
                        Number(ep.end_ts)
                      ).first();

                      const lifetime = await computeSignalLifetimeOutcome(
                        env,
                        ep
                      );

                      if (!lifetime) {
                        failed += 1;
                        diagnostics.push({
                          id: ep.id,
                          coin: ep.coin,
                          side: ep.side,
                          status: ep.status,
                          snapshots_found: Number(snapshots?.count ?? 0),
                          calculation_success: false,
                          update_success: false,
                          reason: "LIFETIME_CALCULATION_RETURNED_NULL",
                          inputs: {
                            start_ts: ep.start_ts,
                            end_ts: ep.end_ts,
                            start_price: ep.start_price,
                            end_price: ep.end_price,
                          },
                        });
                        continue;
                      }

                      const write: any = await env.DB.prepare(`
                        UPDATE signal_episodes
                        SET
                          signal_lifetime_minutes = ?,
                          lifetime_return_pct = ?,
                          lifetime_mfe_pct = ?,
                          lifetime_mae_pct = ?,
                          lifetime_tp_hit = ?,
                          lifetime_sl_hit = ?,
                          lifetime_first_barrier = ?,
                          lifetime_first_barrier_ts = ?,
                          updated_at = CURRENT_TIMESTAMP
                        WHERE id = ?
                          AND status = 'CLOSED'
                      `).bind(
                        lifetime.signal_lifetime_minutes,
                        lifetime.lifetime_return_pct,
                        lifetime.lifetime_mfe_pct,
                        lifetime.lifetime_mae_pct,
                        lifetime.lifetime_tp_hit,
                        lifetime.lifetime_sl_hit,
                        lifetime.lifetime_first_barrier,
                        lifetime.lifetime_first_barrier_ts,
                        ep.id
                      ).run();

                      const verify: any = await env.DB.prepare(`
                        SELECT
                          signal_lifetime_minutes,
                          lifetime_return_pct,
                          lifetime_mfe_pct,
                          lifetime_mae_pct,
                          lifetime_tp_hit,
                          lifetime_sl_hit,
                          lifetime_first_barrier,
                          lifetime_first_barrier_ts
                        FROM signal_episodes
                        WHERE id = ?
                      `).bind(ep.id).first();

                      const updateSuccess =
                        verify?.lifetime_return_pct !== null &&
                        verify?.lifetime_return_pct !== undefined;

                      if (updateSuccess) updated += 1;
                      else failed += 1;

                      diagnostics.push({
                        id: ep.id,
                        coin: ep.coin,
                        side: ep.side,
                        snapshots_found: Number(snapshots?.count ?? 0),
                        calculation_success: true,
                        calculated: lifetime,
                        d1_write: {
                          success: write?.success ?? null,
                          changes: write?.meta?.changes ?? null,
                        },
                        update_success: updateSuccess,
                        stored: verify ?? null,
                      });
                    } catch (error: any) {
                      failed += 1;
                      diagnostics.push({
                        id: ep.id,
                        coin: ep.coin,
                        side: ep.side,
                        calculation_success: false,
                        update_success: false,
                        error: error?.message ?? String(error),
                      });
                    }
                  }

                  return json({
                    success: failed === 0,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "LIFETIME_BACKFILL_DIAGNOSTIC",
                    trading: "REAL_TRADING_DISABLED",
                    requested_coin: requestedCoin || "ALL",
                    closed_episodes_found: closedRows.length,
                    episodes_found: pendingRows.length,
                    episodes_updated: updated,
                    episodes_failed: failed,
                    diagnostics,
                  });
                }

                // V1.6.10 REPAIR DIAGNOSTIC — read-only inspection of legacy rows #4/#5.
                // No database mutations are performed by this endpoint.
                if (url.pathname === "/episode-repair-diagnostic") {
                  if (!env.DB) {
                    return json({ success: false, error: "D1_NOT_BOUND" }, 503);
                  }

                  await ensurePaperTables(env);

                  const result: any = await env.DB.prepare(`
                    SELECT * FROM signal_episodes
                    WHERE id IN (4,5)
                    ORDER BY id ASC
                  `).all();

                  const rows: any[] = result?.results ?? [];
                  const diagnostics = rows.map((ep: any) => {
                    const startTs = Number(ep.start_ts);
                    const endTs = ep.end_ts == null ? null : Number(ep.end_ts);
                    const lifetime = ep.signal_lifetime_minutes == null
                      ? null
                      : Number(ep.signal_lifetime_minutes);
                    const endReason = ep.end_reason == null ? null : String(ep.end_reason);

                    const checks = {
                      status_closed: String(ep.status) === "CLOSED",
                      lifetime_over_30: Number.isFinite(lifetime as number) && (lifetime as number) > 30,
                      stored_duration_over_30: Number.isFinite(startTs) && Number.isFinite(endTs as number) && ((endTs as number) - startTs) > 1800000,
                      end_before_start: Number.isFinite(startTs) && Number.isFinite(endTs as number) && (endTs as number) < startTs,
                      lifetime_negative: Number.isFinite(lifetime as number) && (lifetime as number) < 0,
                      end_reason_max_30m: endReason === "MAX_30M",
                      end_reason_unrecoverable: endReason === "LEGACY_30M_UNRECOVERABLE",
                    };

                    const matches_v169_selector =
                      checks.status_closed && (
                        checks.lifetime_over_30 ||
                        checks.stored_duration_over_30 ||
                        (checks.end_reason_max_30m && (
                          ep.end_ts == null ||
                          checks.end_before_start ||
                          checks.lifetime_negative
                        ))
                      );

                    return {
                      id: ep.id,
                      coin: ep.coin,
                      side: ep.side,
                      status: ep.status,
                      start_ts: ep.start_ts,
                      start_datetime: ep.start_datetime,
                      end_ts: ep.end_ts,
                      end_datetime: ep.end_datetime,
                      end_reason: ep.end_reason,
                      signal_lifetime_minutes: ep.signal_lifetime_minutes,
                      computed_duration_minutes: Number.isFinite(startTs) && Number.isFinite(endTs as number)
                        ? round(((endTs as number) - startTs) / 60000)
                        : null,
                      checks,
                      matches_v169_selector,
                    };
                  });

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "REPAIR_DIAGNOSTIC_READ_ONLY",
                    trading: "REAL_TRADING_DISABLED",
                    read_only: true,
                    requested_ids: [4,5],
                    rows_found: rows.length,
                    diagnostics,
                  });
                }

                // V1.6.9 LEGACY REPAIR — manually repair historical episodes >30m/corrupt.
                if (url.pathname === "/episode-legacy-repair") {
                  if (!env.DB) {
                    return json({ success: false, error: "D1_NOT_BOUND" }, 503);
                  }

                  const requestedCoinRaw = String(
                    url.searchParams.get("coin") ?? ""
                  ).trim().toUpperCase();
                  const requestedCoin = requestedCoinRaw || null;

                  if (requestedCoin && !validCoin(requestedCoin)) {
                    return json(
                      { success: false, error: "INVALID_COIN", allowed: TRACKED_COINS },
                      400
                    );
                  }

                  const limit = Math.max(
                    1,
                    Math.min(Number(url.searchParams.get("limit") ?? 100), 500)
                  );

                  const result = await repairLegacyOver30mEpisodes(
                    env,
                    requestedCoin,
                    limit
                  );

                  return json({
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "LEGACY_30M_REPAIR",
                    trading: "REAL_TRADING_DISABLED",
                    requested_coin: requestedCoin ?? "ALL",
                    ...result,
                  });
                }

                // V1.6 DEDUPLICATED SIGNAL EPISODES
                if (url.pathname === "/crossings-60-64") {
                  if(!env.DB)return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);
                  const limit=Math.max(1,Math.min(Number(url.searchParams.get("limit")??100),500));
                  const r:any=await env.DB.prepare(`SELECT * FROM signal_60_64_crossings ORDER BY crossing_ts DESC LIMIT ?`).bind(limit).all();
                  return json({success:true,worker:"cryptobot",version:VERSION,mode:"60_64_CONTROL_CROSSINGS",trading:"REAL_TRADING_DISABLED",range:"60 <= score < 65",total:r?.results?.length??0,crossings:r?.results??[]});
                }

                if (url.pathname === "/crossing-60-64-analytics") {
                  if(!env.DB)return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);
                  const r:any=await env.DB.prepare(`SELECT * FROM signal_60_64_crossings WHERE outcome_complete=1 ORDER BY crossing_ts ASC`).all();
                  const rows:any[]=r?.results??[];
                  const avg=(key:string)=>rows.length?round(rows.reduce((s:any,x:any)=>s+Number(x[key]??0),0)/rows.length,4):null;
                  return json({success:true,worker:"cryptobot",version:VERSION,mode:"60_64_CONTROL_ANALYTICS",trading:"REAL_TRADING_DISABLED",
                    methodology:{cohort:"first observed score from 60 inclusive to 65 exclusive inside an active episode",paper_entry:false,purpose:"control group against >=65 crossings"},
                    completed:rows.length,
                    averages:{return_1m_pct:avg("return_1m_pct"),return_5m_pct:avg("return_5m_pct"),return_15m_pct:avg("return_15m_pct"),return_30m_pct:avg("return_30m_pct"),mfe_pct:avg("mfe_pct"),mae_pct:avg("mae_pct")},
                    by_side:["LONG","SHORT"].map(side=>{const a=rows.filter(x=>x.side===side);const av=(k:string)=>a.length?round(a.reduce((s,x)=>s+Number(x[k]??0),0)/a.length,4):null;return {side,count:a.length,avg_30m_pct:av("return_30m_pct"),avg_mfe_pct:av("mfe_pct"),avg_mae_pct:av("mae_pct")}})
                  });
                }

                if (url.pathname === "/crossings-65") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);
                  const limit=Math.max(1,Math.min(Number(url.searchParams.get("limit")??100),500));
                  const r:any=await env.DB.prepare(`SELECT * FROM signal_65_crossings ORDER BY crossing_ts DESC LIMIT ?`).bind(limit).all();
                  return json({success:true,worker:"cryptobot",version:VERSION,mode:"65_CROSSING_RESEARCH",trading:"REAL_TRADING_DISABLED",threshold:PAPER_ENTRY_SCORE,total:r?.results?.length??0,crossings:r?.results??[]});
                }

                // V1.9.18 — MECHANICAL >=65 VS PRE-EXISTING RAW ML OBSERVER
                // READ ONLY. Does not change Mechanical, Raw ML, chart, weights, or trading.
                // For each newest Mechanical >=65 crossing, select the latest Raw forward
                // prediction for the same coin whose snapshot_ts is strictly BEFORE crossing_ts.
                if (url.pathname === "/mechanical-vs-raw") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const rawLimit = Number(url.searchParams.get("limit") ?? 30);
                  const limit = Math.max(
                    1,
                    Math.min(Number.isFinite(rawLimit) ? Math.floor(rawLimit) : 30, 100)
                  );

                  try {
                    const q:any = await env.DB.prepare(`
                      SELECT
                        c.id AS crossing_id,
                        c.episode_id,
                        c.coin,
                        c.side AS mechanical_side,
                        c.crossing_ts,
                        c.crossing_datetime,
                        c.crossing_price,
                        c.crossing_score,
                        c.return_30m_pct AS mechanical_return_30m_pct,
                        c.first_barrier AS mechanical_first_barrier,
                        c.outcome_complete AS mechanical_outcome_complete,

                        p.id AS raw_prediction_id,
                        p.model_key AS raw_model_key,
                        p.snapshot_ts AS raw_prediction_ts,
                        p.snapshot_datetime AS raw_prediction_datetime,
                        p.entry_price AS raw_entry_price,
                        p.probability_long AS raw_probability_long,
                        p.predicted_side AS raw_side,
                        p.confidence AS raw_confidence,
                        p.feature_chart AS raw_feature_chart,
                        p.feature_order_flow AS raw_feature_order_flow,
                        p.feature_funding AS raw_feature_funding,
                        p.feature_premium AS raw_feature_premium,
                        p.future_price_30m AS raw_future_price_30m,
                        p.return_30m_pct AS raw_return_30m_pct,
                        p.actual_class AS raw_actual_class,
                        p.correct AS raw_correct,
                        p.outcome_ready AS raw_outcome_ready
                      FROM signal_65_crossings c
                      LEFT JOIN ml_raw_forward_predictions p
                        ON p.id = (
                          SELECT p2.id
                          FROM ml_raw_forward_predictions p2
                          WHERE p2.coin = c.coin
                            AND p2.snapshot_ts < c.crossing_ts
                          ORDER BY p2.snapshot_ts DESC, p2.id DESC
                          LIMIT 1
                        )
                      ORDER BY c.crossing_ts DESC
                      LIMIT ?
                    `).bind(limit).all();

                    const rows = (q?.results ?? []).map((r:any) => {
                      const crossingTs = Number(r.crossing_ts);
                      const rawTs =
                        r.raw_prediction_ts == null ? null : Number(r.raw_prediction_ts);
                      const ageMs =
                        rawTs != null &&
                        Number.isFinite(rawTs) &&
                        Number.isFinite(crossingTs)
                          ? crossingTs - rawTs
                          : null;

                      const mechanicalSide = String(r.mechanical_side ?? "").toUpperCase();
                      const rawSide =
                        r.raw_side == null ? null : String(r.raw_side).toUpperCase();

                      return {
                        crossing_id: r.crossing_id,
                        coin: r.coin,
                        mechanical: {
                          side: mechanicalSide,
                          score: r.crossing_score,
                          crossing_ts: r.crossing_ts,
                          crossing_datetime: r.crossing_datetime,
                          crossing_price: r.crossing_price,
                          first_barrier: r.mechanical_first_barrier,
                          return_30m_pct: r.mechanical_return_30m_pct,
                          outcome_complete: Number(r.mechanical_outcome_complete ?? 0) === 1,
                        },
                        raw_before_mechanical: rawSide == null ? null : {
                          prediction_id: r.raw_prediction_id,
                          model_key: r.raw_model_key,
                          side: rawSide,
                          confidence: r.raw_confidence == null
                            ? null
                            : round(Number(r.raw_confidence) * 100, 2),
                          probability_long: r.raw_probability_long == null
                            ? null
                            : round(Number(r.raw_probability_long) * 100, 2),
                          prediction_ts: r.raw_prediction_ts,
                          prediction_datetime: r.raw_prediction_datetime,
                          seconds_before_mechanical: ageMs == null
                            ? null
                            : round(ageMs / 1000, 1),
                          entry_price: r.raw_entry_price,
                          features: {
                            chart: r.raw_feature_chart,
                            order_flow: r.raw_feature_order_flow,
                            funding: r.raw_feature_funding,
                            premium: r.raw_feature_premium,
                          },
                          raw_30m_outcome: {
                            ready: Number(r.raw_outcome_ready ?? 0) === 1,
                            actual_class: r.raw_actual_class,
                            return_30m_pct: r.raw_return_30m_pct,
                            future_price: r.raw_future_price_30m,
                            correct:
                              r.raw_correct == null ? null : Number(r.raw_correct) === 1,
                          },
                        },
                        comparison:
                          rawSide == null
                            ? "NO_RAW_BEFORE_MECHANICAL"
                            : rawSide === mechanicalSide
                            ? "AGREE"
                            : "DISAGREE",
                      };
                    });

                    const withRaw = rows.filter((x:any) => x.raw_before_mechanical !== null);
                    const agree = rows.filter((x:any) => x.comparison === "AGREE").length;
                    const disagree = rows.filter((x:any) => x.comparison === "DISAGREE").length;
                    const rawResolved = withRaw.filter(
                      (x:any) => x.raw_before_mechanical?.raw_30m_outcome?.ready === true
                    );
                    const rawDirectional = rawResolved.filter((x:any) => {
                      const actual = x.raw_before_mechanical?.raw_30m_outcome?.actual_class;
                      return actual === "LONG" || actual === "SHORT";
                    });
                    const rawNeutral = rawResolved.filter(
                      (x:any) =>
                        x.raw_before_mechanical?.raw_30m_outcome?.actual_class === "NEUTRAL"
                    );
                    const rawCorrect = rawDirectional.filter(
                      (x:any) => x.raw_before_mechanical?.raw_30m_outcome?.correct === true
                    ).length;
                    const rawWrong = rawDirectional.filter(
                      (x:any) => x.raw_before_mechanical?.raw_30m_outcome?.correct === false
                    ).length;

                    const agreeResolved = rawDirectional.filter(
                      (x:any) => x.comparison === "AGREE"
                    );
                    const disagreeResolved = rawDirectional.filter(
                      (x:any) => x.comparison === "DISAGREE"
                    );
                    const agreeCorrect = agreeResolved.filter(
                      (x:any) => x.raw_before_mechanical?.raw_30m_outcome?.correct === true
                    ).length;
                    const disagreeCorrect = disagreeResolved.filter(
                      (x:any) => x.raw_before_mechanical?.raw_30m_outcome?.correct === true
                    ).length;

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      module: "MECHANICAL_VS_RAW_TRACKER",
                      mode: "READ_ONLY_FORWARD_COMPARISON",
                      trading: "REAL_TRADING_DISABLED",
                      methodology: {
                        mechanical: "Newest Mechanical >=65 crossings",
                        raw: "Latest already-stored Raw ML forward prediction for the same coin strictly before the Mechanical crossing",
                        raw_horizon: "Existing Raw ML 30m forward outcome; Raw model is not retrained or modified here",
                        lookahead: false,
                        systems_modified: false,
                      },
                      tracking: {
                        status: "ACTIVE",
                        default_limit: 30,
                        requested_limit: limit,
                        behavior: "Always reads the newest Mechanical >=65 crossings and pairs each with the Raw prediction that already existed immediately before the crossing",
                        persistence: "Mechanical crossings and Raw predictions are already persisted in D1; tracker is read-only"
                      },
                      requested_limit: limit,
                      returned: rows.length,
                      summary: {
                        with_raw_prediction: withRaw.length,
                        without_raw_prediction: rows.length - withRaw.length,
                        agree,
                        disagree,
                        raw_outcomes_resolved: rawResolved.length,
                        raw_directional_resolved: rawDirectional.length,
                        raw_neutral_resolved: rawNeutral.length,
                        raw_correct: rawCorrect,
                        raw_wrong: rawWrong,
                        raw_directional_accuracy_pct:
                          rawDirectional.length > 0
                            ? round((rawCorrect / rawDirectional.length) * 100, 2)
                            : null,
                        agree_directional_resolved: agreeResolved.length,
                        agree_correct: agreeCorrect,
                        agree_accuracy_pct:
                          agreeResolved.length > 0
                            ? round((agreeCorrect / agreeResolved.length) * 100, 2)
                            : null,
                        disagree_directional_resolved: disagreeResolved.length,
                        disagree_correct: disagreeCorrect,
                        disagree_accuracy_pct:
                          disagreeResolved.length > 0
                            ? round((disagreeCorrect / disagreeResolved.length) * 100, 2)
                            : null,
                      },
                      signals: rows,
                    });
                  } catch (error:any) {
                    return json({
                      success: false,
                      error: "MECHANICAL_VS_RAW_OBSERVER_FAILED",
                      message: error?.message ?? String(error),
                    }, 500);
                  }
                }

                if (url.pathname === "/tp-sl-matrix-60-64") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const q:any=await env.DB.prepare(`
                    SELECT id,coin,side,crossing_ts,crossing_price,crossing_score,
                           return_30m_pct,outcome_complete
                    FROM signal_60_64_crossings
                    WHERE outcome_complete=1
                    ORDER BY crossing_ts ASC
                  `).all();
                  const crossings:any[]=q?.results??[];

                  if(!crossings.length){
                    return json({success:true,worker:"cryptobot",version:VERSION,
                      mode:"TP_SL_MATRIX_60_64_CONTROL_RESEARCH",trading:"REAL_TRADING_DISABLED",
                      crossings_used:0,combinations:0,top_by_net_return:[],matrix:[]});
                  }

                  // V1.8.4 DATA WINDOW FIX:
                  // Merge only the actual +30m crossing windows per coin.
                  // This avoids loading the entire time span between the oldest/newest crossing.
                  const byCoin=new Map<string,{start:number,end:number}[]>();
                  for(const c of crossings){
                    const t=Number(c.crossing_ts);
                    if(!Number.isFinite(t)) continue;
                    const coin=String(c.coin);
                    if(!byCoin.has(coin)) byCoin.set(coin,[]);
                    byCoin.get(coin)!.push({start:t,end:t+30*60*1000});
                  }

                  const mergedWindows:{coin:string,start:number,end:number}[]=[];
                  for(const [coin,windows] of byCoin){
                    windows.sort((a,b)=>a.start-b.start);
                    let cur:any=null;
                    for(const w of windows){
                      if(!cur) cur={coin,start:w.start,end:w.end};
                      else if(w.start<=cur.end){
                        cur.end=Math.max(cur.end,w.end);
                      }else{
                        mergedWindows.push(cur);
                        cur={coin,start:w.start,end:w.end};
                      }
                    }
                    if(cur) mergedWindows.push(cur);
                  }

                  const snapshotsByCoin=new Map<string,any[]>();
                  let snapshotsLoaded=0;
                  let snapshotQueries=0;

                  // One query per merged real window, not per TP/SL combination.
                  for(const w of mergedWindows){
                    const r:any=await env.DB.prepare(`
                      SELECT coin,ts,price
                      FROM market_snapshots
                      WHERE coin=? AND ts>=? AND ts<=?
                      ORDER BY ts ASC
                    `).bind(w.coin,w.start,w.end).all();
                    snapshotQueries++;
                    const rows:any[]=r?.results??[];
                    snapshotsLoaded+=rows.length;
                    if(!snapshotsByCoin.has(w.coin)) snapshotsByCoin.set(w.coin,[]);
                    snapshotsByCoin.get(w.coin)!.push(...rows);
                  }

                  for(const rows of snapshotsByCoin.values())
                    rows.sort((a:any,b:any)=>Number(a.ts)-Number(b.ts));

                  const prepared=crossings.map((c:any)=>{
                    const t=Number(c.crossing_ts),end=t+30*60*1000;
                    const all=snapshotsByCoin.get(String(c.coin))??[];
                    const snaps=all.filter((s:any)=>Number(s.ts)>=t&&Number(s.ts)<=end);
                    return {...c,_snaps:snaps};
                  });

                  const tpValues=[0.20,0.25,0.30,0.35,0.40,0.50];
                  const slValues=[0.15,0.20,0.25,0.30,0.35,0.40];
                  const feePct=PAPER_FEE_RATE_PER_SIDE*2*100;
                  const matrix:any[]=[];

                  for(const tp of tpValues) for(const sl of slValues){
                    let tpFirst=0,slFirst=0,timeExit=0,grossSum=0;
                    const netReturns:number[]=[];
                    for(const c of prepared){
                      const entryPrice=Number(c.crossing_price);
                      if(!Number.isFinite(entryPrice)||entryPrice<=0) continue;
                      let gross:number|null=null,hit:string|null=null;
                      for(const x of c._snaps){
                        const px=Number(x.price);
                        if(!Number.isFinite(px)||px<=0) continue;
                        const r=c.side==="SHORT"
                          ?((entryPrice-px)/entryPrice)*100
                          :((px-entryPrice)/entryPrice)*100;
                        if(r>=tp){gross=tp;hit="TP";break}
                        if(r<=-sl){gross=-sl;hit="SL";break}
                      }
                      if(hit==="TP")tpFirst++;
                      else if(hit==="SL")slFirst++;
                      else{
                        timeExit++;
                        const r=Number(c.return_30m_pct);
                        gross=Number.isFinite(r)?r:0;
                      }
                      grossSum+=Number(gross??0);
                      netReturns.push(Number(gross??0)-feePct);
                    }
                    const netSum=netReturns.reduce((a,b)=>a+b,0);
                    const a=[...netReturns].sort((x,y)=>x-y);
                    const med=!a.length?null:(a.length%2?a[Math.floor(a.length/2)]:(a[a.length/2-1]+a[a.length/2])/2);
                    matrix.push({
                      tp_pct:tp,sl_pct:sl,completed:netReturns.length,
                      tp_first:tpFirst,sl_first:slFirst,time_exit_30m:timeExit,
                      gross_return_sum_pct:round(grossSum,4),
                      net_return_sum_pct:round(netSum,4),
                      avg_net_return_pct:netReturns.length?round(netSum/netReturns.length,4):null,
                      median_net_return_pct:med===null?null:round(med,4),
                      pnl_usd_at_100_notional_each:round(netSum,4),
                      profitable_after_fees:netSum>0
                    });
                  }

                  const ranked=[...matrix].sort((a:any,b:any)=>Number(b.net_return_sum_pct)-Number(a.net_return_sum_pct));

                  return json({
                    success:true,worker:"cryptobot",version:VERSION,
                    mode:"TP_SL_MATRIX_60_64_CONTROL_RESEARCH",trading:"REAL_TRADING_DISABLED",
                    performance:{
                      crossing_query:1,
                      snapshot_queries:snapshotQueries,
                      total_d1_queries:1+snapshotQueries,
                      merged_data_windows:mergedWindows.length,
                      raw_crossing_windows:crossings.length,
                      snapshots_loaded:snapshotsLoaded,
                      calculation:"IN_MEMORY",
                      optimization:"ONLY_ACTUAL_MERGED_30M_CROSSING_WINDOWS"
                    },
                    methodology:{
                      trigger:"completed 60-64 control crossings only",
                      replay:"minute market_snapshots only inside each crossing +30m window",
                      tp_values_pct:tpValues,sl_values_pct:slValues,
                      round_trip_fee_pct:round(feePct,4),
                      time_exit:"directional return_30m_pct if neither sampled barrier is reached",
                      limitation:"minute sampled prices can miss intraminute TP/SL touches; research only"
                    },
                    crossings_used:crossings.length,combinations:matrix.length,
                    current_config:{tp_pct:PAPER_TP_PCT,sl_pct:PAPER_SL_PCT},
                    top_by_net_return:ranked.slice(0,10),matrix
                  });
                }



                // V1.9.30 — READ-ONLY runner potential from completed >=65 crossings.
                // Uses already stored 30m MFE. It does NOT change live TP/SL or execution.
                if (url.pathname === "/runner-potential") {
                  if(!env.DB)return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);
                  const q:any=await env.DB.prepare(`
                    SELECT id,coin,side,crossing_ts,crossing_datetime,crossing_score,
                           return_30m_pct,mfe_pct,mae_pct,first_barrier
                    FROM signal_65_crossings
                    WHERE outcome_complete=1 AND mfe_pct IS NOT NULL
                    ORDER BY crossing_ts ASC
                  `).all();
                  const rows:any[]=q?.results??[];
                  const levels=[0.50,0.75,1.00,1.50,2.00,3.00];
                  const reached=(r:any,l:number)=>Number(r.mfe_pct)>=l;
                  const pct=(n:number,d:number)=>d?round(n*100/d,2):null;
                  const summarize=(set:any[])=>{
                    const base=set.length;
                    const counts=levels.map(level=>({level_pct:level,count:set.filter(r=>reached(r,level)).length,of_all_pct:pct(set.filter(r=>reached(r,level)).length,base)}));
                    const from05=set.filter(r=>reached(r,0.50));
                    const continuation=levels.filter(x=>x>0.50).map(level=>{
                      const n=from05.filter(r=>reached(r,level)).length;
                      return {from_0_50_to_pct:level,count:n,of_0_50_reachers_pct:pct(n,from05.length)};
                    });
                    return {completed:base,reached_0_50:from05.length,reached_0_50_pct:pct(from05.length,base),levels:counts,continuation_after_0_50:continuation};
                  };
                  const buckets=[
                    {name:"65-69",min:65,max:70},{name:"70-74",min:70,max:75},
                    {name:"75-79",min:75,max:80},{name:"80+",min:80,max:Infinity}
                  ].map(b=>({bucket:b.name,...summarize(rows.filter(r=>Number(r.crossing_score)>=b.min&&Number(r.crossing_score)<b.max))}));
                  return json({
                    success:true,worker:"cryptobot",version:VERSION,
                    mode:"RUNNER_POTENTIAL_READ_ONLY",live_strategy_changed:false,
                    methodology:{source:"signal_65_crossings.mfe_pct",window_minutes:30,levels_pct:levels,meaning:"maximum favorable excursion after >=65 crossing; shows how far signals travelled, not guaranteed executable runner P/L",limitation:"stored market snapshots can miss intraminute extremes and MFE does not encode the path/order of adverse moves"},
                    all:summarize(rows),
                    by_side:["LONG","SHORT"].map(side=>({side,...summarize(rows.filter(r=>String(r.side)===side))})),
                    by_score_bucket:buckets
                  });
                }

                // V1.9.31 — READ-ONLY historical snapshot coverage audit for 50/50 runner replay.
                // No live execution, TP, SL or progressive settings are changed.
                if (url.pathname === "/runner-replay-audit") {
                  if(!env.DB)return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const cq:any=await env.DB.prepare(`
                    SELECT id,coin,side,crossing_ts,crossing_datetime,crossing_score,
                           return_30m_pct,mfe_pct,mae_pct,outcome_complete
                    FROM signal_65_crossings
                    WHERE outcome_complete=1
                    ORDER BY crossing_ts ASC
                  `).all();
                  const crossings:any[]=cq?.results??[];

                  // One joined read avoids one D1 query per crossing. We intentionally use
                  // the stored minute snapshots only; no current/future market data is mixed in.
                  const jq:any=await env.DB.prepare(`
                    SELECT c.id AS crossing_id,c.coin,c.side,c.crossing_ts,c.crossing_score,
                           m.ts AS snapshot_ts,m.price AS snapshot_price
                    FROM signal_65_crossings c
                    LEFT JOIN market_snapshots m
                      ON m.coin=c.coin
                     AND m.ts>=c.crossing_ts
                     AND m.ts<=c.crossing_ts+1800000
                    WHERE c.outcome_complete=1
                    ORDER BY c.crossing_ts ASC,m.ts ASC
                  `).all();
                  const joined:any[]=jq?.results??[];
                  const byId=new Map<string,any[]>();
                  for(const r of joined){
                    const k=String(r.crossing_id);
                    if(!byId.has(k))byId.set(k,[]);
                    if(r.snapshot_ts!==null&&r.snapshot_price!==null)byId.get(k)!.push(r);
                  }

                  const MAX_START_DELAY_MS=90_000;
                  const MAX_END_EARLY_MS=90_000;
                  const MAX_GAP_MS=120_000;
                  const MIN_SNAPSHOTS=20;
                  const details:any[]=[];
                  let replayable=0,insufficient=0,noSnapshots=0;
                  const reasons:Record<string,number>={};
                  const addReason=(x:string)=>{reasons[x]=(reasons[x]??0)+1;};

                  for(const c of crossings){
                    const start=Number(c.crossing_ts);
                    const end=start+1_800_000;
                    const snaps=(byId.get(String(c.id))??[])
                      .map((r:any)=>({ts:Number(r.snapshot_ts),price:Number(r.snapshot_price)}))
                      .filter((r:any)=>Number.isFinite(r.ts)&&Number.isFinite(r.price)&&r.price>0)
                      .sort((a:any,b:any)=>a.ts-b.ts);
                    if(!snaps.length){
                      noSnapshots++; insufficient++; addReason("NO_SNAPSHOTS");
                      details.push({id:c.id,coin:c.coin,side:c.side,score:c.crossing_score,status:"INSUFFICIENT",reason:"NO_SNAPSHOTS",snapshots:0});
                      continue;
                    }
                    let maxGap=0;
                    for(let i=1;i<snaps.length;i++)maxGap=Math.max(maxGap,snaps[i].ts-snaps[i-1].ts);
                    const startDelay=snaps[0].ts-start;
                    const endEarly=end-snaps[snaps.length-1].ts;
                    const rs:string[]=[];
                    if(snaps.length<MIN_SNAPSHOTS)rs.push("TOO_FEW_SNAPSHOTS");
                    if(startDelay>MAX_START_DELAY_MS)rs.push("LATE_FIRST_SNAPSHOT");
                    if(endEarly>MAX_END_EARLY_MS)rs.push("EARLY_LAST_SNAPSHOT");
                    if(maxGap>MAX_GAP_MS)rs.push("GAP_OVER_2M");
                    const ok=rs.length===0;
                    if(ok)replayable++; else {insufficient++; for(const x of rs)addReason(x);}
                    details.push({
                      id:c.id,coin:c.coin,side:c.side,score:c.crossing_score,
                      status:ok?"REPLAYABLE":"INSUFFICIENT",reason:ok?null:rs.join("|"),
                      snapshots:snaps.length,
                      first_delay_seconds:round(startDelay/1000,2),
                      last_before_30m_seconds:round(endEarly/1000,2),
                      max_gap_seconds:round(maxGap/1000,2),
                      first_snapshot_ts:snaps[0].ts,last_snapshot_ts:snaps[snaps.length-1].ts
                    });
                  }

                  const pct=(n:number,d:number)=>d?round(n*100/d,2):null;
                  const bySide=["LONG","SHORT"].map(side=>{
                    const x=details.filter(r=>r.side===side);
                    const ok=x.filter(r=>r.status==="REPLAYABLE").length;
                    return {side,total:x.length,replayable:ok,replayable_pct:pct(ok,x.length),insufficient:x.length-ok};
                  });
                  const buckets=[
                    {name:"65-69",min:65,max:70},{name:"70-74",min:70,max:75},
                    {name:"75-79",min:75,max:80},{name:"80+",min:80,max:Infinity}
                  ].map(b=>{
                    const x=details.filter(r=>Number(r.score)>=b.min&&Number(r.score)<b.max);
                    const ok=x.filter(r=>r.status==="REPLAYABLE").length;
                    return {bucket:b.name,total:x.length,replayable:ok,replayable_pct:pct(ok,x.length),insufficient:x.length-ok};
                  });

                  return json({
                    success:true,worker:"cryptobot",version:VERSION,
                    mode:"RUNNER_REPLAY_AUDIT_READ_ONLY",live_strategy_changed:false,
                    methodology:{
                      cohort:">=65 completed crossings",window_minutes:30,source:"market_snapshots",
                      replayable_rules:{min_snapshots:MIN_SNAPSHOTS,max_first_snapshot_delay_seconds:MAX_START_DELAY_MS/1000,max_last_snapshot_early_seconds:MAX_END_EARLY_MS/1000,max_gap_seconds:MAX_GAP_MS/1000},
                      planned_replay:"50% close at +0.50%; remaining 50% progressive runner",
                      limitation:"minute snapshots do not prove intraminute event ordering; this endpoint audits coverage only and does not yet estimate runner P/L"
                    },
                    summary:{total_completed:crossings.length,replayable,replayable_pct:pct(replayable,crossings.length),insufficient,no_snapshots:noSnapshots},
                    insufficient_reasons:reasons,
                    by_side:bySide,by_score_bucket:buckets,
                    rows:details
                  });
                }

                if (url.pathname === "/crossing-diagnostics") {
                  if(!env.DB)return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);
                  const limit=Math.max(1,Math.min(Number(url.searchParams.get("limit")??100),500));
                  const cohort=String(url.searchParams.get("cohort")??"").toUpperCase();
                  const q=cohort==="60_64"||cohort==="65_PLUS"
                    ? await env.DB.prepare(`SELECT * FROM crossing_diagnostics WHERE cohort=? ORDER BY crossing_ts DESC LIMIT ?`).bind(cohort,limit).all()
                    : await env.DB.prepare(`SELECT * FROM crossing_diagnostics ORDER BY crossing_ts DESC LIMIT ?`).bind(limit).all();
                  return json({success:true,worker:"cryptobot",version:VERSION,mode:"CROSSING_DIAGNOSTICS_READ_ONLY",live_strategy_changed:false,total:q?.results?.length??0,rows:q?.results??[]});
                }

                if (url.pathname === "/research-dashboard") {
                  if(!env.DB)return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);
                  const a:any=await env.DB.prepare(`SELECT * FROM signal_60_64_crossings WHERE outcome_complete=1 ORDER BY crossing_ts DESC LIMIT 3000`).all();
                  const b:any=await env.DB.prepare(`SELECT * FROM signal_65_crossings WHERE outcome_complete=1 ORDER BY crossing_ts DESC LIMIT 3000`).all();
                  const d:any=await env.DB.prepare(`SELECT * FROM crossing_diagnostics ORDER BY crossing_ts DESC LIMIT 3000`).all();
                  const l:any=await env.DB.prepare(`SELECT l.*,c.crossing_score score FROM hyperliquid_execution_ledger l LEFT JOIN signal_65_crossings c ON CAST(c.id AS TEXT)=CAST(l.crossing_id AS TEXT) WHERE l.entry_fill_price IS NOT NULL AND l.entry_fill_price>0 ORDER BY l.id DESC LIMIT 3000`).all();
                  const r60:any[]=a?.results??[],r65:any[]=b?.results??[],diag:any[]=d?.results??[],real:any[]=l?.results??[];
                  const avg=(rows:any[],k:string)=>rows.length?rows.reduce((s:number,x:any)=>s+Number(x[k]??0),0)/rows.length:0;
                  const card=(title:string,rows:any[],cls:string)=>`<section class="card ${cls}"><h2>${title}</h2><div class="grid"><div><small>Completed</small><b>${rows.length}</b></div><div><small>Avg 30m</small><b>${avg(rows,"return_30m_pct").toFixed(3)}%</b></div><div><small>Avg MFE</small><b>${avg(rows,"mfe_pct").toFixed(3)}%</b></div><div><small>Avg MAE</small><b>${avg(rows,"mae_pct").toFixed(3)}%</b></div></div></section>`;
                  const terminal=(x:any)=>!["CLAIMED","ENTRY_FILLED","PROTECTED","TPSL_FAILED_AFTER_RETRIES","MAX_HOLD_CLOSING"].includes(String(x.status??""));
                  const closed=real.filter(terminal), realNet=closed.reduce((s:number,x:any)=>s+Number(x.realized_pnl??0),0);
                  const diagStats=(cohort:string)=>{const z=diag.filter(x=>x.cohort===cohort);return {n:z.length,a15:z.filter(x=>x.htf_15m_alignment==="ALIGNED").length,o15:z.filter(x=>x.htf_15m_alignment==="OPPOSED").length,a1h:z.filter(x=>x.htf_1h_alignment==="ALIGNED").length,o1h:z.filter(x=>x.htf_1h_alignment==="OPPOSED").length,spread:avg(z,"spread_pct"),vol:avg(z,"normal_range_1m_pct")}};
                  const x60=diagStats("60_64"),x65=diagStats("65_PLUS");
                  const diagRow=(name:string,x:any)=>`<tr><td>${name}</td><td>${x.n}</td><td>${x.a15}/${x.o15}</td><td>${x.a1h}/${x.o1h}</td><td>${x.spread.toFixed(4)}%</td><td>${x.vol.toFixed(4)}%</td></tr>`;
                  const html=`<!doctype html><html lang="bg"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="30"><title>CryptoBot Research</title><style>*{box-sizing:border-box}body{margin:0;background:#09101e;color:#eef3fb;font-family:system-ui}.wrap{max-width:1000px;margin:auto;padding:16px}h1{margin-bottom:4px}.sub,small{color:#8292aa}.cards{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:18px}.card{background:#111a2d;border:1px solid #26334d;border-radius:15px;padding:14px}.c60{border-top:3px solid #ffcc66}.c65{border-top:3px solid #62dc9d}.grid{display:grid;grid-template-columns:1fr 1fr;gap:7px}.grid div{background:#0a1323;padding:9px;border-radius:9px}.grid small{display:block}.real{margin-top:12px}.tbl{overflow:auto;background:#111a2d;border:1px solid #26334d;border-radius:15px;margin-top:12px}table{width:100%;border-collapse:collapse;min-width:620px}th,td{padding:10px;border-bottom:1px solid #243149;text-align:left;font-size:12px}th{color:#8292aa}.foot{color:#65758e;font-size:11px;margin-top:12px}@media(max-width:700px){.cards{grid-template-columns:1fr}}</style></head><body><main class="wrap"><h1>🧪 60–64 CONTROL vs ≥65</h1><div class="sub">Research only · LIVE entry logic is unchanged · refresh 30s</div><div class="cards">${card("60–64 CONTROL",r60,"c60")}${card("≥65 CROSSINGS",r65,"c65")}</div><section class="card real"><h2>REAL Hyperliquid ≥65</h2><div class="grid"><div><small>Executed</small><b>${real.length}</b></div><div><small>Closed</small><b>${closed.length}</b></div><div><small>Actual realized P/L</small><b>$${realNet.toFixed(4)}</b></div><div><small>Open</small><b>${real.length-closed.length}</b></div></div></section><h3>Нови diagnostic snapshots</h3><div class="tbl"><table><thead><tr><th>Cohort</th><th>Snapshots</th><th>15m aligned/opposed</th><th>1h aligned/opposed</th><th>Avg spread</th><th>Avg 1m normal range</th></tr></thead><tbody>${diagRow("60–64",x60)}${diagRow("≥65",x65)}</tbody></table></div><div class="foot">V1.9.29 · 60–64 и ≥65 forward статистиката е от D1 crossing cohorts. REAL P/L е директно от hyperliquid_execution_ledger.realized_pnl. HTF/volatility/spread са observation-only и не филтрират LIVE сделки.</div></main></body></html>`;
                  return new Response(html,{headers:{"content-type":"text/html; charset=utf-8","cache-control":"no-store"}});
                }

                if (url.pathname === "/live-reverse-exit-analytics") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  const rs:any[]=(await env.DB.prepare(`SELECT * FROM hyperliquid_execution_ledger WHERE entry_fill_price IS NOT NULL AND entry_fill_price>0 ORDER BY id DESC LIMIT 1000`).all()).results??[];
                  const btc=rs.filter(x=>String(x.strategy_version??"").startsWith("BTC"));
                  const closed=btc.filter(x=>x.closed_at!=null);
                  const num=(v:any)=>{const n=Number(v);return Number.isFinite(n)?n:null;};
                  const fmt=(v:any,d=4)=>v==null?"—":Number(v).toFixed(d);
                  const esc=(v:any)=>String(v??"—").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"} as any)[c]);
                  const net=closed.reduce((a,x)=>a+(num(x.realized_pnl)??0),0);
                  const wins=closed.filter(x=>(num(x.realized_pnl)??0)>0).length;
                  const reason=(x:any)=>String(x.close_reason??x.status??"UNKNOWN");
                  const groups=["PROGRESSIVE","BEST_EXIT","INITIAL_SL","FORCED","OTHER"].map(k=>{
                    const a=closed.filter(x=>{const r=reason(x).toUpperCase();return k==="OTHER"?!/PROGRESSIVE|BEST_EXIT|INITIAL_SL|FORCED/.test(r):r.includes(k)});
                    return {k,n:a.length,net:a.reduce((t,x)=>t+(num(x.realized_pnl)??0),0)};
                  });
                  const lines=btc.map(x=>{
                    const held=num(x.closed_at)!=null&&num(x.entry_filled_at)!=null?(Number(x.closed_at)-Number(x.entry_filled_at))/60000:null;
                    const mfe=num(x.max_favorable_return_pct),mae=num(x.max_adverse_return_pct);
                    return `<tr><td>${esc(x.coin)}</td><td>${esc(x.side)}</td><td>${esc(x.setup_name??x.strategy_version)}</td><td>${esc(x.status)}</td><td>${esc(reason(x))}</td><td>${fmt(held,1)}</td><td>${fmt(mfe,3)}</td><td>${fmt(mae,3)}</td><td>${fmt(num(x.realized_pnl))}</td></tr>`;
                  }).join("");
                  const cards=groups.map(g=>`<div class="metric"><small>${g.k}</small><b>${g.n}</b><span>$${fmt(g.net)}</span></div>`).join("");
                  const html=`<!doctype html><html lang="bg"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="30"><title>LIVE Reverse Exit Analytics</title><style>*{box-sizing:border-box}body{background:#09101e;color:#edf3fc;font-family:system-ui;margin:0}.w{max-width:1150px;margin:auto;padding:16px}.card{background:#111a2d;border:1px solid #26334d;border-radius:14px;padding:14px;margin:12px 0}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:8px}.metric{background:#0b1425;border-radius:10px;padding:12px}.metric small,.metric span{display:block;color:#9badc7}.metric b{font-size:22px;display:block}a{color:#9ac5ff}.muted{color:#9badc7;font-size:13px}.scroll{overflow:auto}table{border-collapse:collapse;min-width:900px;width:100%}th,td{border-bottom:1px solid #273650;text-align:left;padding:9px;font-size:12px}th{color:#9badc7}</style></head><body><main class="w"><a href="/forward-dashboard">← LIVE Dashboard</a><h1>🔄 LIVE REVERSE · EXIT ANALYTICS</h1><p class="muted">Всички налични BTC LIVE входове · LONG + SHORT · последните 1000 ledger записа · refresh 30s · READ ONLY</p><section class="card"><div class="grid"><div class="metric"><small>Входове</small><b>${btc.length}</b></div><div class="metric"><small>Затворени</small><b>${closed.length}</b></div><div class="metric"><small>Печеливши</small><b>${wins}</b></div><div class="metric"><small>NET P/L</small><b>$${fmt(net)}</b></div></div></section><section class="card"><h2>Реални изходи</h2><div class="grid">${cards}</div></section><section class="card"><h2>Всички сделки</h2><div class="scroll"><table><thead><tr><th>Coin</th><th>Side</th><th>Setup</th><th>Status</th><th>Exit reason</th><th>Held min</th><th>MFE %</th><th>MAE %</th><th>Net $</th></tr></thead><tbody>${lines||'<tr><td colspan="9">Няма данни</td></tr>'}</tbody></table></div></section><section class="card"><h2>Времеви сценарии: 1 / 2 / 3 / 5 / 10 / 15 мин</h2><p class="muted">Изискват исторически ценови наблюдения след всеки fill. Самият execution ledger не доказва цената на всяка минута. Няма да показваме измислени TP/SL, MFE или резултати. Ако колоните MFE/MAE не са записани, се показва „—“.</p><p class="muted">Планирани сравнения: реален изход срещу затваряне на печалба на N-тата минута, само след такси; Original срещу Reverse изисква проверими исторически цени.</p></section><p class="muted">SHADOW статистика. Не изпраща поръчки и не променя LIVE стратегията.</p></main></body></html>`;
                  return new Response(html,{headers:{"content-type":"text/html; charset=utf-8","cache-control":"no-store"}});
                }

                if (url.pathname === "/forward-dashboard") {
                  if(!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  const now=Date.now();
                  const period=url.searchParams.get("period")||"today";
                  const sofiaDay=(ts:number)=>new Intl.DateTimeFormat("en-CA",{timeZone:"Europe/Sofia",year:"numeric",month:"2-digit",day:"2-digit"}).format(new Date(ts));
                  const today=sofiaDay(now),yesterday=sofiaDay(now-86400000);
                  const all:any[]=(await env.DB.prepare(`
                    SELECT * FROM hyperliquid_execution_ledger
                    WHERE strategy_version IN ('BTC1M_DIRECTIONAL_V1','BTC3M_DIRECTIONAL_V1','BTC5M_DIRECTIONAL_V1','BTC10M_DIRECTIONAL_V1')
                      AND entry_fill_price IS NOT NULL
                    ORDER BY id DESC
                  `).all()).results??[];
                  const rowTs=(x:any)=>Number(x.entry_filled_at??x.claimed_at??x.crossing_ts??0);
                  const inPeriod=(x:any)=>{const d=sofiaDay(rowTs(x));if(period==="today")return d===today;if(period==="yesterday")return d===yesterday;if(period==="7d")return rowTs(x)>=now-7*86400000;return true;};
                  const rows=all.filter(inPeriod);
                  const reason=(x:any)=>String(x.close_reason??x.status??"").toUpperCase();
                  const kind=(x:any)=>{
                    const r=reason(x);
                    if(!x.closed_at&&!x.close_reason&&["PROTECTED","ENTRY_FILLED","TPSL_FAILED_AFTER_RETRIES"].includes(String(x.status)))return"OPEN";
                    if(r.includes("THREE_MIN_FORCED_SL"))return"FORCED";
                    if(r.includes("THREE_MIN_BEST_EXIT"))return"BEST";
                    if(r.includes("THREE_MIN_TP020"))return"TP020";
                    if(r.includes("PROGRESSIVE_LOCK_HIT"))return"PROGRESSIVE";
                    if(r.includes("SL_HIT")||r.includes("INITIAL_SL"))return"INITIAL_SL";
                    if(r.includes("TP"))return"TP";
                    if(r.includes("BE")||r.includes("BREAK_EVEN"))return"BEST";
                    return x.closed_at?"OTHER":"OPEN";
                  };
                  const netPct=(x:any)=>{const e=Number(x.entry_fill_price),p=Number(x.realized_pnl),sz=Number(x.entry_fill_size);return Number.isFinite(e)&&e>0&&Number.isFinite(p)&&Number.isFinite(sz)&&sz>0?100*p/(e*sz):0;};
                  const stats=(a:any[])=>{
                    const c=(k:string)=>a.filter(x=>kind(x)===k).length;
                    const net=a.reduce((s,x)=>s+netPct(x),0);
                    const pnl=a.reduce((s,x)=>s+Number(x.realized_pnl??0),0);
                    const positive=a.filter(x=>x.closed_at&&Number(x.realized_pnl??0)>0).length;
                    const negative=a.filter(x=>x.closed_at&&Number(x.realized_pnl??0)<0).length;
                    return {deals:a.length,progressive:c("PROGRESSIVE"),initialSl:c("INITIAL_SL"),forced:c("FORCED"),best:c("BEST"),tp020:c("TP020"),tp:c("TP"),open:c("OPEN"),positive,negative,roi:net,pnl};
                  };
                  const btc1=rows.filter(x=>String(x.strategy_version)==="BTC1M_DIRECTIONAL_V1");
                  const btc3=rows.filter(x=>String(x.strategy_version)==="BTC3M_DIRECTIONAL_V1");
                  const btc5=rows.filter(x=>String(x.strategy_version)==="BTC5M_DIRECTIONAL_V1");
                  const btc10=rows.filter(x=>String(x.strategy_version)==="BTC10M_DIRECTIONAL_V1");
                  const sAll=stats(rows),s1L=stats(btc1.filter(x=>x.side==="LONG")),s1S=stats(btc1.filter(x=>x.side==="SHORT"));
                  const setups=["BTC3M_STRONG_LONG","BTC3M_BASE_LONG","BTC3M_STRONG_SHORT"];
                  const s3=Object.fromEntries(setups.map(n=>[n,stats(btc3.filter(x=>String(x.setup_name)===n))]));
                  const s5={LONG:stats(btc5.filter(x=>String(x.setup_name)==="BTC5M_STRONG_LONG")),SHORT:stats(btc5.filter(x=>String(x.setup_name)==="BTC5M_STRONG_SHORT"))};
                  const s10={LONG:stats(btc10.filter(x=>String(x.setup_name)==="BTC10M_CONTRA_LONG")),SHORT:stats(btc10.filter(x=>String(x.setup_name)==="BTC10M_FOLLOW_SHORT"))};
                  const fmt=(n:number,d=2)=>Number(n||0).toFixed(d);
                  const cls=(n:number)=>n>0?"pos":n<0?"neg":"";
                  const compact=(title:string,s:any)=>`<div class="mini"><h3>${title}</h3><div class="metrics"><span>Deals <b>${s.deals}</b></span><span>Prog <b>${s.progressive}</b></span><span>Init SL <b>${s.initialSl}</b></span><span>Forced <b>${s.forced}</b></span><span>Best <b>${s.best}</b></span><span>0.20 TP <b>${s.tp020}</b></span><span>OPEN <b>${s.open}</b></span><span>ROI <b class="${cls(s.roi)}">${fmt(s.roi)}%</b></span><span>P/L <b class="${cls(s.pnl)}">$${fmt(s.pnl,4)}</b></span></div></div>`;
                  const progressiveOpen=rows.filter(x=>kind(x)==="OPEN"&&Number(x.progressive_stage??0)>0);
                  const progRows=progressiveOpen.map(x=>`<tr><td>${x.coin}</td><td>${x.side}</td><td>${x.setup_name??"—"}</td><td>${Number(x.progressive_stage??0)}</td><td>+${fmt(Number(x.progressive_stop_pct??0))}%</td><td>${fmt(Number(x.max_favorable_return_pct??0))}%</td></tr>`).join("");
                  const days=[...new Set(all.map(x=>sofiaDay(rowTs(x))))].sort().reverse().slice(0,30);
                  const archive=days.map(d=>{const a=all.filter(x=>sofiaDay(rowTs(x))===d),s=stats(a);return `<tr><td>${d}</td><td>${s.deals}</td><td>${s.positive}</td><td>${s.negative}</td><td>${s.progressive}</td><td>${s.forced}</td><td>${s.best}</td><td class="${cls(s.roi)}">${fmt(s.roi)}%</td><td class="${cls(s.pnl)}">$${fmt(s.pnl,4)}</td></tr>`}).join("");
                  // SWING SHORT 1H LIVE — only real executions from the shared ledger.
                  // Never merge research/simulation records into live statistics.
                  const swingLedger:any[]=(await env.DB.prepare(`
                    SELECT * FROM hyperliquid_execution_ledger
                    WHERE strategy_version = 'SWING_SHORT_FILTERED_V1'
                      AND entry_fill_price IS NOT NULL
                    ORDER BY id DESC LIMIT 2000
                  `).all()).results??[];
                  const swingRows=swingLedger.filter(inPeriod);
                  const swingClosed=swingRows.filter(x=>x.closed_at!=null);
                  const swingOpen=swingRows.filter(x=>x.closed_at==null);
                  const swingWins=swingClosed.filter(x=>Number(x.realized_pnl??0)>0).length;
                  const swingLosses=swingClosed.filter(x=>Number(x.realized_pnl??0)<0).length;
                  const swingPnl=swingClosed.reduce((a,x)=>a+Number(x.realized_pnl??0),0);
                  const swingWinRate=swingClosed.length?100*swingWins/swingClosed.length:0;
                  const swingEsc=(v:any)=>String(v??"—").replace(/[&<>"']/g,(c:string)=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"} as any)[c]);
                  const swingTable=swingRows.slice(0,50).map(x=>`<tr><td>${swingEsc(x.coin)}</td><td>SHORT</td><td>${swingEsc(x.setup_name)}</td><td>${swingEsc(x.closed_at?x.close_reason||"CLOSED":x.status)}</td><td>${fmt(Number(x.entry_fill_price),6)}</td><td>${x.exit_price==null?"—":fmt(Number(x.exit_price),6)}</td><td class="${cls(Number(x.realized_pnl??0))}">${x.closed_at?"$"+fmt(Number(x.realized_pnl??0),4):"—"}</td></tr>`).join("");
                  const swingPanel=`<section class="card"><h2>📉 SWING SHORT 1H · LIVE</h2>
                    <div class="sub">Само реални Hyperliquid fills · SWING_SHORT_FILTERED_V1 · ${swingEsc(period.toUpperCase())} · без исторически Swing симулации</div>
                    <div class="overall">
                      <div><small>Trades</small><b>${swingRows.length}</b></div>
                      <div><small>Open</small><b>${swingOpen.length}</b></div>
                      <div><small>TP / +</small><b class="pos">${swingWins}</b></div>
                      <div><small>SL / −</small><b class="neg">${swingLosses}</b></div>
                      <div><small>NET P/L*</small><b class="${cls(swingPnl)}">$${fmt(swingPnl,4)}</b></div>
                    </div>
                    <p class="sub">Win rate: ${fmt(swingWinRate)}% (${swingClosed.length} затворени) · *P/L е записаното realized_pnl; проверката за включени такси зависи от execution ledger.</p>
                    <div class="tbl"><table><thead><tr><th>Coin</th><th>Side</th><th>Pattern</th><th>Status</th><th>Entry</th><th>Exit</th><th>P/L</th></tr></thead>
                    <tbody>${swingTable||'<tr><td colspan="7">Все още няма нови реални SWING SHORT 1H сделки.</td></tr>'}</tbody></table></div>
                  </section>`;
                  const html=`<!doctype html><html lang="bg"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="30"><title>CryptoBot LIVE</title><style>
                  *{box-sizing:border-box}body{margin:0;background:#09101e;color:#eef3fb;font-family:system-ui}.w{max-width:1050px;margin:auto;padding:14px}.top{display:flex;justify-content:space-between;align-items:center;gap:8px}h1{font-size:21px;margin:4px 0}.sub{color:#8494ad;font-size:12px}.tabs a{color:#a9bad5;text-decoration:none;padding:6px 8px;border:1px solid #293752;border-radius:8px;margin-left:4px}.card{background:#111a2d;border:1px solid #26334d;border-radius:14px;padding:13px;margin-top:12px}.overall{display:grid;grid-template-columns:repeat(5,1fr);gap:7px}.overall div,.mini{background:#0b1425;border:1px solid #202d45;border-radius:10px;padding:10px}.overall small{display:block;color:#8190a7}.overall b{font-size:18px}.split{display:grid;grid-template-columns:1fr 1fr;gap:9px}.mini h3{margin:0 0 8px;font-size:14px}.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}.metrics span{font-size:11px;color:#8ea0ba;background:#101a2d;padding:7px;border-radius:7px}.metrics b{display:block;color:#edf2f7;font-size:14px;margin-top:2px}.pos{color:#62dc9d!important}.neg{color:#ff7f8d!important}.tbl{overflow:auto}.tbl table{width:100%;border-collapse:collapse;min-width:720px}th,td{padding:8px;border-bottom:1px solid #223049;text-align:left;font-size:12px}th{color:#8292aa}.formula{font-size:11px;color:#7f91aa;margin:4px 0 8px}.foot{color:#687991;font-size:11px;margin:12px 0}@media(max-width:720px){.overall{grid-template-columns:repeat(2,1fr)}.split{grid-template-columns:1fr}.metrics{grid-template-columns:repeat(3,1fr)}}
                  </style></head><body><main class="w"><div class="top"><div><h1>⚡ CryptoBot LIVE</h1><div class="sub">BTC1M + BTC3M + BTC5M + BTC10M · ${period.toUpperCase()} · refresh 30s</div></div><div class="tabs"><a href="/live-reverse-exit-analytics">🔄 Exit Analytics</a><a href="?period=today">Днес</a><a href="?period=7d">7d</a><a href="?period=all">All</a></div></div>
                  <section class="card"><h2>Общо LIVE BTC формули</h2><div class="overall"><div><small>Trades</small><b>${sAll.deals}</b></div><div><small>TP / +</small><b class="pos">${sAll.positive}</b></div><div><small>SL / −</small><b class="neg">${sAll.negative}</b></div><div><small>Profit</small><b class="${cls(sAll.pnl)}">$${fmt(sAll.pnl,4)}</b></div><div><small>ROI</small><b class="${cls(sAll.roi)}">${fmt(sAll.roi)}%</b></div></div></section>
                  <section class="card"><h2>BTC 1M</h2><div class="split">${compact("🟢 LONG",s1L)}${compact("🔴 SHORT",s1S)}</div></section>
                  <section class="card"><h2>BTC 3M</h2>
                    <div class="formula">STRONG LONG: BTC −0.40…−0.30 + alt 5m median ≥ −0.13</div>${compact("🟢 STRONG LONG",s3.BTC3M_STRONG_LONG)}
                    <div class="formula">BASE LONG: BTC −0.15…−0.10 + OF ≥32.812 + OBI ≤−100</div>${compact("🟢 BASE LONG",s3.BTC3M_BASE_LONG)}
                    <div class="formula">STRONG SHORT: BTC +0.25…+0.30 + FAST ≤33.58 + OF velocity ≤−36.37</div>${compact("🔴 STRONG SHORT",s3.BTC3M_STRONG_SHORT)}
                  </section>
                  <section class="card"><h2>BTC 5M</h2>
                    <div class="formula">STRONG LONG: BTC −0.40…−0.35 → CONTRA LONG · PRE ≥58.08 · Compression ≥0.34566</div>${compact("🟢 STRONG LONG",s5.LONG)}
                    <div class="formula">STRONG SHORT: BTC +0.35…+0.40 → CONTRA SHORT · Move3m ≥+0.396 · OI accel ≤−0.01</div>${compact("🔴 STRONG SHORT",s5.SHORT)}
                  </section>
                  <section class="card"><h2>BTC 10M</h2>
                    <div class="formula">CONTRA LONG: BTC −0.43…−0.37 · PRE ≥60 · OF acceleration ≥0</div>${compact("🟢 CONTRA LONG",s10.LONG)}
                    <div class="formula">FOLLOW SHORT: BTC −0.58…−0.51 · PRE ≥45 · OF acceleration ≥0</div>${compact("🔴 FOLLOW SHORT",s10.SHORT)}
                  </section>
                  ${swingPanel}
                  <section class="card"><h2>🔒 LIVE Progressive Profit Lock</h2><div class="sub">Active progressive positions: ${progressiveOpen.length}</div><div class="tbl"><table><thead><tr><th>Coin</th><th>Side</th><th>Setup</th><th>Stage</th><th>Floor</th><th>MFE</th></tr></thead><tbody>${progRows||'<tr><td colspan="6">Няма активен Progressive lock.</td></tr>'}</tbody></table></div></section>
                  <section class="card"><h2>📚 Архив</h2><div class="tbl"><table><thead><tr><th>Дата</th><th>Trades</th><th>+</th><th>−</th><th>Prog</th><th>Forced</th><th>Best</th><th>ROI</th><th>P/L</th></tr></thead><tbody>${archive||'<tr><td colspan="9">Няма история.</td></tr>'}</tbody></table></div></section>
                  <div class="foot">V1.11.57 · BTC1M/BTC3M unchanged · BTC5M + BTC10M frozen formulas LIVE · causal BTC trigger → PRE-MOVE ≤180s · same Hyperliquid execution, Progressive Profit Lock and 3-minute fallback · no data reset.</div>
                  </main></body></html>`;
                  return new Response(html,{headers:{"content-type":"text/html; charset=utf-8","cache-control":"no-store"}});
                }

                if (url.pathname === "/forward-long-shadow-dashboard") {
                  await env.DB.prepare(`
                    CREATE TABLE IF NOT EXISTS forward_long_shadow (
                      id INTEGER PRIMARY KEY AUTOINCREMENT,
                      crossing_id INTEGER UNIQUE,
                      coin TEXT NOT NULL,
                      side TEXT NOT NULL,
                      crossing_ts INTEGER NOT NULL,
                      crossing_datetime TEXT,
                      entry_price REAL NOT NULL,
                      score REAL,
                      tp_pct REAL NOT NULL DEFAULT 0.50,
                      sl_pct REAL NOT NULL DEFAULT 0.15,
                      tp_price REAL,
                      sl_price REAL,
                      status TEXT NOT NULL DEFAULT 'OPEN',
                      exit_type TEXT,
                      exit_ts INTEGER,
                      exit_datetime TEXT,
                      exit_price REAL,
                      gross_return_pct REAL,
                      fee_pct REAL NOT NULL DEFAULT 0.07,
                      net_return_pct REAL,
                      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                      updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                    )
                  `).run();

                  const q:any=await env.DB.prepare(`
                    SELECT * FROM forward_long_shadow ORDER BY crossing_ts DESC LIMIT 200
                  `).all();
                  const trades:any[]=q?.results??[];
                  const closed=trades.filter((x:any)=>x.status==="CLOSED");
                  const tp=closed.filter((x:any)=>x.exit_type==="TP").length;
                  const sl=closed.filter((x:any)=>x.exit_type==="SL").length;
                  const time=closed.filter((x:any)=>x.exit_type==="TIME_30M").length;
                  const open=trades.filter((x:any)=>x.status==="OPEN").length;
                  const net=closed.reduce((s:number,x:any)=>s+Number(x.net_return_pct??0),0);
                  const avg=closed.length?net/closed.length:0;
                  const wr=closed.length?tp/closed.length*100:0;

                  const esc=(v:any)=>String(v??"").replace(/[&<>"']/g,(c:string)=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"} as any)[c]);
                  const fmt=(v:any)=>{
                    const n=Number(v); if(!Number.isFinite(n)) return "—";
                    if(Math.abs(n)>=100) return n.toFixed(2);
                    if(Math.abs(n)>=1) return n.toFixed(4).replace(/0+$/,"").replace(/\.$/,"");
                    return n.toFixed(6).replace(/0+$/,"").replace(/\.$/,"");
                  };
                  const pct=(v:any)=>{
                    const n=Number(v); if(!Number.isFinite(n)) return "—";
                    return `${n>0?"+":""}${n.toFixed(2)}%`;
                  };
                  const dur=(x:any)=>{
                    if(!x.exit_ts) return "OPEN";
                    const m=Math.max(0,Math.round((Number(x.exit_ts)-Number(x.crossing_ts))/60000));
                    return `${m}m`;
                  };
                  const localDate=(v:any)=>{
                    if(!v) return "—";
                    try{return new Intl.DateTimeFormat("bg-BG",{timeZone:"Europe/Sofia",day:"2-digit",month:"2-digit",hour:"2-digit",minute:"2-digit"}).format(new Date(v));}
                    catch{return String(v);}
                  };
                  const badge=(x:any)=>{
                    if(x.status==="OPEN") return `<span class="badge open">● OPEN</span>`;
                    if(x.exit_type==="TP") return `<span class="badge win">✓ TP</span>`;
                    if(x.exit_type==="SL") return `<span class="badge loss">✕ SL</span>`;
                    return `<span class="badge time">◷ TIME</span>`;
                  };

                  const rows=trades.map((x:any,i:number)=>`
                    <tr>
                      <td class="num">#${trades.length-i}</td>
                      <td><strong>${esc(x.coin)}</strong><div class="muted">${localDate(x.crossing_datetime)}</div></td>
                      <td>${Number(x.score??0).toFixed(2)}</td>
                      <td>${fmt(x.entry_price)}</td>
                      <td class="tp">${fmt(x.tp_price)}</td>
                      <td class="sl">${fmt(x.sl_price)}</td>
                      <td>${badge(x)}</td>
                      <td>${fmt(x.exit_price)}</td>
                      <td>${dur(x)}</td>
                      <td class="${Number(x.net_return_pct??0)>0?"positive":Number(x.net_return_pct??0)<0?"negative":""}"><strong>${x.status==="OPEN"?"—":pct(x.net_return_pct)}</strong></td>
                    </tr>`).join("");

                  const cards=trades.map((x:any,i:number)=>`
                    <article class="trade-card">
                      <div class="trade-top"><div><span class="trade-no">#${trades.length-i}</span> <strong>${esc(x.coin)}</strong></div>${badge(x)}</div>
                      <div class="muted">${localDate(x.crossing_datetime)} · Score ${Number(x.score??0).toFixed(2)} · ${dur(x)}</div>
                      <div class="prices">
                        <div><span>ENTRY</span><b>${fmt(x.entry_price)}</b></div>
                        <div><span>TP +0.50%</span><b class="tp">${fmt(x.tp_price)}</b></div>
                        <div><span>SL −0.15%</span><b class="sl">${fmt(x.sl_price)}</b></div>
                      </div>
                      <div class="trade-bottom"><span>Exit ${fmt(x.exit_price)}</span><strong class="${Number(x.net_return_pct??0)>0?"positive":Number(x.net_return_pct??0)<0?"negative":""}">${x.status==="OPEN"?"OPEN":pct(x.net_return_pct)+" NET"}</strong></div>
                    </article>`).join("");

                  const html=`<!doctype html><html lang="bg"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
                  <meta http-equiv="refresh" content="30">
                  <title>CryptoBot Forward Shadow</title>
                  <style>
                  *{box-sizing:border-box}body{margin:0;background:#0b1020;color:#edf2f7;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif}
                  .wrap{max-width:1180px;margin:auto;padding:22px}.head{display:flex;justify-content:space-between;gap:16px;align-items:flex-end;margin-bottom:18px}
                  h1{font-size:24px;margin:0 0 5px}.sub,.muted{color:#8fa0bb;font-size:13px}.live{font-size:12px;color:#7ee2a8}
                  .stats{display:grid;grid-template-columns:repeat(6,1fr);gap:10px;margin:18px 0}
                  .stat{background:#131b2f;border:1px solid #24304a;border-radius:14px;padding:14px}.stat span{display:block;color:#8fa0bb;font-size:12px;margin-bottom:5px}.stat b{font-size:21px}
                  .strategy{background:#10182a;border:1px solid #253451;border-radius:14px;padding:13px 15px;margin-bottom:16px;font-size:14px}
                  .positive,.tp{color:#62d995}.negative,.sl{color:#ff7b88}.badge{display:inline-block;padding:5px 9px;border-radius:999px;font-size:12px;font-weight:800}
                  .win{background:#153b2c;color:#72e7a6}.loss{background:#431e28;color:#ff8c98}.open{background:#423816;color:#ffd86b}.time{background:#25314c;color:#b9c8e5}
                  .tablebox{overflow:auto;background:#11192b;border:1px solid #24304a;border-radius:15px}table{width:100%;border-collapse:collapse;min-width:900px}
                  th,td{padding:12px 13px;text-align:left;border-bottom:1px solid #202b42;font-size:14px}th{color:#91a3bf;font-size:11px;text-transform:uppercase;letter-spacing:.06em;background:#151f34}
                  tr:last-child td{border-bottom:0}.num{color:#71809a}.cards{display:none}.foot{color:#71809a;font-size:12px;margin-top:13px}
                  @media(max-width:720px){.wrap{padding:14px}.head{align-items:flex-start;flex-direction:column}.stats{grid-template-columns:repeat(2,1fr)}.tablebox{display:none}.cards{display:grid;gap:10px}
                  .trade-card{background:#121b2e;border:1px solid #25314b;border-radius:15px;padding:14px}.trade-top,.trade-bottom{display:flex;justify-content:space-between;align-items:center}.trade-no{color:#71809a;font-size:12px}
                  .prices{display:grid;grid-template-columns:repeat(3,1fr);gap:7px;margin:13px 0}.prices div{background:#0c1425;border-radius:10px;padding:9px}.prices span{display:block;color:#71809a;font-size:9px;margin-bottom:4px}.prices b{font-size:12px}.trade-bottom{border-top:1px solid #25314b;padding-top:10px;font-size:13px}}
                  </style></head><body><main class="wrap">
                  <div class="head"><div><h1>📈 Forward LONG Shadow</h1><div class="sub">≥65 LONG · TP +0.50% · SL −0.15% · max 30 min</div></div><div class="live">● PAPER / RESEARCH · refresh 30s</div></div>
                  <section class="stats">
                    <div class="stat"><span>Сделки</span><b>${trades.length}</b></div>
                    <div class="stat"><span>TP / SL</span><b>${tp} / ${sl}</b></div>
                    <div class="stat"><span>Win rate</span><b>${wr.toFixed(1)}%</b></div>
                    <div class="stat"><span>Avg net</span><b class="${avg>=0?"positive":"negative"}">${pct(avg)}</b></div>
                    <div class="stat"><span>Total net</span><b class="${net>=0?"positive":"negative"}">${pct(net)}</b></div>
                    <div class="stat"><span>P/L @ $1000</span><b class="${net>=0?"positive":"negative"}">$${(net*10).toFixed(2)}</b></div>
                  </section>
                  <div class="strategy">OPEN: <b>${open}</b> &nbsp; · &nbsp; TP: <b class="positive">${tp}</b> &nbsp; · &nbsp; SL: <b class="negative">${sl}</b> &nbsp; · &nbsp; TIME: <b>${time}</b> &nbsp; · &nbsp; Fee: 0.07% round trip</div>
                  <div class="tablebox"><table><thead><tr><th>#</th><th>Coin / време</th><th>Score</th><th>Entry</th><th>TP</th><th>SL</th><th>Резултат</th><th>Exit</th><th>Време</th><th>Net</th></tr></thead><tbody>${rows||'<tr><td colspan="10">Още няма forward сделки.</td></tr>'}</tbody></table></div>
                  <section class="cards">${cards||'<div class="trade-card">Още няма forward сделки.</div>'}</section>
                  <div class="foot">V1.8.9 · Само сделки след старта на forward теста · Цените са форматирани само визуално, изчисленията пазят пълната точност.</div>
                  </main></body></html>`;
                  return new Response(html,{headers:{"content-type":"text/html; charset=utf-8","cache-control":"no-store"}});
                }

                if (url.pathname === "/forward-long-shadow") {
                  await env.DB.prepare(`
                    CREATE TABLE IF NOT EXISTS forward_long_shadow (
                      id INTEGER PRIMARY KEY AUTOINCREMENT,
                      crossing_id INTEGER UNIQUE,
                      coin TEXT NOT NULL,
                      side TEXT NOT NULL,
                      crossing_ts INTEGER NOT NULL,
                      crossing_datetime TEXT,
                      entry_price REAL NOT NULL,
                      score REAL,
                      tp_pct REAL NOT NULL DEFAULT 0.50,
                      sl_pct REAL NOT NULL DEFAULT 0.15,
                      tp_price REAL,
                      sl_price REAL,
                      status TEXT NOT NULL DEFAULT 'OPEN',
                      exit_type TEXT,
                      exit_ts INTEGER,
                      exit_datetime TEXT,
                      exit_price REAL,
                      gross_return_pct REAL,
                      fee_pct REAL NOT NULL DEFAULT 0.07,
                      net_return_pct REAL,
                      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                      updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                    )
                  `).run();

                  const rows:any = await env.DB.prepare(`
                    SELECT id, crossing_id, coin, side, crossing_ts, crossing_datetime,
                           entry_price, score, tp_pct, sl_pct, tp_price, sl_price,
                           status, exit_type, exit_ts, exit_datetime, exit_price,
                           gross_return_pct, fee_pct, net_return_pct
                    FROM forward_long_shadow
                    ORDER BY crossing_ts DESC
                    LIMIT 200
                  `).all();

                  const trades:any[] = rows?.results ?? [];
                  const closed = trades.filter((x:any)=>x.status==="CLOSED");
                  const wins = closed.filter((x:any)=>x.exit_type==="TP").length;
                  const losses = closed.filter((x:any)=>x.exit_type==="SL").length;
                  const time = closed.filter((x:any)=>x.exit_type==="TIME_30M").length;
                  const net = closed.reduce((s:number,x:any)=>s+Number(x.net_return_pct??0),0);

                  return json({
                    success:true,
                    worker:"cryptobot",
                    version:VERSION,
                    mode:"FORWARD_LONG_SHADOW_READABLE",
                    trading:"REAL_TRADING_DISABLED",
                    strategy:{
                      threshold:">=65",
                      side:"LONG",
                      tp_pct:0.50,
                      sl_pct:0.15,
                      fee_round_trip_pct:0.07,
                      max_hold_minutes:30,
                      start_rule:"ONLY crossings first seen after V1.8.8 deploy; old crossings are not backfilled"
                    },
                    summary:{
                      total:trades.length,
                      open:trades.filter((x:any)=>x.status==="OPEN").length,
                      closed:closed.length,
                      tp:wins,
                      sl:losses,
                      time_exit:time,
                      net_return_sum_pct:Number(net.toFixed(4)),
                      pnl_usd_at_100_notional:Number(net.toFixed(2)),
                      pnl_usd_at_1000_notional:Number((net*10).toFixed(2))
                    },
                    columns_explained:{
                      entry:"price when >=65 LONG crossing was first captured",
                      tp:"target +0.50%",
                      sl:"stop -0.15%",
                      result:"OPEN / TP / SL / TIME_30M",
                      net:"result after 0.07% assumed round-trip fee"
                    },
                    trades:trades.map((x:any)=>({
                      id:x.id,
                      coin:x.coin,
                      date:x.crossing_datetime,
                      score:x.score,
                      entry:x.entry_price,
                      tp:x.tp_price,
                      sl:x.sl_price,
                      result:x.status==="OPEN" ? "OPEN" : x.exit_type,
                      exit:x.exit_price,
                      gross_pct:x.gross_return_pct,
                      fee_pct:x.fee_pct,
                      net_pct:x.net_return_pct
                    }))
                  });
                }

                if (url.pathname === "/tp-sl-matrix-by-side") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const side=(url.searchParams.get("side")??"LONG").toUpperCase();
                  if(side!=="LONG"&&side!=="SHORT"){
                    return json({success:false,error:"INVALID_SIDE",allowed:["LONG","SHORT"]},400);
                  }

                  const q:any=await env.DB.prepare(`
                    SELECT id,coin,side,crossing_ts,crossing_price,crossing_score,
                           return_30m_pct,outcome_complete
                    FROM signal_65_crossings
                    WHERE outcome_complete=1 AND side=?
                    ORDER BY crossing_ts ASC
                  `).bind(side).all();
                  const crossings:any[]=q?.results??[];

                  if(!crossings.length){
                    return json({success:true,worker:"cryptobot",version:VERSION,
                      mode:"TP_SL_MATRIX_BY_SIDE_RESEARCH",trading:"REAL_TRADING_DISABLED",side,
                      crossings_used:0,combinations:0,top_by_net_return:[],matrix:[]});
                  }

                  // V1.8.4 DATA WINDOW FIX:
                  // Merge only the actual +30m crossing windows per coin.
                  // This avoids loading the entire time span between the oldest/newest crossing.
                  const byCoin=new Map<string,{start:number,end:number}[]>();
                  for(const c of crossings){
                    const t=Number(c.crossing_ts);
                    if(!Number.isFinite(t)) continue;
                    const coin=String(c.coin);
                    if(!byCoin.has(coin)) byCoin.set(coin,[]);
                    byCoin.get(coin)!.push({start:t,end:t+30*60*1000});
                  }

                  const mergedWindows:{coin:string,start:number,end:number}[]=[];
                  for(const [coin,windows] of byCoin){
                    windows.sort((a,b)=>a.start-b.start);
                    let cur:any=null;
                    for(const w of windows){
                      if(!cur) cur={coin,start:w.start,end:w.end};
                      else if(w.start<=cur.end){
                        cur.end=Math.max(cur.end,w.end);
                      }else{
                        mergedWindows.push(cur);
                        cur={coin,start:w.start,end:w.end};
                      }
                    }
                    if(cur) mergedWindows.push(cur);
                  }

                  const snapshotsByCoin=new Map<string,any[]>();
                  let snapshotsLoaded=0;
                  let snapshotQueries=0;

                  // One query per merged real window, not per TP/SL combination.
                  for(const w of mergedWindows){
                    const r:any=await env.DB.prepare(`
                      SELECT coin,ts,price
                      FROM market_snapshots
                      WHERE coin=? AND ts>=? AND ts<=?
                      ORDER BY ts ASC
                    `).bind(w.coin,w.start,w.end).all();
                    snapshotQueries++;
                    const rows:any[]=r?.results??[];
                    snapshotsLoaded+=rows.length;
                    if(!snapshotsByCoin.has(w.coin)) snapshotsByCoin.set(w.coin,[]);
                    snapshotsByCoin.get(w.coin)!.push(...rows);
                  }

                  for(const rows of snapshotsByCoin.values())
                    rows.sort((a:any,b:any)=>Number(a.ts)-Number(b.ts));

                  const prepared=crossings.map((c:any)=>{
                    const t=Number(c.crossing_ts),end=t+30*60*1000;
                    const all=snapshotsByCoin.get(String(c.coin))??[];
                    const snaps=all.filter((s:any)=>Number(s.ts)>=t&&Number(s.ts)<=end);
                    return {...c,_snaps:snaps};
                  });

                  const tpValues=[0.20,0.25,0.30,0.35,0.40,0.50];
                  const slValues=[0.15,0.20,0.25,0.30,0.35,0.40];
                  const feePct=PAPER_FEE_RATE_PER_SIDE*2*100;
                  const matrix:any[]=[];

                  for(const tp of tpValues) for(const sl of slValues){
                    let tpFirst=0,slFirst=0,timeExit=0,grossSum=0;
                    const netReturns:number[]=[];
                    for(const c of prepared){
                      const entryPrice=Number(c.crossing_price);
                      if(!Number.isFinite(entryPrice)||entryPrice<=0) continue;
                      let gross:number|null=null,hit:string|null=null;
                      for(const x of c._snaps){
                        const px=Number(x.price);
                        if(!Number.isFinite(px)||px<=0) continue;
                        const r=c.side==="SHORT"
                          ?((entryPrice-px)/entryPrice)*100
                          :((px-entryPrice)/entryPrice)*100;
                        if(r>=tp){gross=tp;hit="TP";break}
                        if(r<=-sl){gross=-sl;hit="SL";break}
                      }
                      if(hit==="TP")tpFirst++;
                      else if(hit==="SL")slFirst++;
                      else{
                        timeExit++;
                        const r=Number(c.return_30m_pct);
                        gross=Number.isFinite(r)?r:0;
                      }
                      grossSum+=Number(gross??0);
                      netReturns.push(Number(gross??0)-feePct);
                    }
                    const netSum=netReturns.reduce((a,b)=>a+b,0);
                    const a=[...netReturns].sort((x,y)=>x-y);
                    const med=!a.length?null:(a.length%2?a[Math.floor(a.length/2)]:(a[a.length/2-1]+a[a.length/2])/2);
                    matrix.push({
                      tp_pct:tp,sl_pct:sl,completed:netReturns.length,
                      tp_first:tpFirst,sl_first:slFirst,time_exit_30m:timeExit,
                      gross_return_sum_pct:round(grossSum,4),
                      net_return_sum_pct:round(netSum,4),
                      avg_net_return_pct:netReturns.length?round(netSum/netReturns.length,4):null,
                      median_net_return_pct:med===null?null:round(med,4),
                      pnl_usd_at_100_notional_each:round(netSum,4),
                      profitable_after_fees:netSum>0
                    });
                  }

                  const ranked=[...matrix].sort((a:any,b:any)=>Number(b.net_return_sum_pct)-Number(a.net_return_sum_pct));

                  return json({
                    success:true,worker:"cryptobot",version:VERSION,
                    mode:"TP_SL_MATRIX_BY_SIDE_RESEARCH",trading:"REAL_TRADING_DISABLED",side,
                    performance:{
                      crossing_query:1,
                      snapshot_queries:snapshotQueries,
                      total_d1_queries:1+snapshotQueries,
                      merged_data_windows:mergedWindows.length,
                      raw_crossing_windows:crossings.length,
                      snapshots_loaded:snapshotsLoaded,
                      calculation:"IN_MEMORY",
                      optimization:"ONLY_ACTUAL_MERGED_30M_CROSSING_WINDOWS"
                    },
                    methodology:{
                      trigger:"completed >=65 crossings only",
                      replay:"minute market_snapshots only inside each crossing +30m window",
                      tp_values_pct:tpValues,sl_values_pct:slValues,
                      round_trip_fee_pct:round(feePct,4),
                      time_exit:"directional return_30m_pct if neither sampled barrier is reached",
                      limitation:"minute sampled prices can miss intraminute TP/SL touches; research only"
                    },
                    crossings_used:crossings.length,combinations:matrix.length,
                    current_config:{tp_pct:PAPER_TP_PCT,sl_pct:PAPER_SL_PCT},
                    top_by_net_return:ranked.slice(0,10),matrix
                  });
                }

                if (url.pathname === "/tp-sl-matrix") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const q:any=await env.DB.prepare(`
                    SELECT id,coin,side,crossing_ts,crossing_price,crossing_score,
                           return_30m_pct,outcome_complete
                    FROM signal_65_crossings
                    WHERE outcome_complete=1
                    ORDER BY crossing_ts ASC
                  `).all();
                  const crossings:any[]=q?.results??[];

                  if(!crossings.length){
                    return json({success:true,worker:"cryptobot",version:VERSION,
                      mode:"TP_SL_MATRIX_RESEARCH",trading:"REAL_TRADING_DISABLED",
                      crossings_used:0,combinations:0,top_by_net_return:[],matrix:[]});
                  }

                  // V1.8.4 DATA WINDOW FIX:
                  // Merge only the actual +30m crossing windows per coin.
                  // This avoids loading the entire time span between the oldest/newest crossing.
                  const byCoin=new Map<string,{start:number,end:number}[]>();
                  for(const c of crossings){
                    const t=Number(c.crossing_ts);
                    if(!Number.isFinite(t)) continue;
                    const coin=String(c.coin);
                    if(!byCoin.has(coin)) byCoin.set(coin,[]);
                    byCoin.get(coin)!.push({start:t,end:t+30*60*1000});
                  }

                  const mergedWindows:{coin:string,start:number,end:number}[]=[];
                  for(const [coin,windows] of byCoin){
                    windows.sort((a,b)=>a.start-b.start);
                    let cur:any=null;
                    for(const w of windows){
                      if(!cur) cur={coin,start:w.start,end:w.end};
                      else if(w.start<=cur.end){
                        cur.end=Math.max(cur.end,w.end);
                      }else{
                        mergedWindows.push(cur);
                        cur={coin,start:w.start,end:w.end};
                      }
                    }
                    if(cur) mergedWindows.push(cur);
                  }

                  const snapshotsByCoin=new Map<string,any[]>();
                  let snapshotsLoaded=0;
                  let snapshotQueries=0;

                  // One query per merged real window, not per TP/SL combination.
                  for(const w of mergedWindows){
                    const r:any=await env.DB.prepare(`
                      SELECT coin,ts,price
                      FROM market_snapshots
                      WHERE coin=? AND ts>=? AND ts<=?
                      ORDER BY ts ASC
                    `).bind(w.coin,w.start,w.end).all();
                    snapshotQueries++;
                    const rows:any[]=r?.results??[];
                    snapshotsLoaded+=rows.length;
                    if(!snapshotsByCoin.has(w.coin)) snapshotsByCoin.set(w.coin,[]);
                    snapshotsByCoin.get(w.coin)!.push(...rows);
                  }

                  for(const rows of snapshotsByCoin.values())
                    rows.sort((a:any,b:any)=>Number(a.ts)-Number(b.ts));

                  const prepared=crossings.map((c:any)=>{
                    const t=Number(c.crossing_ts),end=t+30*60*1000;
                    const all=snapshotsByCoin.get(String(c.coin))??[];
                    const snaps=all.filter((s:any)=>Number(s.ts)>=t&&Number(s.ts)<=end);
                    return {...c,_snaps:snaps};
                  });

                  const tpValues=[0.20,0.25,0.30,0.35,0.40,0.50];
                  const slValues=[0.15,0.20,0.25,0.30,0.35,0.40];
                  const feePct=PAPER_FEE_RATE_PER_SIDE*2*100;
                  const matrix:any[]=[];

                  for(const tp of tpValues) for(const sl of slValues){
                    let tpFirst=0,slFirst=0,timeExit=0,grossSum=0;
                    const netReturns:number[]=[];
                    for(const c of prepared){
                      const entryPrice=Number(c.crossing_price);
                      if(!Number.isFinite(entryPrice)||entryPrice<=0) continue;
                      let gross:number|null=null,hit:string|null=null;
                      for(const x of c._snaps){
                        const px=Number(x.price);
                        if(!Number.isFinite(px)||px<=0) continue;
                        const r=c.side==="SHORT"
                          ?((entryPrice-px)/entryPrice)*100
                          :((px-entryPrice)/entryPrice)*100;
                        if(r>=tp){gross=tp;hit="TP";break}
                        if(r<=-sl){gross=-sl;hit="SL";break}
                      }
                      if(hit==="TP")tpFirst++;
                      else if(hit==="SL")slFirst++;
                      else{
                        timeExit++;
                        const r=Number(c.return_30m_pct);
                        gross=Number.isFinite(r)?r:0;
                      }
                      grossSum+=Number(gross??0);
                      netReturns.push(Number(gross??0)-feePct);
                    }
                    const netSum=netReturns.reduce((a,b)=>a+b,0);
                    const a=[...netReturns].sort((x,y)=>x-y);
                    const med=!a.length?null:(a.length%2?a[Math.floor(a.length/2)]:(a[a.length/2-1]+a[a.length/2])/2);
                    matrix.push({
                      tp_pct:tp,sl_pct:sl,completed:netReturns.length,
                      tp_first:tpFirst,sl_first:slFirst,time_exit_30m:timeExit,
                      gross_return_sum_pct:round(grossSum,4),
                      net_return_sum_pct:round(netSum,4),
                      avg_net_return_pct:netReturns.length?round(netSum/netReturns.length,4):null,
                      median_net_return_pct:med===null?null:round(med,4),
                      pnl_usd_at_100_notional_each:round(netSum,4),
                      profitable_after_fees:netSum>0
                    });
                  }

                  const ranked=[...matrix].sort((a:any,b:any)=>Number(b.net_return_sum_pct)-Number(a.net_return_sum_pct));

                  return json({
                    success:true,worker:"cryptobot",version:VERSION,
                    mode:"TP_SL_MATRIX_RESEARCH",trading:"REAL_TRADING_DISABLED",
                    performance:{
                      crossing_query:1,
                      snapshot_queries:snapshotQueries,
                      total_d1_queries:1+snapshotQueries,
                      merged_data_windows:mergedWindows.length,
                      raw_crossing_windows:crossings.length,
                      snapshots_loaded:snapshotsLoaded,
                      calculation:"IN_MEMORY",
                      optimization:"ONLY_ACTUAL_MERGED_30M_CROSSING_WINDOWS"
                    },
                    methodology:{
                      trigger:"completed >=65 crossings only",
                      replay:"minute market_snapshots only inside each crossing +30m window",
                      tp_values_pct:tpValues,sl_values_pct:slValues,
                      round_trip_fee_pct:round(feePct,4),
                      time_exit:"directional return_30m_pct if neither sampled barrier is reached",
                      limitation:"minute sampled prices can miss intraminute TP/SL touches; research only"
                    },
                    crossings_used:crossings.length,combinations:matrix.length,
                    current_config:{tp_pct:PAPER_TP_PCT,sl_pct:PAPER_SL_PCT},
                    top_by_net_return:ranked.slice(0,10),matrix
                  });
                }


                // ============================================================
                // V1.9.14 — TIME / MAX-HOLD POST-EXIT RESEARCH
                // Research only. Does NOT change signal, TP/SL, execution or trading.
                //
                // Phase 1: replay the actual configured strategy for the first 30m:
                //   LONG  TP +0.50% / SL -0.15%
                //   SHORT TP +0.50% / SL -0.40%
                // Only crossings that reach 30m without TP/SL become TIME_30M.
                //
                // Phase 2: keep the ORIGINAL entry and ORIGINAL TP/SL levels and
                // observe minutes 30..60. Mark:
                //   TIME_THEN_TP / TIME_THEN_SL / TIME_THEN_NEITHER / PENDING_POST_30M
                // The real result remains TIME_30M; post-exit is counterfactual research.
                // ============================================================

                // ============================================================
                // V1.9.15 — BASELINE 30M vs FEE-ADJUSTED BREAK-EVEN EXTEND 60M
                // RESEARCH ONLY — does not modify real execution.
                //
                // Strategy replay:
                // 0..30m:
                //   LONG  TP +0.50 / SL -0.15
                //   SHORT TP +0.50 / SL -0.40
                //
                // If no barrier by 30m:
                //   - losing/flat at 30m => close at 30m
                //   - profitable at 30m => extend to 60m
                //     with fee-adjusted break-even protection.
                //
                // Fee-adjusted BE target is +0.07% gross directional return,
                // so after the configured 0.07% round-trip fee the research
                // result is approximately 0.00% net before slippage.
                // ============================================================

                // ============================================================
                // V1.9.16 — PROGRESSIVE SL / BREAK-EVEN MATRIX
                // RESEARCH ONLY. Real execution is unchanged.
                //
                // Replays each completed >=65 crossing from entry through 30m.
                // Baseline:
                //   LONG  TP +0.50 / SL -0.15
                //   SHORT TP +0.50 / SL -0.40
                //
                // Progressive variants raise the protected directional return
                // as MFE reaches successive trigger levels.
                //
                // IMPORTANT: market_snapshots are minute samples, so a candle
                // can cross multiple levels between samples. To avoid pretending
                // we know intraminute ordering, each snapshot first advances the
                // stop from the observed favorable return, then checks whether
                // the observed return is <= the active stop. This is research,
                // not tick-accurate execution simulation.
                // ============================================================

                // ============================================================
                // V1.9.17 — SHORT SL 0.15 + PROGRESSIVE RESEARCH
                // RESEARCH ONLY. Real execution is unchanged.
                //
                // Compares SHORT-only:
                //   A) current baseline: TP +0.50 / SL -0.40
                //   B) tighter baseline: TP +0.50 / SL -0.15
                //   C) tighter -0.15 baseline + progressive A/B/C
                //
                // Uses the same minute-snapshot methodology as V1.9.16.
                // ============================================================
                if (url.pathname === "/short-sl015-analysis") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const FEE=0.07;
                  const MAX_MIN=30;
                  const TP=0.50;

                  const variants=[
                    {
                      id:"SHORT_SL015",
                      name:"SHORT TP 0.50 / SL 0.15",
                      sl:0.15,
                      steps:null
                    },
                    {
                      id:"SHORT_SL015_PROG_A",
                      name:"SHORT SL 0.15 + Progressive A",
                      sl:0.15,
                      steps:[
                        {trigger:0.15,stop:0.07},
                        {trigger:0.25,stop:0.10},
                        {trigger:0.35,stop:0.20},
                        {trigger:0.45,stop:0.30}
                      ]
                    },
                    {
                      id:"SHORT_SL015_PROG_B",
                      name:"SHORT SL 0.15 + Progressive B",
                      sl:0.15,
                      steps:[
                        {trigger:0.20,stop:0.07},
                        {trigger:0.30,stop:0.15},
                        {trigger:0.40,stop:0.25}
                      ]
                    },
                    {
                      id:"SHORT_SL015_PROG_C",
                      name:"SHORT SL 0.15 + Progressive C",
                      sl:0.15,
                      steps:[
                        {trigger:0.25,stop:0.07},
                        {trigger:0.35,stop:0.15},
                        {trigger:0.45,stop:0.25}
                      ]
                    }
                  ];

                  const q:any=await env.DB.prepare(`
                    SELECT id,episode_id,coin,side,crossing_ts,crossing_datetime,
                           crossing_price,crossing_score,outcome_complete
                    FROM signal_65_crossings
                    WHERE outcome_complete=1 AND side='SHORT'
                    ORDER BY crossing_ts ASC
                  `).all();

                  const crossings:any[]=q?.results??[];
                  const now=Date.now();

                  const byCoin=new Map<string,{start:number,end:number}[]>();
                  for(const c of crossings){
                    const t=Number(c.crossing_ts);
                    if(!Number.isFinite(t)) continue;
                    const coin=String(c.coin);
                    if(!byCoin.has(coin)) byCoin.set(coin,[]);
                    byCoin.get(coin)!.push({start:t,end:t+MAX_MIN*60*1000});
                  }

                  const merged:{coin:string,start:number,end:number}[]=[];
                  for(const [coin,ws] of byCoin){
                    ws.sort((a,b)=>a.start-b.start);
                    let cur:any=null;
                    for(const w of ws){
                      if(!cur) cur={coin,start:w.start,end:w.end};
                      else if(w.start<=cur.end) cur.end=Math.max(cur.end,w.end);
                      else {merged.push(cur);cur={coin,start:w.start,end:w.end};}
                    }
                    if(cur) merged.push(cur);
                  }

                  const snapMap=new Map<string,any[]>();
                  let snapshotQueries=0,snapshotsLoaded=0;
                  for(const w of merged){
                    const r:any=await env.DB.prepare(`
                      SELECT coin,ts,price
                      FROM market_snapshots
                      WHERE coin=? AND ts>=? AND ts<=?
                      ORDER BY ts ASC
                    `).bind(w.coin,w.start,Math.min(now,w.end)).all();
                    snapshotQueries++;
                    const rows:any[]=r?.results??[];
                    snapshotsLoaded+=rows.length;
                    if(!snapMap.has(w.coin)) snapMap.set(w.coin,[]);
                    snapMap.get(w.coin)!.push(...rows);
                  }
                  for(const rows of snapMap.values())
                    rows.sort((a:any,b:any)=>Number(a.ts)-Number(b.ts));

                  const shortReturn=(entry:number,px:number)=>((entry-px)/entry)*100;

                  const replay=(entry:number,rows:any[],sl:number,steps:any[]|null)=>{
                    let activeStop=-sl;
                    let maxFav=0;
                    let stopMoves=0;
                    let highestTrigger=0;
                    let lastPx=entry,lastTs:number|null=null;

                    for(const x of rows){
                      const px=Number(x.price),ts=Number(x.ts);
                      if(!Number.isFinite(px)||px<=0||!Number.isFinite(ts)) continue;
                      lastPx=px; lastTs=ts;
                      const r=shortReturn(entry,px);
                      maxFav=Math.max(maxFav,r);

                      if(r>=TP){
                        return {result:"TP",gross:TP,exit_px:px,exit_ts:ts,
                          max_favorable_pct:maxFav,active_stop_pct:activeStop,
                          stop_moves:stopMoves,highest_trigger_pct:highestTrigger};
                      }

                      if(steps){
                        for(const st of steps){
                          if(maxFav>=st.trigger && st.stop>activeStop){
                            activeStop=st.stop;
                            stopMoves++;
                            highestTrigger=Math.max(highestTrigger,st.trigger);
                          }
                        }
                      }

                      if(r<=activeStop){
                        const progressive=activeStop>=0;
                        return {
                          result:progressive
                            ? (activeStop<=FEE+1e-9 ? "FEE_BE_STOP" : "PROFIT_LOCK_STOP")
                            : "SL",
                          gross:activeStop,exit_px:px,exit_ts:ts,
                          max_favorable_pct:maxFav,active_stop_pct:activeStop,
                          stop_moves:stopMoves,highest_trigger_pct:highestTrigger
                        };
                      }
                    }

                    const gross=shortReturn(entry,lastPx);
                    return {result:"TIME_30M",gross,exit_px:lastPx,exit_ts:lastTs,
                      max_favorable_pct:maxFav,active_stop_pct:activeStop,
                      stop_moves:stopMoves,highest_trigger_pct:highestTrigger};
                  };

                  const perTrade:any[]=[];
                  for(const c of crossings){
                    const start=Number(c.crossing_ts),entry=Number(c.crossing_price);
                    if(!Number.isFinite(start)||!Number.isFinite(entry)||entry<=0) continue;
                    const end=start+MAX_MIN*60*1000;
                    const rows=(snapMap.get(String(c.coin))??[])
                      .filter((x:any)=>Number(x.ts)>=start&&Number(x.ts)<=end);
                    if(!rows.length) continue;

                    const current=replay(entry,rows,0.40,null);
                    const vr:any={};
                    for(const v of variants) vr[v.id]=replay(entry,rows,v.sl,v.steps);

                    perTrade.push({
                      crossing_id:c.id,episode_id:c.episode_id,coin:c.coin,
                      crossing_score:c.crossing_score,entry_price:entry,
                      current_short_sl040:{
                        result:current.result,
                        gross_pct:round(current.gross,4),
                        net_pct:round(current.gross-FEE,4),
                        max_favorable_pct:round(current.max_favorable_pct,4)
                      },
                      variants:Object.fromEntries(variants.map(v=>{
                        const x=vr[v.id];
                        return [v.id,{
                          result:x.result,
                          gross_pct:round(x.gross,4),
                          net_pct:round(x.gross-FEE,4),
                          difference_vs_current_sl040_net_pct:round(x.gross-current.gross,4),
                          stop_moves:x.stop_moves,
                          highest_trigger_pct:round(x.highest_trigger_pct,4),
                          final_active_stop_pct:round(x.active_stop_pct,4)
                        }];
                      }))
                    });
                  }

                  const currentNet=perTrade.reduce((s:number,t:any)=>s+Number(t.current_short_sl040.net_pct),0);

                  const summarize=(v:any)=>{
                    const arr=perTrade;
                    const val=arr.reduce((s:number,t:any)=>s+Number(t.variants[v.id].net_pct),0);
                    return {
                      id:v.id,
                      name:v.name,
                      sl_pct:v.sl,
                      steps:v.steps,
                      trades:arr.length,
                      current_sl040_net_sum_pct:round(currentNet,4),
                      variant_net_sum_pct:round(val,4),
                      difference_vs_current_sl040_pct:round(val-currentNet,4),
                      relative_change_vs_current_pct:currentNet!==0
                        ? round(((val/currentNet)-1)*100,2)
                        : null,
                      avg_net_pct:arr.length?round(val/arr.length,4):null,
                      positive_net:arr.filter((t:any)=>Number(t.variants[v.id].net_pct)>0).length,
                      negative_net:arr.filter((t:any)=>Number(t.variants[v.id].net_pct)<0).length,
                      flat_net:arr.filter((t:any)=>Number(t.variants[v.id].net_pct)===0).length,
                      tp:arr.filter((t:any)=>t.variants[v.id].result==="TP").length,
                      sl:arr.filter((t:any)=>t.variants[v.id].result==="SL").length,
                      fee_be_stop:arr.filter((t:any)=>t.variants[v.id].result==="FEE_BE_STOP").length,
                      profit_lock_stop:arr.filter((t:any)=>t.variants[v.id].result==="PROFIT_LOCK_STOP").length,
                      time_30m:arr.filter((t:any)=>t.variants[v.id].result==="TIME_30M").length
                    };
                  };

                  const matrix=variants.map(summarize)
                    .sort((a:any,b:any)=>b.variant_net_sum_pct-a.variant_net_sum_pct);

                  return json({
                    success:true,
                    worker:"cryptobot",
                    version:VERSION,
                    mode:"SHORT_SL_015_RESEARCH",
                    trading:"REAL_TRADING_DISABLED",
                    methodology:{
                      horizon_minutes:MAX_MIN,
                      fee_pct_round_trip:FEE,
                      tp_pct:TP,
                      current_short_sl_pct:0.40,
                      test_short_sl_pct:0.15,
                      limitation:"minute snapshots are not tick data; intraminute TP/SL/progressive ordering can be missed"
                    },
                    performance:{
                      crossing_query:1,
                      snapshot_queries:snapshotQueries,
                      total_d1_queries:1+snapshotQueries,
                      merged_data_windows:merged.length,
                      snapshots_loaded:snapshotsLoaded
                    },
                    current_short_sl040:{
                      trades:perTrade.length,
                      net_sum_pct:round(currentNet,4),
                      avg_net_pct:perTrade.length?round(currentNet/perTrade.length,4):null
                    },
                    matrix,
                    trades:perTrade
                  });
                }

                if (url.pathname === "/progressive-sl-analysis") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const sideParam=(url.searchParams.get("side")??"ALL").toUpperCase();
                  if(!["ALL","LONG","SHORT"].includes(sideParam)){
                    return json({success:false,error:"INVALID_SIDE",allowed:["ALL","LONG","SHORT"]},400);
                  }

                  const FEE=0.07;
                  const MAX_MIN=30;
                  const cfgFor=(side:string)=>side==="SHORT"
                    ? {tp:0.50,sl:0.40}
                    : {tp:0.50,sl:0.15};

                  // Stops are directional gross-return percentages.
                  // Example +0.10 means lock +0.10% gross in the signal direction.
                  const variants=[
                    {
                      id:"BE_015",
                      name:"BE after +0.15%",
                      steps:[{trigger:0.15,stop:0.07}]
                    },
                    {
                      id:"BE_020",
                      name:"BE after +0.20%",
                      steps:[{trigger:0.20,stop:0.07}]
                    },
                    {
                      id:"PROG_A",
                      name:"Progressive A",
                      steps:[
                        {trigger:0.15,stop:0.07},
                        {trigger:0.25,stop:0.10},
                        {trigger:0.35,stop:0.20},
                        {trigger:0.45,stop:0.30}
                      ]
                    },
                    {
                      id:"PROG_B",
                      name:"Progressive B",
                      steps:[
                        {trigger:0.20,stop:0.07},
                        {trigger:0.30,stop:0.15},
                        {trigger:0.40,stop:0.25}
                      ]
                    },
                    {
                      id:"PROG_C",
                      name:"Progressive C",
                      steps:[
                        {trigger:0.25,stop:0.07},
                        {trigger:0.35,stop:0.15},
                        {trigger:0.45,stop:0.25}
                      ]
                    }
                  ];

                  const q:any=await env.DB.prepare(`
                    SELECT id,episode_id,coin,side,crossing_ts,crossing_datetime,
                           crossing_price,crossing_score,outcome_complete
                    FROM signal_65_crossings
                    WHERE outcome_complete=1
                      AND (?='ALL' OR side=?)
                    ORDER BY crossing_ts ASC
                  `).bind(sideParam,sideParam).all();

                  const crossings:any[]=q?.results??[];
                  const now=Date.now();

                  // Merge overlapping 30m windows by coin to keep D1 query count low.
                  const byCoin=new Map<string,{start:number,end:number}[]>();
                  for(const c of crossings){
                    const t=Number(c.crossing_ts);
                    if(!Number.isFinite(t)) continue;
                    const coin=String(c.coin);
                    if(!byCoin.has(coin)) byCoin.set(coin,[]);
                    byCoin.get(coin)!.push({start:t,end:t+MAX_MIN*60*1000});
                  }
                  const merged:{coin:string,start:number,end:number}[]=[];
                  for(const [coin,ws] of byCoin){
                    ws.sort((a,b)=>a.start-b.start);
                    let cur:any=null;
                    for(const w of ws){
                      if(!cur) cur={coin,start:w.start,end:w.end};
                      else if(w.start<=cur.end) cur.end=Math.max(cur.end,w.end);
                      else {merged.push(cur);cur={coin,start:w.start,end:w.end};}
                    }
                    if(cur) merged.push(cur);
                  }

                  const snapMap=new Map<string,any[]>();
                  let snapshotQueries=0,snapshotsLoaded=0;
                  for(const w of merged){
                    const r:any=await env.DB.prepare(`
                      SELECT coin,ts,price
                      FROM market_snapshots
                      WHERE coin=? AND ts>=? AND ts<=?
                      ORDER BY ts ASC
                    `).bind(w.coin,w.start,Math.min(now,w.end)).all();
                    snapshotQueries++;
                    const rows:any[]=r?.results??[];
                    snapshotsLoaded+=rows.length;
                    if(!snapMap.has(w.coin)) snapMap.set(w.coin,[]);
                    snapMap.get(w.coin)!.push(...rows);
                  }
                  for(const rows of snapMap.values())
                    rows.sort((a:any,b:any)=>Number(a.ts)-Number(b.ts));

                  const directionalReturn=(side:string,entry:number,px:number)=>
                    side==="SHORT" ? ((entry-px)/entry)*100 : ((px-entry)/entry)*100;

                  const replay=(side:string,entry:number,rows:any[],steps:any[]|null)=>{
                    const cfg=cfgFor(side);
                    let activeStop=-cfg.sl;
                    let maxFav=0;
                    let stopMoves=0;
                    let highestTrigger=0;
                    let lastPx=entry,lastTs:number|null=null;

                    for(const x of rows){
                      const px=Number(x.price),ts=Number(x.ts);
                      if(!Number.isFinite(px)||px<=0||!Number.isFinite(ts)) continue;
                      lastPx=px; lastTs=ts;
                      const r=directionalReturn(side,entry,px);
                      maxFav=Math.max(maxFav,r);

                      if(r>=cfg.tp){
                        return {result:"TP",gross:cfg.tp,exit_px:px,exit_ts:ts,
                                max_favorable_pct:maxFav,active_stop_pct:activeStop,
                                stop_moves:stopMoves,highest_trigger_pct:highestTrigger};
                      }

                      if(steps){
                        for(const st of steps){
                          if(maxFav>=st.trigger && st.stop>activeStop){
                            activeStop=st.stop;
                            stopMoves++;
                            highestTrigger=Math.max(highestTrigger,st.trigger);
                          }
                        }
                      }

                      if(r<=activeStop){
                        const progressive=activeStop>=0;
                        return {
                          result:progressive
                            ? (activeStop<=FEE+1e-9 ? "FEE_BE_STOP" : "PROFIT_LOCK_STOP")
                            : "SL",
                          gross:activeStop,
                          exit_px:px,exit_ts:ts,max_favorable_pct:maxFav,
                          active_stop_pct:activeStop,stop_moves:stopMoves,
                          highest_trigger_pct:highestTrigger
                        };
                      }
                    }

                    const gross=directionalReturn(side,entry,lastPx);
                    return {result:"TIME_30M",gross,exit_px:lastPx,exit_ts:lastTs,
                            max_favorable_pct:maxFav,active_stop_pct:activeStop,
                            stop_moves:stopMoves,highest_trigger_pct:highestTrigger};
                  };

                  const perTrade:any[]=[];
                  for(const c of crossings){
                    const start=Number(c.crossing_ts),entry=Number(c.crossing_price);
                    if(!Number.isFinite(start)||!Number.isFinite(entry)||entry<=0) continue;
                    const end=start+MAX_MIN*60*1000;
                    const rows=(snapMap.get(String(c.coin))??[])
                      .filter((x:any)=>Number(x.ts)>=start&&Number(x.ts)<=end);
                    if(!rows.length) continue;

                    const base=replay(String(c.side),entry,rows,null);
                    const vr:any={};
                    for(const v of variants) vr[v.id]=replay(String(c.side),entry,rows,v.steps);

                    perTrade.push({
                      crossing_id:c.id,episode_id:c.episode_id,coin:c.coin,side:c.side,
                      crossing_score:c.crossing_score,entry_price:entry,
                      baseline:{
                        result:base.result,
                        gross_pct:round(base.gross,4),
                        net_pct:round(base.gross-FEE,4),
                        max_favorable_pct:round(base.max_favorable_pct,4)
                      },
                      variants:Object.fromEntries(variants.map(v=>{
                        const x=vr[v.id];
                        return [v.id,{
                          result:x.result,
                          gross_pct:round(x.gross,4),
                          net_pct:round(x.gross-FEE,4),
                          difference_vs_baseline_net_pct:round((x.gross-FEE)-(base.gross-FEE),4),
                          stop_moves:x.stop_moves,
                          highest_trigger_pct:round(x.highest_trigger_pct,4),
                          final_active_stop_pct:round(x.active_stop_pct,4)
                        }];
                      }))
                    });
                  }

                  const summarize=(variantId:string,side:string)=>{
                    const arr=perTrade.filter((t:any)=>side==="ALL"||t.side===side);
                    const base=arr.reduce((s:number,t:any)=>s+Number(t.baseline.net_pct),0);
                    const val=arr.reduce((s:number,t:any)=>s+Number(t.variants[variantId].net_pct),0);
                    const wins=arr.filter((t:any)=>Number(t.variants[variantId].net_pct)>0).length;
                    const losses=arr.filter((t:any)=>Number(t.variants[variantId].net_pct)<0).length;
                    const flat=arr.length-wins-losses;
                    return {
                      trades:arr.length,
                      baseline_net_sum_pct:round(base,4),
                      variant_net_sum_pct:round(val,4),
                      difference_pct:round(val-base,4),
                      avg_variant_net_pct:arr.length?round(val/arr.length,4):null,
                      positive_net:wins,negative_net:losses,flat_net:flat,
                      tp:arr.filter((t:any)=>t.variants[variantId].result==="TP").length,
                      original_sl:arr.filter((t:any)=>t.variants[variantId].result==="SL").length,
                      fee_be_stop:arr.filter((t:any)=>t.variants[variantId].result==="FEE_BE_STOP").length,
                      profit_lock_stop:arr.filter((t:any)=>t.variants[variantId].result==="PROFIT_LOCK_STOP").length,
                      time_30m:arr.filter((t:any)=>t.variants[variantId].result==="TIME_30M").length
                    };
                  };

                  const matrix=variants.map(v=>({
                    id:v.id,name:v.name,steps:v.steps,
                    all:summarize(v.id,"ALL"),
                    long:summarize(v.id,"LONG"),
                    short:summarize(v.id,"SHORT")
                  })).sort((a:any,b:any)=>b.all.variant_net_sum_pct-a.all.variant_net_sum_pct);

                  const baselineAll=perTrade.reduce((s:number,t:any)=>s+Number(t.baseline.net_pct),0);
                  const baselineLong=perTrade.filter((t:any)=>t.side==="LONG")
                    .reduce((s:number,t:any)=>s+Number(t.baseline.net_pct),0);
                  const baselineShort=perTrade.filter((t:any)=>t.side==="SHORT")
                    .reduce((s:number,t:any)=>s+Number(t.baseline.net_pct),0);

                  return json({
                    success:true,
                    worker:"cryptobot",
                    version:VERSION,
                    mode:"PROGRESSIVE_SL_RESEARCH",
                    trading:"REAL_TRADING_DISABLED",
                    side:sideParam,
                    methodology:{
                      horizon_minutes:MAX_MIN,
                      fee_pct_round_trip:FEE,
                      baseline:{
                        long:{tp_pct:0.50,sl_pct:0.15},
                        short:{tp_pct:0.50,sl_pct:0.40}
                      },
                      progressive_rule:"when observed MFE reaches a trigger, raise protected directional gross return to that step's stop",
                      fee_adjusted_be_pct:0.07,
                      limitation:"minute snapshots are not tick data; intraminute trigger/stop ordering can be missed"
                    },
                    performance:{
                      crossing_query:1,snapshot_queries:snapshotQueries,
                      total_d1_queries:1+snapshotQueries,
                      merged_data_windows:merged.length,snapshots_loaded:snapshotsLoaded
                    },
                    baseline:{
                      trades:perTrade.length,
                      all_net_sum_pct:round(baselineAll,4),
                      long_net_sum_pct:round(baselineLong,4),
                      short_net_sum_pct:round(baselineShort,4)
                    },
                    matrix,
                    trades:perTrade
                  });
                }

                if (url.pathname === "/be-extend-analysis") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const sideParam=(url.searchParams.get("side")??"ALL").toUpperCase();
                  if(!["ALL","LONG","SHORT"].includes(sideParam)){
                    return json({success:false,error:"INVALID_SIDE",allowed:["ALL","LONG","SHORT"]},400);
                  }

                  const FEE_PCT=0.07;
                  const q:any=await env.DB.prepare(`
                    SELECT id,episode_id,coin,side,crossing_ts,crossing_datetime,
                           crossing_price,crossing_score,outcome_complete
                    FROM signal_65_crossings
                    WHERE outcome_complete=1
                      AND (?='ALL' OR side=?)
                    ORDER BY crossing_ts ASC
                  `).bind(sideParam,sideParam).all();

                  const crossings:any[]=q?.results??[];
                  const now=Date.now();
                  const cfgFor=(side:string)=>side==="SHORT"
                    ? {tp:0.50,sl:0.40}
                    : {tp:0.50,sl:0.15};

                  const byCoin=new Map<string,{start:number,end:number}[]>();
                  for(const c of crossings){
                    const t=Number(c.crossing_ts);
                    if(!Number.isFinite(t)) continue;
                    const coin=String(c.coin);
                    if(!byCoin.has(coin)) byCoin.set(coin,[]);
                    byCoin.get(coin)!.push({start:t,end:t+60*60*1000});
                  }

                  const merged:{coin:string,start:number,end:number}[]=[];
                  for(const [coin,ws] of byCoin){
                    ws.sort((a,b)=>a.start-b.start);
                    let cur:any=null;
                    for(const w of ws){
                      if(!cur) cur={coin,start:w.start,end:w.end};
                      else if(w.start<=cur.end) cur.end=Math.max(cur.end,w.end);
                      else {merged.push(cur);cur={coin,start:w.start,end:w.end};}
                    }
                    if(cur) merged.push(cur);
                  }

                  const snapMap=new Map<string,any[]>();
                  let snapshotQueries=0,snapshotsLoaded=0;
                  for(const w of merged){
                    const r:any=await env.DB.prepare(`
                      SELECT coin,ts,price
                      FROM market_snapshots
                      WHERE coin=? AND ts>=? AND ts<=?
                      ORDER BY ts ASC
                    `).bind(w.coin,w.start,Math.min(now,w.end)).all();
                    snapshotQueries++;
                    const rows:any[]=r?.results??[];
                    snapshotsLoaded+=rows.length;
                    if(!snapMap.has(w.coin)) snapMap.set(w.coin,[]);
                    snapMap.get(w.coin)!.push(...rows);
                  }
                  for(const rows of snapMap.values())
                    rows.sort((a:any,b:any)=>Number(a.ts)-Number(b.ts));

                  const ret=(side:string,entry:number,px:number)=>
                    side==="SHORT" ? ((entry-px)/entry)*100 : ((px-entry)/entry)*100;

                  const trades:any[]=[];
                  for(const c of crossings){
                    const start=Number(c.crossing_ts), entry=Number(c.crossing_price);
                    if(!Number.isFinite(start)||!Number.isFinite(entry)||entry<=0) continue;
                    const side=String(c.side), cfg=cfgFor(side);
                    const end30=start+30*60*1000, end60=start+60*60*1000;
                    const all=snapMap.get(String(c.coin))??[];
                    const w30=all.filter((x:any)=>Number(x.ts)>=start&&Number(x.ts)<=end30);

                    let barrier:string|null=null, barrierPx:number|null=null, barrierTs:number|null=null;
                    for(const x of w30){
                      const px=Number(x.price); if(!Number.isFinite(px)||px<=0) continue;
                      const r=ret(side,entry,px);
                      if(r>=cfg.tp){barrier="TP";barrierPx=px;barrierTs=Number(x.ts);break;}
                      if(r<=-cfg.sl){barrier="SL";barrierPx=px;barrierTs=Number(x.ts);break;}
                    }

                    if(barrier){
                      const gross=barrier==="TP"?cfg.tp:-cfg.sl;
                      trades.push({
                        crossing_id:c.id,episode_id:c.episode_id,coin:c.coin,side,
                        crossing_score:c.crossing_score,
                        baseline_result:barrier,
                        baseline_gross_pct:round(gross,4),
                        baseline_net_pct:round(gross-FEE_PCT,4),
                        variant_result:barrier,
                        variant_gross_pct:round(gross,4),
                        variant_net_pct:round(gross-FEE_PCT,4),
                        extended:false
                      });
                      continue;
                    }

                    const last30=[...w30].sort((a:any,b:any)=>Number(b.ts)-Number(a.ts))[0]??null;
                    const px30=Number(last30?.price);
                    if(!Number.isFinite(px30)||px30<=0) continue;
                    const gross30=ret(side,entry,px30);
                    const baselineNet=gross30-FEE_PCT;

                    // Not profitable at 30m: variant behaves exactly like baseline.
                    if(gross30<=0){
                      trades.push({
                        crossing_id:c.id,episode_id:c.episode_id,coin:c.coin,side,
                        crossing_score:c.crossing_score,
                        baseline_result:"TIME_30M",
                        baseline_gross_pct:round(gross30,4),
                        baseline_net_pct:round(baselineNet,4),
                        variant_result:"CLOSE_30M_NOT_PROFITABLE",
                        variant_gross_pct:round(gross30,4),
                        variant_net_pct:round(baselineNet,4),
                        extended:false
                      });
                      continue;
                    }

                    // Profitable at 30m: extend. Protection is fee-adjusted BE.
                    // It only makes sense if current gross profit is already above fee threshold.
                    // If profit is positive but <= fee, close now rather than install a stop
                    // beyond the current price.
                    if(gross30<=FEE_PCT){
                      trades.push({
                        crossing_id:c.id,episode_id:c.episode_id,coin:c.coin,side,
                        crossing_score:c.crossing_score,
                        baseline_result:"TIME_30M",
                        baseline_gross_pct:round(gross30,4),
                        baseline_net_pct:round(baselineNet,4),
                        variant_result:"CLOSE_30M_BE_NOT_LOCKABLE",
                        variant_gross_pct:round(gross30,4),
                        variant_net_pct:round(baselineNet,4),
                        extended:false
                      });
                      continue;
                    }

                    const post=all.filter((x:any)=>Number(x.ts)>end30&&Number(x.ts)<=end60);
                    let vResult="PENDING_60M", vGross:number|null=null, vPx:number|null=null, vTs:number|null=null;
                    for(const x of post){
                      const px=Number(x.price); if(!Number.isFinite(px)||px<=0) continue;
                      const r=ret(side,entry,px);
                      if(r>=cfg.tp){
                        vResult="TP_AFTER_30M"; vGross=cfg.tp; vPx=px; vTs=Number(x.ts); break;
                      }
                      if(r<=FEE_PCT){
                        vResult="FEE_ADJUSTED_BE"; vGross=FEE_PCT; vPx=px; vTs=Number(x.ts); break;
                      }
                    }

                    if(vGross===null && now>=end60){
                      const last60=[...post].sort((a:any,b:any)=>Number(b.ts)-Number(a.ts))[0]??last30;
                      const px60=Number(last60?.price);
                      if(Number.isFinite(px60)&&px60>0){
                        vResult="TIME_60M";
                        vGross=ret(side,entry,px60);
                        vPx=px60;
                        vTs=Number(last60?.ts);
                      }
                    }

                    trades.push({
                      crossing_id:c.id,episode_id:c.episode_id,coin:c.coin,side,
                      crossing_score:c.crossing_score,
                      baseline_result:"TIME_30M",
                      baseline_gross_pct:round(gross30,4),
                      baseline_net_pct:round(baselineNet,4),
                      variant_result:vResult,
                      variant_gross_pct:vGross===null?null:round(vGross,4),
                      variant_net_pct:vGross===null?null:round(vGross-FEE_PCT,4),
                      extended:true,
                      gross_at_30m_pct:round(gross30,4),
                      fee_adjusted_be_gross_pct:FEE_PCT,
                      minutes_after_30m_to_exit:vTs===null?null:round((vTs-end30)/60000,2),
                      variant_exit_price:vPx
                    });
                  }

                  const resolved=trades.filter((x:any)=>Number.isFinite(Number(x.variant_net_pct)));
                  const baseNet=resolved.reduce((s:number,x:any)=>s+Number(x.baseline_net_pct),0);
                  const variantNet=resolved.reduce((s:number,x:any)=>s+Number(x.variant_net_pct),0);
                  const extended=trades.filter((x:any)=>x.extended);

                  const summarize=(arr:any[])=>{
                    const r=arr.filter((x:any)=>Number.isFinite(Number(x.variant_net_pct)));
                    const b=r.reduce((s:number,x:any)=>s+Number(x.baseline_net_pct),0);
                    const v=r.reduce((s:number,x:any)=>s+Number(x.variant_net_pct),0);
                    return {
                      trades:r.length,
                      extended:r.filter((x:any)=>x.extended).length,
                      baseline_net_sum_pct:round(b,4),
                      be_extend_net_sum_pct:round(v,4),
                      difference_pct:round(v-b,4),
                      tp_after_30m:r.filter((x:any)=>x.variant_result==="TP_AFTER_30M").length,
                      fee_adjusted_be:r.filter((x:any)=>x.variant_result==="FEE_ADJUSTED_BE").length,
                      time_60m:r.filter((x:any)=>x.variant_result==="TIME_60M").length
                    };
                  };

                  return json({
                    success:true,
                    worker:"cryptobot",
                    version:VERSION,
                    mode:"BASELINE_30M_VS_BE_EXTEND_60M_RESEARCH",
                    trading:"REAL_TRADING_DISABLED",
                    side:sideParam,
                    methodology:{
                      first_30m:{long:{tp_pct:0.50,sl_pct:0.15},short:{tp_pct:0.50,sl_pct:0.40}},
                      baseline:"close unresolved trade at 30m",
                      variant:"if gross directional return at 30m > 0.07%, extend to 60m; otherwise close at 30m",
                      protection:"fee-adjusted break-even at +0.07% gross directional return",
                      estimated_net_at_be_pct:0,
                      max_hold_minutes:60,
                      fee_pct_per_round_trip:FEE_PCT,
                      note:"research only; slippage/funding not modeled; minute snapshots can miss intraminute ordering"
                    },
                    performance:{
                      crossing_query:1,snapshot_queries:snapshotQueries,
                      total_d1_queries:1+snapshotQueries,
                      merged_data_windows:merged.length,snapshots_loaded:snapshotsLoaded
                    },
                    summary:{
                      resolved_trades:resolved.length,
                      extended_trades:extended.length,
                      baseline_net_sum_pct:round(baseNet,4),
                      be_extend_net_sum_pct:round(variantNet,4),
                      improvement_pct:round(variantNet-baseNet,4),
                      tp_after_30m:resolved.filter((x:any)=>x.variant_result==="TP_AFTER_30M").length,
                      fee_adjusted_be:resolved.filter((x:any)=>x.variant_result==="FEE_ADJUSTED_BE").length,
                      time_60m:resolved.filter((x:any)=>x.variant_result==="TIME_60M").length,
                      closed_30m_not_profitable:resolved.filter((x:any)=>x.variant_result==="CLOSE_30M_NOT_PROFITABLE").length,
                      closed_30m_be_not_lockable:resolved.filter((x:any)=>x.variant_result==="CLOSE_30M_BE_NOT_LOCKABLE").length
                    },
                    by_side:["LONG","SHORT"].map(s=>({side:s,...summarize(trades.filter((x:any)=>x.side===s))})),
                    trades
                  });
                }

                if (url.pathname === "/time-exit-analysis") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const sideParam=(url.searchParams.get("side")??"ALL").toUpperCase();
                  if(!["ALL","LONG","SHORT"].includes(sideParam)){
                    return json({success:false,error:"INVALID_SIDE",allowed:["ALL","LONG","SHORT"]},400);
                  }

                  const q:any=await env.DB.prepare(`
                    SELECT id,episode_id,coin,side,crossing_ts,crossing_datetime,
                           crossing_price,crossing_score,outcome_complete
                    FROM signal_65_crossings
                    WHERE outcome_complete=1
                      AND (?='ALL' OR side=?)
                    ORDER BY crossing_ts ASC
                  `).bind(sideParam,sideParam).all();

                  const crossings:any[]=q?.results??[];
                  const now=Date.now();

                  const configFor=(side:string)=> side==="SHORT"
                    ? {tp:0.50,sl:0.40}
                    : {tp:0.50,sl:0.15};

                  // Load only real crossing +60m windows, merged per coin.
                  const byCoin=new Map<string,{start:number,end:number}[]>();
                  for(const c of crossings){
                    const t=Number(c.crossing_ts);
                    if(!Number.isFinite(t)) continue;
                    const coin=String(c.coin);
                    if(!byCoin.has(coin)) byCoin.set(coin,[]);
                    byCoin.get(coin)!.push({start:t,end:t+60*60*1000});
                  }

                  const mergedWindows:{coin:string,start:number,end:number}[]=[];
                  for(const [coin,windows] of byCoin){
                    windows.sort((a,b)=>a.start-b.start);
                    let cur:any=null;
                    for(const w of windows){
                      if(!cur) cur={coin,start:w.start,end:w.end};
                      else if(w.start<=cur.end) cur.end=Math.max(cur.end,w.end);
                      else { mergedWindows.push(cur); cur={coin,start:w.start,end:w.end}; }
                    }
                    if(cur) mergedWindows.push(cur);
                  }

                  const snapshotsByCoin=new Map<string,any[]>();
                  let snapshotQueries=0,snapshotsLoaded=0;
                  for(const w of mergedWindows){
                    const r:any=await env.DB.prepare(`
                      SELECT coin,ts,price
                      FROM market_snapshots
                      WHERE coin=? AND ts>=? AND ts<=?
                      ORDER BY ts ASC
                    `).bind(w.coin,w.start,Math.min(now,w.end)).all();
                    snapshotQueries++;
                    const rows:any[]=r?.results??[];
                    snapshotsLoaded+=rows.length;
                    if(!snapshotsByCoin.has(w.coin)) snapshotsByCoin.set(w.coin,[]);
                    snapshotsByCoin.get(w.coin)!.push(...rows);
                  }
                  for(const rows of snapshotsByCoin.values())
                    rows.sort((a:any,b:any)=>Number(a.ts)-Number(b.ts));

                  const directionalReturn=(side:string,entry:number,px:number)=>
                    side==="SHORT"
                      ? ((entry-px)/entry)*100
                      : ((px-entry)/entry)*100;

                  const details:any[]=[];
                  for(const c of crossings){
                    const start=Number(c.crossing_ts);
                    const entry=Number(c.crossing_price);
                    if(!Number.isFinite(start)||!Number.isFinite(entry)||entry<=0) continue;

                    const cfg=configFor(String(c.side));
                    const end30=start+30*60*1000;
                    const end60=start+60*60*1000;
                    const all=snapshotsByCoin.get(String(c.coin))??[];
                    const first30=all.filter((x:any)=>Number(x.ts)>=start&&Number(x.ts)<=end30);

                    let firstBarrier:string|null=null;
                    let firstBarrierTs:number|null=null;
                    for(const x of first30){
                      const px=Number(x.price);
                      if(!Number.isFinite(px)||px<=0) continue;
                      const r=directionalReturn(String(c.side),entry,px);
                      if(r>=cfg.tp){ firstBarrier="TP"; firstBarrierTs=Number(x.ts); break; }
                      if(r<=-cfg.sl){ firstBarrier="SL"; firstBarrierTs=Number(x.ts); break; }
                    }

                    // This endpoint is specifically about trades that would really TIME out.
                    if(firstBarrier) continue;

                    const post=all.filter((x:any)=>Number(x.ts)>end30&&Number(x.ts)<=end60);
                    let postOutcome="PENDING_POST_30M";
                    let postBarrierTs:number|null=null;
                    let postBarrierPrice:number|null=null;
                    let postMfe:number|null=null;
                    let postMae:number|null=null;

                    for(const x of post){
                      const px=Number(x.price);
                      if(!Number.isFinite(px)||px<=0) continue;
                      const r=directionalReturn(String(c.side),entry,px);
                      postMfe=postMfe===null?r:Math.max(postMfe,r);
                      postMae=postMae===null?r:Math.min(postMae,r);

                      if(postBarrierTs===null){
                        if(r>=cfg.tp){
                          postOutcome="TIME_THEN_TP";
                          postBarrierTs=Number(x.ts);
                          postBarrierPrice=px;
                        }else if(r<=-cfg.sl){
                          postOutcome="TIME_THEN_SL";
                          postBarrierTs=Number(x.ts);
                          postBarrierPrice=px;
                        }
                      }
                    }

                    // Only call it NEITHER when the full extra 30m observation window exists.
                    if(postBarrierTs===null && now>=end60){
                      postOutcome="TIME_THEN_NEITHER";
                    }

                    const lastBeforeOrAt30=[...first30]
                      .filter((x:any)=>Number(x.ts)<=end30)
                      .sort((a:any,b:any)=>Number(b.ts)-Number(a.ts))[0]??null;
                    const timeExitPrice=Number(lastBeforeOrAt30?.price);
                    const timeExitGross=Number.isFinite(timeExitPrice)&&timeExitPrice>0
                      ? directionalReturn(String(c.side),entry,timeExitPrice)
                      : null;

                    details.push({
                      crossing_id:c.id,
                      episode_id:c.episode_id,
                      coin:c.coin,
                      side:c.side,
                      crossing_datetime:c.crossing_datetime,
                      crossing_score:c.crossing_score,
                      entry_price:entry,
                      configured_tp_pct:cfg.tp,
                      configured_sl_pct:cfg.sl,
                      real_result:"TIME_30M",
                      time_exit_price:Number.isFinite(timeExitPrice)?timeExitPrice:null,
                      time_exit_gross_pct:timeExitGross===null?null:round(timeExitGross,4),
                      post_exit_result:postOutcome,
                      minutes_after_exit_to_barrier:postBarrierTs===null
                        ? null
                        : round((postBarrierTs-end30)/60000,2),
                      post_barrier_price:postBarrierPrice,
                      post_exit_mfe_pct:postMfe===null?null:round(postMfe,4),
                      post_exit_mae_pct:postMae===null?null:round(postMae,4),
                      observation_complete:now>=end60
                    });
                  }

                  const count=(name:string)=>details.filter((x:any)=>x.post_exit_result===name).length;
                  const completedPost=details.filter((x:any)=>x.observation_complete);
                  const avgMinutes=(name:string)=>{
                    const a=details
                      .filter((x:any)=>x.post_exit_result===name)
                      .map((x:any)=>Number(x.minutes_after_exit_to_barrier))
                      .filter((v:number)=>Number.isFinite(v));
                    return a.length?round(a.reduce((s:number,v:number)=>s+v,0)/a.length,2):null;
                  };

                  const bySide=["LONG","SHORT"].map(side=>{
                    const a=details.filter((x:any)=>x.side===side);
                    return {
                      side,
                      time_exits:a.length,
                      time_then_tp:a.filter((x:any)=>x.post_exit_result==="TIME_THEN_TP").length,
                      time_then_sl:a.filter((x:any)=>x.post_exit_result==="TIME_THEN_SL").length,
                      time_then_neither:a.filter((x:any)=>x.post_exit_result==="TIME_THEN_NEITHER").length,
                      pending_post_30m:a.filter((x:any)=>x.post_exit_result==="PENDING_POST_30M").length
                    };
                  }).filter((x:any)=>x.time_exits>0);

                  return json({
                    success:true,
                    worker:"cryptobot",
                    version:VERSION,
                    mode:"TIME_EXIT_POST_30M_RESEARCH",
                    trading:"REAL_TRADING_DISABLED",
                    side:sideParam,
                    methodology:{
                      real_result_preserved:"TIME_30M",
                      first_window_minutes:30,
                      post_exit_observation_minutes:30,
                      total_window_minutes:60,
                      levels:"original entry-based TP/SL; never rebased at TIME exit",
                      long:{tp_pct:0.50,sl_pct:0.15},
                      short:{tp_pct:0.50,sl_pct:0.40},
                      labels:["TIME_THEN_TP","TIME_THEN_SL","TIME_THEN_NEITHER","PENDING_POST_30M"],
                      ordering:"first sampled post-exit barrier wins",
                      limitation:"minute market_snapshots can miss intraminute touches; research only"
                    },
                    performance:{
                      crossing_query:1,
                      snapshot_queries:snapshotQueries,
                      total_d1_queries:1+snapshotQueries,
                      merged_data_windows:mergedWindows.length,
                      snapshots_loaded:snapshotsLoaded,
                      calculation:"IN_MEMORY"
                    },
                    summary:{
                      crossings_checked:crossings.length,
                      time_exits:details.length,
                      completed_post_exit_windows:completedPost.length,
                      time_then_tp:count("TIME_THEN_TP"),
                      time_then_sl:count("TIME_THEN_SL"),
                      time_then_neither:count("TIME_THEN_NEITHER"),
                      pending_post_30m:count("PENDING_POST_30M"),
                      avg_minutes_after_exit_to_tp:avgMinutes("TIME_THEN_TP"),
                      avg_minutes_after_exit_to_sl:avgMinutes("TIME_THEN_SL")
                    },
                    by_side:bySide,
                    time_trades:details
                  });
                }

                if (url.pathname === "/crossing-65-analytics") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await ensurePaperTables(env);

                  const totals:any=await env.DB.prepare(`SELECT COUNT(*) crossings,SUM(outcome_complete) completed_30m,AVG(return_1m_pct) avg_1m_pct,AVG(return_5m_pct) avg_5m_pct,AVG(return_15m_pct) avg_15m_pct,AVG(return_30m_pct) avg_30m_pct,AVG(mfe_pct) avg_mfe_pct,AVG(mae_pct) avg_mae_pct,SUM(CASE WHEN first_barrier='TP' THEN 1 ELSE 0 END) tp_first,SUM(CASE WHEN first_barrier='SL' THEN 1 ELSE 0 END) sl_first FROM signal_65_crossings`).first();

                  const byCoinSide:any=await env.DB.prepare(`SELECT coin,side,COUNT(*) crossings,SUM(outcome_complete) completed_30m,AVG(crossing_score) avg_crossing_score,AVG(return_1m_pct) avg_1m_pct,AVG(return_5m_pct) avg_5m_pct,AVG(return_15m_pct) avg_15m_pct,AVG(return_30m_pct) avg_30m_pct,AVG(mfe_pct) avg_mfe_pct,AVG(mae_pct) avg_mae_pct,SUM(CASE WHEN first_barrier='TP' THEN 1 ELSE 0 END) tp_first,SUM(CASE WHEN first_barrier='SL' THEN 1 ELSE 0 END) sl_first FROM signal_65_crossings GROUP BY coin,side ORDER BY coin,side`).all();

                  // V1.8.1: richer research analytics. No signal/trading logic is changed.
                  const raw:any=await env.DB.prepare(`
                    SELECT id,coin,side,crossing_score,return_1m_pct,return_5m_pct,
                           return_15m_pct,return_30m_pct,mfe_pct,mae_pct,
                           first_barrier,outcome_complete
                    FROM signal_65_crossings
                    ORDER BY crossing_ts ASC
                  `).all();
                  const rows:any[] = raw?.results ?? [];

                  const nums=(items:any[], field:string):number[] =>
                    items.map((r:any)=>Number(r?.[field])).filter((v:number)=>Number.isFinite(v));

                  const median=(values:number[]):number|null => {
                    if (!values.length) return null;
                    const a=[...values].sort((x,y)=>x-y);
                    const m=Math.floor(a.length/2);
                    return round(a.length%2 ? a[m] : (a[m-1]+a[m])/2,4);
                  };

                  const avg=(values:number[]):number|null =>
                    values.length ? round(values.reduce((s,v)=>s+v,0)/values.length,4) : null;

                  const bucket65=(score:number):string => {
                    if (score >= 80) return "80+";
                    if (score >= 75) return "75-79";
                    if (score >= 70) return "70-74";
                    return "65-69";
                  };

                  const completed=rows.filter((r:any)=>Number(r.outcome_complete)===1 && Number.isFinite(Number(r.return_30m_pct)));
                  const feePct=PAPER_FEE_RATE_PER_SIDE*2*100;

                  const strategyFor=(items:any[]) => {
                    const done=items.filter((r:any)=>Number(r.outcome_complete)===1 && Number.isFinite(Number(r.return_30m_pct)));
                    let tp=0,sl=0,timeExit=0;
                    const grossReturns:number[]=[];
                    const netReturns:number[]=[];
                    for (const r of done) {
                      let gross:number;
                      if (r.first_barrier==="TP") { gross=PAPER_TP_PCT; tp++; }
                      else if (r.first_barrier==="SL") { gross=-PAPER_SL_PCT; sl++; }
                      else { gross=Number(r.return_30m_pct); timeExit++; }
                      grossReturns.push(gross);
                      netReturns.push(gross-feePct);
                    }
                    const totalNet=netReturns.reduce((s,v)=>s+v,0);
                    return {
                      completed: done.length,
                      tp_first: tp,
                      sl_first: sl,
                      time_exit_30m: timeExit,
                      fee_pct_per_trade: round(feePct,4),
                      gross_return_sum_pct: round(grossReturns.reduce((s,v)=>s+v,0),4),
                      net_return_sum_pct: round(totalNet,4),
                      avg_net_return_pct: avg(netReturns),
                      median_net_return_pct: median(netReturns),
                      pnl_usd_at_100_notional_each: round(totalNet,4),
                      profitable_after_fees: totalNet > 0
                    };
                  };

                  const medianReturns={
                    return_1m_pct: median(nums(rows,"return_1m_pct")),
                    return_5m_pct: median(nums(rows,"return_5m_pct")),
                    return_15m_pct: median(nums(rows,"return_15m_pct")),
                    return_30m_pct: median(nums(rows,"return_30m_pct")),
                    mfe_pct: median(nums(rows,"mfe_pct")),
                    mae_pct: median(nums(rows,"mae_pct"))
                  };

                  const sides=["LONG","SHORT"].map(side=>{
                    const x=rows.filter((r:any)=>r.side===side);
                    return {
                      side,
                      crossings:x.length,
                      completed_30m:x.filter((r:any)=>Number(r.outcome_complete)===1).length,
                      avg_crossing_score:avg(nums(x,"crossing_score")),
                      avg_1m_pct:avg(nums(x,"return_1m_pct")),
                      avg_5m_pct:avg(nums(x,"return_5m_pct")),
                      avg_15m_pct:avg(nums(x,"return_15m_pct")),
                      avg_30m_pct:avg(nums(x,"return_30m_pct")),
                      median_30m_pct:median(nums(x,"return_30m_pct")),
                      avg_mfe_pct:avg(nums(x,"mfe_pct")),
                      avg_mae_pct:avg(nums(x,"mae_pct")),
                      strategy:strategyFor(x)
                    };
                  }).filter(x=>x.crossings>0);

                  const bucketNames=["65-69","70-74","75-79","80+"];
                  const byScoreBucket=bucketNames.map(bucket=>{
                    const x=rows.filter((r:any)=>bucket65(Number(r.crossing_score))===bucket);
                    return {
                      score_bucket:bucket,
                      crossings:x.length,
                      completed_30m:x.filter((r:any)=>Number(r.outcome_complete)===1).length,
                      avg_crossing_score:avg(nums(x,"crossing_score")),
                      avg_1m_pct:avg(nums(x,"return_1m_pct")),
                      avg_5m_pct:avg(nums(x,"return_5m_pct")),
                      avg_15m_pct:avg(nums(x,"return_15m_pct")),
                      avg_30m_pct:avg(nums(x,"return_30m_pct")),
                      median_30m_pct:median(nums(x,"return_30m_pct")),
                      avg_mfe_pct:avg(nums(x,"mfe_pct")),
                      avg_mae_pct:avg(nums(x,"mae_pct")),
                      strategy:strategyFor(x)
                    };
                  }).filter(x=>x.crossings>0);

                  return json({
                    success:true,
                    worker:"cryptobot",
                    version:VERSION,
                    mode:"65_CROSSING_ANALYTICS_V2",
                    trading:"REAL_TRADING_DISABLED",
                    methodology:{
                      trigger:"first observed FINAL_SCORE_ABS >= 65 inside each active episode",
                      dedup:"one crossing per episode",
                      horizons_minutes:[1,5,15,30],
                      tp_pct:PAPER_TP_PCT,
                      sl_pct:PAPER_SL_PCT,
                      fee_rate_per_side:PAPER_FEE_RATE_PER_SIDE,
                      round_trip_fee_pct:round(feePct,4),
                      strategy_exit:"TP first => +TP%; SL first => -SL%; otherwise directional 30m return; then subtract round-trip fee",
                      barrier_method:"minute snapshot approximation; not tick-level ordering",
                      historical_note:"Collection starts with V1.7; old episodes are not assigned fabricated crossing timestamps."
                    },
                    totals,
                    median_returns:medianReturns,
                    strategy_simulation:strategyFor(rows),
                    by_side:sides,
                    by_score_bucket:byScoreBucket,
                    by_coin_side:byCoinSide?.results??[]
                  });
                }

                if (url.pathname === "/episodes") {
                  if (!env.DB) {
                    return json(
                      { success: false, error: "D1_NOT_BOUND" },
                      503
                    );
                  }

                  await ensurePaperTables(env);

                  const limit = Math.max(
                    1,
                    Math.min(
                      Number(url.searchParams.get("limit") ?? 50),
                      500
                    )
                  );

                  const result: any = await env.DB.prepare(`
                    SELECT *
                    FROM signal_episodes
                    ORDER BY start_ts DESC
                    LIMIT ?
                  `).bind(limit).all();

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "OUTCOME_RESEARCH",
                    total: result?.results?.length ?? 0,
                    episodes: result?.results ?? [],
                  });
                }

                if (url.pathname === "/episode-analytics") {
                  if (!env.DB) {
                    return json(
                      { success: false, error: "D1_NOT_BOUND" },
                      503
                    );
                  }

                  await ensurePaperTables(env);

                  const byBucket: any = await env.DB.prepare(`
                    SELECT
                      start_bucket AS score_bucket,
                      side,
                      COUNT(*) AS episodes,
                      SUM(outcome_complete) AS completed_30m,
                      AVG(signal_lifetime_minutes) AS avg_signal_lifetime_minutes,
                      AVG(lifetime_return_pct) AS avg_lifetime_return_pct,
                      AVG(lifetime_mfe_pct) AS avg_lifetime_mfe_pct,
                      AVG(lifetime_mae_pct) AS avg_lifetime_mae_pct,
                      SUM(CASE WHEN lifetime_first_barrier='TP' THEN 1 ELSE 0 END) AS lifetime_tp_first,
                      SUM(CASE WHEN lifetime_first_barrier='SL' THEN 1 ELSE 0 END) AS lifetime_sl_first,
                      AVG(return_1m_pct) AS avg_1m_pct,
                      AVG(return_5m_pct) AS avg_5m_pct,
                      AVG(return_15m_pct) AS avg_15m_pct,
                      AVG(return_30m_pct) AS avg_30m_pct,
                      AVG(mfe_pct) AS avg_mfe_pct,
                      AVG(mae_pct) AS avg_mae_pct,
                      SUM(CASE WHEN first_barrier='TP' THEN 1 ELSE 0 END) AS tp_first,
                      SUM(CASE WHEN first_barrier='SL' THEN 1 ELSE 0 END) AS sl_first,
                      AVG(peak_score) AS avg_peak_score
                    FROM signal_episodes
                    GROUP BY start_bucket, side
                    ORDER BY
                      CASE start_bucket
                        WHEN '80+' THEN 1
                        WHEN '75-79' THEN 2
                        WHEN '70-74' THEN 3
                        WHEN '65-69' THEN 4
                        WHEN '60-64' THEN 5
                        WHEN '55-59' THEN 6
                        WHEN '50-54' THEN 7
                        ELSE 8
                      END,
                      side
                  `).all();

                  const byCoin: any = await env.DB.prepare(`
                    SELECT
                      coin,
                      side,
                      COUNT(*) AS episodes,
                      SUM(outcome_complete) AS completed_30m,
                      AVG(signal_lifetime_minutes) AS avg_signal_lifetime_minutes,
                      AVG(lifetime_return_pct) AS avg_lifetime_return_pct,
                      AVG(lifetime_mfe_pct) AS avg_lifetime_mfe_pct,
                      AVG(lifetime_mae_pct) AS avg_lifetime_mae_pct,
                      SUM(CASE WHEN lifetime_first_barrier='TP' THEN 1 ELSE 0 END) AS lifetime_tp_first,
                      SUM(CASE WHEN lifetime_first_barrier='SL' THEN 1 ELSE 0 END) AS lifetime_sl_first,
                      AVG(return_5m_pct) AS avg_5m_pct,
                      AVG(return_15m_pct) AS avg_15m_pct,
                      AVG(return_30m_pct) AS avg_30m_pct,
                      AVG(mfe_pct) AS avg_mfe_pct,
                      AVG(mae_pct) AS avg_mae_pct,
                      SUM(CASE WHEN first_barrier='TP' THEN 1 ELSE 0 END) AS tp_first,
                      SUM(CASE WHEN first_barrier='SL' THEN 1 ELSE 0 END) AS sl_first
                    FROM signal_episodes
                    GROUP BY coin, side
                    ORDER BY coin, side
                  `).all();

                  const totals: any = await env.DB.prepare(`
                    SELECT
                      COUNT(*) AS total_episodes,
                      SUM(CASE WHEN status='ACTIVE' THEN 1 ELSE 0 END) AS active,
                      SUM(CASE WHEN status='CLOSED' THEN 1 ELSE 0 END) AS closed,
                      SUM(outcome_complete) AS completed_30m,
                      SUM(CASE WHEN qualifies_entry=1 THEN 1 ELSE 0 END) AS reached_65,
                      SUM(CASE WHEN lifetime_return_pct IS NOT NULL THEN 1 ELSE 0 END) AS lifetime_measured,
                      SUM(CASE WHEN lifetime_first_barrier='TP' THEN 1 ELSE 0 END) AS lifetime_tp_first,
                      SUM(CASE WHEN lifetime_first_barrier='SL' THEN 1 ELSE 0 END) AS lifetime_sl_first,
                      SUM(CASE WHEN first_barrier='TP' THEN 1 ELSE 0 END) AS tp_first,
                      SUM(CASE WHEN first_barrier='SL' THEN 1 ELSE 0 END) AS sl_first
                    FROM signal_episodes
                  `).first();

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "OUTCOME_RESEARCH",
                    trading: "REAL_TRADING_DISABLED",
                    methodology: {
                      episode_start: "FINAL_SCORE_ABS >= 50",
                      dedup:
                        "same coin + same direction remains one episode",
                      episode_end:
                        "score below 50, direction flip, or 30 minutes",
                      signal_lifetime_outcome:
                        "entry -> episode end; measures only while FINAL_SCORE_ABS stays >=50 in same direction",
                      fixed_horizon_outcome:
                        "entry -> 1/5/15/30m regardless of whether the episode has already closed",
                      horizons_minutes: [1, 5, 15, 30],
                      tp_pct: PAPER_TP_PCT,
                      sl_pct: PAPER_SL_PCT,
                      barrier_method:
                        "minute snapshot approximation; not tick-level ordering",
                    },
                    totals,
                    by_score_bucket: byBucket?.results ?? [],
                    by_coin_side: byCoin?.results ?? [],
                  });
                }

                // V1.5.2 PAPER ANALYTICS
                if (url.pathname === "/paper-analytics") {
                  if (!env.DB) {
                    return json(
                      { success: false, error: "D1_NOT_BOUND" },
                      503
                    );
                  }

                  await ensurePaperTables(env);

                  const buckets = await env.DB.prepare(`
                    SELECT
                      CASE
                        WHEN entry_score >= 80 THEN '80+'
                        WHEN entry_score >= 75 THEN '75-79'
                        WHEN entry_score >= 70 THEN '70-74'
                        WHEN entry_score >= 65 THEN '65-69'
                        ELSE '<65'
                      END AS score_bucket,
                      side,
                      COUNT(*) AS trades,
                      SUM(CASE WHEN status='CLOSED' THEN 1 ELSE 0 END) AS closed,
                      SUM(CASE WHEN status='CLOSED' AND net_return_pct > 0 THEN 1 ELSE 0 END) AS wins,
                      AVG(CASE WHEN status='CLOSED' THEN net_return_pct END) AS avg_net_return_pct,
                      SUM(CASE WHEN status='CLOSED' THEN pnl_usd ELSE 0 END) AS pnl_usd,
                      AVG(CASE WHEN status='CLOSED' THEN mfe_pct END) AS avg_mfe_pct,
                      AVG(CASE WHEN status='CLOSED' THEN mae_pct END) AS avg_mae_pct
                    FROM paper_trades
                    GROUP BY score_bucket, side
                    ORDER BY
                      CASE score_bucket
                        WHEN '80+' THEN 1
                        WHEN '75-79' THEN 2
                        WHEN '70-74' THEN 3
                        WHEN '65-69' THEN 4
                        ELSE 5
                      END,
                      side
                  `).all();

                  const coins = await env.DB.prepare(`
                    SELECT
                      coin,
                      side,
                      COUNT(*) AS trades,
                      SUM(CASE WHEN status='CLOSED' THEN 1 ELSE 0 END) AS closed,
                      SUM(CASE WHEN status='CLOSED' AND net_return_pct > 0 THEN 1 ELSE 0 END) AS wins,
                      AVG(CASE WHEN status='CLOSED' THEN net_return_pct END) AS avg_net_return_pct,
                      SUM(CASE WHEN status='CLOSED' THEN pnl_usd ELSE 0 END) AS pnl_usd,
                      AVG(CASE WHEN status='CLOSED' THEN mfe_pct END) AS avg_mfe_pct,
                      AVG(CASE WHEN status='CLOSED' THEN mae_pct END) AS avg_mae_pct
                    FROM paper_trades
                    GROUP BY coin, side
                    ORDER BY coin, side
                  `).all();

                  const exits = await env.DB.prepare(`
                    SELECT
                      exit_reason,
                      COUNT(*) AS trades,
                      AVG(net_return_pct) AS avg_net_return_pct,
                      SUM(pnl_usd) AS pnl_usd
                    FROM paper_trades
                    WHERE status='CLOSED'
                    GROUP BY exit_reason
                    ORDER BY trades DESC
                  `).all();

                  const observations = await env.DB.prepare(`
                    SELECT
                      score_bucket,
                      side,
                      COUNT(*) AS observations,
                      SUM(qualifies_entry) AS qualified
                    FROM paper_signal_observations
                    GROUP BY score_bucket, side
                    ORDER BY
                      CASE score_bucket
                        WHEN '80+' THEN 1
                        WHEN '75-79' THEN 2
                        WHEN '70-74' THEN 3
                        WHEN '65-69' THEN 4
                        WHEN '60-64' THEN 5
                        WHEN '55-59' THEN 6
                        WHEN '50-54' THEN 7
                        ELSE 8
                      END,
                      side
                  `).all();

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "PAPER_ONLY",
                    trading: "REAL_TRADING_DISABLED",
                    summary: await paperSummary(env),
                    by_score_bucket: buckets?.results ?? [],
                    by_coin_side: coins?.results ?? [],
                    by_exit_reason: exits?.results ?? [],
                    shadow_observations_50_plus:
                      observations?.results ?? [],
                    note:
                      "50-64 observations are research samples only and do not change the paper-entry threshold.",
                  });
                }

                if (url.pathname === "/paper-observations") {
                  if (!env.DB) {
                    return json(
                      { success: false, error: "D1_NOT_BOUND" },
                      503
                    );
                  }

                  await ensurePaperTables(env);

                  const limit = Math.max(
                    1,
                    Math.min(
                      Number(url.searchParams.get("limit") ?? 100),
                      500
                    )
                  );

                  const result = await env.DB.prepare(`
                    SELECT *
                    FROM paper_signal_observations
                    ORDER BY ts DESC
                    LIMIT ?
                  `).bind(limit).all();

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "RESEARCH_OBSERVATIONS",
                    observation_min_score:
                      PAPER_OBSERVATION_MIN_SCORE,
                    paper_entry_score:
                      PAPER_ENTRY_SCORE,
                    total: result?.results?.length ?? 0,
                    observations: result?.results ?? [],
                  });
                }

                // FINAL SIGNAL -> PAPER ENTRY DIAGNOSTIC
                if (url.pathname === "/paper-candidate") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  try {
                    const finalSignal = await buildFinalSignal(
                      coin,
                      env
                    );

                    const score = Math.abs(
                      Number(finalSignal.final?.signed_score ?? 0)
                    );

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      mode: "PAPER_ONLY",
                      trading: "REAL_TRADING_DISABLED",
                      coin,
                      price: finalSignal.price,
                      market: finalSignal.market,
                      news_x: finalSignal.news_x,
                      final: finalSignal.final,
                      paper_entry_check: {
                        qualifies:
                          score >= PAPER_ENTRY_SCORE &&
                          score >= PAPER_MIN_SCORE_GAP,
                        side:
                          Number(finalSignal.final?.signed_score ?? 0) >= 0
                            ? "LONG"
                            : "SHORT",
                        score: round(score),
                        required_score: PAPER_ENTRY_SCORE,
                        required_gap: PAPER_MIN_SCORE_GAP,
                        note:
                          "Diagnostic only. This HTTP endpoint never opens a paper trade.",
                      },
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "PAPER_CANDIDATE_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }

                // PAPER TRADING — READ ONLY REPORTING
                if (url.pathname === "/paper-trades") {
                  if (!env.DB) {
                    return json(
                      {
                        success: false,
                        error: "D1_NOT_BOUND",
                        required_binding: "DB",
                      },
                      503
                    );
                  }

                  await ensurePaperTables(env);

                  const status = (
                    url.searchParams.get("status") ?? "ALL"
                  ).toUpperCase();

                  const coin = (
                    url.searchParams.get("coin") ?? ""
                  ).toUpperCase();

                  const limit = Math.max(
                    1,
                    Math.min(
                      Number(url.searchParams.get("limit") ?? 50),
                      200
                    )
                  );

                  let sql = `
                    SELECT *
                    FROM paper_trades
                    WHERE 1 = 1
                  `;
                  const binds: any[] = [];

                  if (status === "OPEN" || status === "CLOSED") {
                    sql += ` AND status = ?`;
                    binds.push(status);
                  }

                  if (coin && validCoin(coin)) {
                    sql += ` AND coin = ?`;
                    binds.push(coin);
                  }

                  sql += ` ORDER BY entry_ts DESC LIMIT ?`;
                  binds.push(limit);

                  const result = await env.DB.prepare(sql)
                    .bind(...binds)
                    .all();

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "PAPER_ONLY",
                    filters: {
                      status,
                      coin: coin || null,
                      limit,
                    },
                    total: result?.results?.length ?? 0,
                    trades: result?.results ?? [],
                  });
                }

                if (url.pathname === "/paper-summary") {
                  if (!env.DB) {
                    return json(
                      {
                        success: false,
                        error: "D1_NOT_BOUND",
                        required_binding: "DB",
                      },
                      503
                    );
                  }

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "PAPER_ONLY",
                    summary: await paperSummary(env),
                  });
                }

                if (url.pathname === "/paper-status") {
                  if (!env.DB) {
                    return json(
                      {
                        success: false,
                        error: "D1_NOT_BOUND",
                        required_binding: "DB",
                      },
                      503
                    );
                  }

                  await ensurePaperTables(env);

                  const open = await env.DB.prepare(`
                    SELECT *
                    FROM paper_trades
                    WHERE status = 'OPEN'
                    ORDER BY entry_ts DESC
                  `).all();

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "PAPER_ONLY",
                    trading: "REAL_TRADING_DISABLED",
                    open_trades: open?.results ?? [],
                    summary: await paperSummary(env),
                  });
                }

                // SNAPSHOT HISTORY
                if (url.pathname === "/history") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  const minutes = Math.max(
                    1,
                    Math.min(
                      Number(url.searchParams.get("minutes") ?? 20),
                      1440
                    )
                  );

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  if (!env.DB) {
                    return json(
                      {
                        success: false,
                        error: "D1_NOT_BOUND",
                        required_binding: "DB",
                      },
                      503
                    );
                  }

                  const rows = await getRecentSnapshots(
                    env,
                    coin,
                    minutes,
                    500
                  );

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    coin,
                    minutes,
                    total: rows.length,
                    snapshots: rows,
                  });
                }

                // CURRENT HISTORY / ΔOI DIAGNOSTIC
                if (url.pathname === "/snapshot-status") {
                  const coin = (
                    url.searchParams.get("coin") ?? "BTC"
                  ).toUpperCase();

                  if (!validCoin(coin)) {
                    return json(
                      {
                        success: false,
                        error: "INVALID_COIN",
                        allowed: TRACKED_COINS,
                      },
                      400
                    );
                  }

                  try {
                    const signal = await buildSignal(coin, env);

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      coin,
                      d1_bound: dbReady(env),
                      history: signal.history,
                      derivatives: {
                        open_interest:
                          signal.derivatives.open_interest,
                        open_interest_change:
                          signal.derivatives.open_interest_change,
                        open_interest_change_status:
                          signal.derivatives.open_interest_change_status,
                      },
                      market: signal.market,
                    });
                  } catch (error: any) {
                    return json(
                      {
                        success: false,
                        error: "SNAPSHOT_STATUS_FAILED",
                        message: error?.message ?? String(error),
                      },
                      500
                    );
                  }
                }


                // TELEGRAM TEST — SAFE / NO HYPERLIQUID SIGNING / NO ORDERS
                // Verifies TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID and sends one test message.
                if (url.pathname === "/telegram-test") {
                  const token = String(env.TELEGRAM_BOT_TOKEN ?? "").trim();
                  const chatId = String(env.TELEGRAM_CHAT_ID ?? "").trim();

                  if (!token || !chatId) {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      trading: "REAL_TRADING_DISABLED",
                      telegram: {
                        configured: false,
                        sent: false,
                        token_present: Boolean(token),
                        chat_id_present: Boolean(chatId),
                        reason: "TELEGRAM_SECRETS_NOT_CONFIGURED",
                      },
                      safety: {
                        hyperliquid_signing_performed: false,
                        exchange_endpoint_called: false,
                        order_sent: false,
                      },
                    }, 400);
                  }

                  try {
                    const message = [
                      "🧪 <b>CRYPTOBOT TELEGRAM TEST</b>",
                      "",
                      "✅ Bot connection: OK",
                      "🔒 Live trading: DISABLED",
                      "🤖 Worker: cryptobot",
                      `📦 Version: ${VERSION}`,
                      "",
                      `🕐 ${new Date().toISOString()}`,
                    ].join("\\n");

                    const response = await fetch(
                      `https://api.telegram.org/bot${token}/sendMessage`,
                      {
                        method: "POST",
                        headers: { "content-type": "application/json" },
                        body: JSON.stringify({
                          chat_id: chatId,
                          text: message,
                          parse_mode: "HTML",
                          disable_web_page_preview: true,
                        }),
                      }
                    );

                    const raw = await response.text();
                    let telegramResponse: any = null;
                    try {
                      telegramResponse = raw ? JSON.parse(raw) : null;
                    } catch {}

                    const sent = response.ok && telegramResponse?.ok === true;

                    return json({
                      success: sent,
                      worker: "cryptobot",
                      version: VERSION,
                      trading: "REAL_TRADING_DISABLED",
                      telegram: {
                        configured: true,
                        sent,
                        http_status: response.status,
                        reason: sent ? null : "TELEGRAM_SEND_FAILED",
                        // Deliberately expose only harmless Telegram response metadata.
                        message_id: telegramResponse?.result?.message_id ?? null,
                        chat_type: telegramResponse?.result?.chat?.type ?? null,
                      },
                      safety: {
                        hyperliquid_signing_performed: false,
                        exchange_endpoint_called: false,
                        order_sent: false,
                        telegram_token_exposed: false,
                      },
                    }, sent ? 200 : 502);
                  } catch (error: any) {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      trading: "REAL_TRADING_DISABLED",
                      telegram: {
                        configured: true,
                        sent: false,
                        reason: "TELEGRAM_TRANSPORT_ERROR",
                        message: error?.message ?? String(error),
                      },
                      safety: {
                        hyperliquid_signing_performed: false,
                        exchange_endpoint_called: false,
                        order_sent: false,
                        telegram_token_exposed: false,
                      },
                    }, 500);
                  }
                }



                // ============================================================
                // V2.9.1 PROGRESSIVE WEBSOCKET → EXECUTION LEDGER BRIDGE — DRY RUN
                // No signing, no /exchange, no order modification.
                // Default /start now prefers the latest open execution ledger row
                // and therefore uses the real entry_fill_price when one exists.
                //
                // /progressive-monitor/start
                //   Defaults coin/side to latest >=65 crossing and uses the
                //   first live WS mark as a clean test entry reference.
                // Optional: ?coin=OP&side=LONG&entry=0.13124
                //
                // /progressive-monitor/status
                // /progressive-monitor/stop
                // ============================================================
                if (
                  url.pathname === "/progressive-monitor/start" ||
                  url.pathname === "/progressive-monitor/status" ||
                  url.pathname === "/progressive-monitor/events" ||
                  url.pathname === "/progressive-monitor/shadow-status" ||
                  url.pathname === "/progressive-monitor/stop"
                ) {
                  if (!env.PROGRESSIVE_MONITOR) {
                    return json({
                      success: false,
                      error: "PROGRESSIVE_MONITOR_BINDING_MISSING",
                      required_binding: "PROGRESSIVE_MONITOR",
                      trading: "REAL_TRADING_DISABLED",
                    }, 503);
                  }

                  const stub = env.PROGRESSIVE_MONITOR.getByName("cryptobot-progressive-dry-run-v1");

                  if (url.pathname === "/progressive-monitor/status") {
                    return stub.fetch("https://progressive-monitor/status");
                  }

                  if (url.pathname === "/progressive-monitor/events") {
                    return stub.fetch("https://progressive-monitor/events");
                  }

                  if (url.pathname === "/progressive-monitor/shadow-status") {
                    return stub.fetch("https://progressive-monitor/shadow-status");
                  }

                  if (url.pathname === "/progressive-monitor/stop") {
                    return stub.fetch("https://progressive-monitor/stop", {
                      method: "POST",
                    });
                  }

                  let coin = String(url.searchParams.get("coin") ?? "").trim().toUpperCase();
                  let side = String(url.searchParams.get("side") ?? "").trim().toUpperCase();
                  const entryParam = Number(url.searchParams.get("entry"));
                  const ledgerIdParam = Number(url.searchParams.get("ledger_id"));
                  const manual = url.searchParams.get("manual") === "1";

                  // Default V2.9.1 behavior: bridge to the newest open execution-ledger
                  // row. This is still READ ONLY. It only gives the Durable Object the
                  // exact ledger id + real fill price context to validate WS triggers.
                  if (!manual && !coin && side !== "LONG" && side !== "SHORT" && env.DB) {
                    const body: any = { mode: "LEDGER" };
                    if (Number.isInteger(ledgerIdParam) && ledgerIdParam > 0) {
                      body.ledgerId = ledgerIdParam;
                    }
                    return stub.fetch("https://progressive-monitor/start", {
                      method: "POST",
                      headers: { "content-type": "application/json" },
                      body: JSON.stringify(body),
                    });
                  }

                  // Manual WS test fallback is preserved for diagnostics.
                  if (!coin || (side !== "LONG" && side !== "SHORT")) {
                    if (!env.DB) {
                      return json({
                        success: false,
                        error: "D1_NOT_BOUND_AND_NO_EXPLICIT_COIN_SIDE",
                      }, 503);
                    }

                    const latest: any = await env.DB.prepare(`
                      SELECT coin, side
                      FROM signal_65_crossings
                      ORDER BY crossing_ts DESC
                      LIMIT 1
                    `).first();

                    coin = coin || String(latest?.coin ?? "").trim().toUpperCase();
                    side = (side === "LONG" || side === "SHORT")
                      ? side
                      : String(latest?.side ?? "").trim().toUpperCase();
                  }

                  if (!coin || (side !== "LONG" && side !== "SHORT")) {
                    return json({
                      success: false,
                      error: "NO_VALID_COIN_SIDE_FOR_MONITOR",
                      coin,
                      side,
                    }, 400);
                  }

                  const body: any = { coin, side };
                  if (Number.isFinite(entryParam) && entryParam > 0) {
                    body.entryPrice = entryParam;
                  }

                  return stub.fetch("https://progressive-monitor/start", {
                    method: "POST",
                    headers: { "content-type": "application/json" },
                    body: JSON.stringify(body),
                  });
                }


                // 15M ALIGNMENT — REAL LEDGER, READ ONLY
                if (url.pathname === "/15m-alignment-analysis") {
                  try { return json(await real15mAlignmentAnalysis(env)); }
                  catch(error:any){ return json({success:false,worker:"cryptobot",version:VERSION,error:"15M_ALIGNMENT_ANALYSIS_FAILED",message:error?.message??String(error)},500); }
                }

                // SWING RESEARCH — paper/shadow only; no exchange action
                if (url.pathname === "/swing-research") {
                  try { return json(await swingResearchStatus(env)); }
                  catch(error:any){ return json({success:false,worker:"cryptobot",version:VERSION,error:"SWING_RESEARCH_FAILED",message:error?.message??String(error)},500); }
                }
                if (url.pathname === "/swing-scan") {
                  try { return json(await runSwingResearch(env,url.searchParams.get("force")==="1")); }
                  catch(error:any){ return json({success:false,worker:"cryptobot",version:VERSION,error:"SWING_SCAN_FAILED",message:error?.message??String(error)},500); }
                }

                // INVERSE DIRECTION SHADOW — READ ONLY, NO REAL INVERSE ORDERS
                if (url.pathname === "/inverse-direction-shadow") {
                  try { return json(await inverseDirectionShadow(env,Number(url.searchParams.get("limit")??300))); }
                  catch(error:any){ return json({success:false,worker:"cryptobot",version:VERSION,error:"INVERSE_DIRECTION_SHADOW_FAILED",message:error?.message??String(error)},500); }
                }

                // FAST + SWING PULLBACK / ENTRY RETEST SHADOW — READ ONLY
                if (url.pathname === "/pullback-retest-shadow") {
                  try { return json(await pullbackRetestStatus(env,url.searchParams.get("source")??undefined)); }
                  catch(error:any){ return json({success:false,worker:"cryptobot",version:VERSION,error:"PULLBACK_RETEST_SHADOW_FAILED",message:error?.message??String(error)},500); }
                }

                // RESEARCH TRACKING — keep active/next experiments visible in one place
                if (url.pathname === "/research-tracking") {
                  try { return json(await researchTrackingStatus(env)); }
                  catch(error:any){ return json({success:false,worker:"cryptobot",version:VERSION,error:"RESEARCH_TRACKING_FAILED",message:error?.message??String(error)},500); }
                }

                // INITIAL SL FORWARD SHADOW — READ ONLY
                if (url.pathname === "/live-sl-recovery-analysis") {
                  try {
                    return json(await initialSlForwardShadowReport(env));
                  } catch (error:any) {
                    return json({
                      success:false,worker:"cryptobot",version:VERSION,
                      mode:"INITIAL_SL_FORWARD_SHADOW_30M_PLUS_ENTRY_REPLAY",
                      error:"INITIAL_SL_FORWARD_SHADOW_FAILED",
                      message:error?.message??String(error)
                    },500);
                  }
                }

                // HYPERLIQUID ORDER WIRE AUDIT — READ ONLY
                // Audits open + historical Hyperliquid orders and flags decade-scale
                // price outliers caused by the pre-V2.10.3 integer trailing-zero bug.
                if (url.pathname === "/order-wire-audit") {
                  try {
                    const limit = Math.max(
                      1,
                      Math.min(2000, Number(url.searchParams.get("limit") ?? "500") || 500)
                    );
                    const audit = await getHyperliquidOrderWireAudit(limit);
                    return json({
                      worker: "cryptobot",
                      version: VERSION,
                      ...audit,
                    });
                  } catch (error: any) {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      read_only: true,
                      error: "ORDER_WIRE_AUDIT_FAILED",
                      message: error?.message ?? String(error),
                    }, 500);
                  }
                }


                // PULLBACK + RECONFIRM SHADOW — research only
                if (url.pathname === "/pullback-reconfirm-shadow") {
                  if (!env.DB) return json({success:false,error:"D1_NOT_BOUND"},503);
                  await env.DB.prepare(`
                    CREATE TABLE IF NOT EXISTS pullback_reconfirm_window_shadow (
                      id INTEGER PRIMARY KEY AUTOINCREMENT, crossing_id INTEGER NOT NULL, coin TEXT NOT NULL, side TEXT NOT NULL,
                      crossing_ts INTEGER NOT NULL, crossing_price REAL NOT NULL, crossing_score REAL NOT NULL,
                      pullback_pct REAL NOT NULL, window_end_ts INTEGER NOT NULL, deepest_pullback_pct REAL NOT NULL DEFAULT 0,
                      deepest_pullback_ts INTEGER, deepest_pullback_price REAL, pullback_touched INTEGER NOT NULL DEFAULT 0,
                      pullback_touch_ts INTEGER, pullback_touch_price REAL, score_at_touch REAL, side_at_touch TEXT,
                      reconfirm_ts INTEGER, reconfirm_price REAL, reconfirm_score REAL, reconfirm_side TEXT,
                      recovery_from_extreme_pct REAL, entry_ts INTEGER, entry_price REAL, status TEXT NOT NULL DEFAULT 'WATCHING',
                      first_barrier TEXT, first_barrier_ts INTEGER, exit_ts INTEGER, exit_price REAL, gross_return_pct REAL,
                      return_1m_pct REAL, return_5m_pct REAL, return_15m_pct REAL, return_30m_pct REAL, return_60m_pct REAL,
                      mfe_pct REAL, mae_pct REAL, created_at TEXT DEFAULT CURRENT_TIMESTAMP, updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
                      UNIQUE(crossing_id,pullback_pct)
                    )
                  `).run();
                  const summary:any=await env.DB.prepare(`
                    SELECT pullback_pct,
                      COUNT(*) signals,
                      SUM(CASE WHEN pullback_touched=1 THEN 1 ELSE 0 END) touched,
                      SUM(CASE WHEN entry_ts IS NOT NULL THEN 1 ELSE 0 END) reconfirmed_entries,
                      SUM(CASE WHEN first_barrier='TP' THEN 1 ELSE 0 END) tp,
                      SUM(CASE WHEN first_barrier='SL' THEN 1 ELSE 0 END) sl,
                      SUM(CASE WHEN first_barrier='TIME_60M' THEN 1 ELSE 0 END) time_60m,
                      ROUND(AVG(CASE WHEN pullback_touch_ts IS NOT NULL THEN (pullback_touch_ts-crossing_ts)/60000.0 END),2) avg_min_to_pullback,
                      ROUND(AVG(CASE WHEN deepest_pullback_ts IS NOT NULL THEN (deepest_pullback_ts-crossing_ts)/60000.0 END),2) avg_min_to_deepest,
                      ROUND(AVG(CASE WHEN reconfirm_ts IS NOT NULL THEN (reconfirm_ts-crossing_ts)/60000.0 END),2) avg_min_to_reconfirm,
                      ROUND(AVG(deepest_pullback_pct),3) avg_deepest_pullback_pct,
                      ROUND(AVG(reconfirm_score),2) avg_reconfirm_score,
                      ROUND(AVG(recovery_from_extreme_pct),3) avg_recovery_before_entry_pct,
                      ROUND(AVG(gross_return_pct),3) avg_gross_return_pct
                    FROM pullback_reconfirm_window_shadow
                    GROUP BY pullback_pct ORDER BY pullback_pct
                  `).all();
                  const recent:any=await env.DB.prepare(`
                    SELECT *,
                      ROUND((COALESCE(pullback_touch_ts,0)-crossing_ts)/60000.0,2) min_to_pullback,
                      ROUND((COALESCE(deepest_pullback_ts,0)-crossing_ts)/60000.0,2) min_to_deepest,
                      ROUND((COALESCE(reconfirm_ts,0)-crossing_ts)/60000.0,2) min_to_reconfirm
                    FROM pullback_reconfirm_window_shadow
                    ORDER BY crossing_ts DESC,pullback_pct ASC LIMIT 120
                  `).all();
                  return json({success:true,worker:"cryptobot",version:VERSION,mode:"PULLBACK_WINDOW_RECONFIRM_SHADOW",live_strategy_changed:false,
                    methodology:{window_minutes:5,pullback_pct:[0.20,0.30,0.50],tracking:"continuous from original >=65 crossing through minute 5",deepest_point:"records deepest adverse pullback and exact observed minute",reconfirm:"after pullback touch: original side FAST >=65 AND price recovering from deepest observed pullback",virtual_entry:"current market price at first valid reconfirm",tp_pct:0.50,sl_pct:0.20,max_hold_minutes:60,note:"research only; current LIVE ±0.20% limit execution unchanged"},
                    summary:summary?.results??[],recent:recent?.results??[]});
                }

                if (url.pathname === "/pre-move") {
                  return json(await getPreMoveStatus(env, url));
                }

                if (url.pathname === "/pre-move-fast65") {
                  return json(await getPreMoveFast65Comparison(env, url));
                }

                if (url.pathname === "/btc1m-signals") {
                  return json(await getBtc1mSignalWatch(env,url));
                }

                if (url.pathname === "/ab-live-audit") {
                  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS live_ab_execution_audit(
                    observation_id INTEGER PRIMARY KEY,detected_at INTEGER NOT NULL,datetime TEXT NOT NULL,coin TEXT NOT NULL,side TEXT NOT NULL,setup_name TEXT NOT NULL,pre_move_score REAL,fast_score REAL,signal_price REAL,execution_status TEXT NOT NULL DEFAULT 'DETECTED',execution_reason TEXT,exchange_request_sent INTEGER NOT NULL DEFAULT 0,ledger_crossing_id TEXT,updated_at INTEGER NOT NULL
                  )`).run();
                  const rows:any[]=(await env.DB.prepare(`SELECT * FROM live_ab_execution_audit ORDER BY observation_id DESC LIMIT 100`).all()).results??[];
                  const counts:any[]=(await env.DB.prepare(`SELECT execution_status,COUNT(*) n FROM live_ab_execution_audit GROUP BY execution_status ORDER BY n DESC`).all()).results??[];
                  return json({success:true,worker:'cryptobot',version:VERSION,strategy:'BTC1M_DIRECTIONAL_V1',total_detected:counts.reduce((a:any,x:any)=>a+Number(x.n??0),0),by_status:counts,last_100:rows});
                }

                if (url.pathname === "/pre-move-test") {
                  return json(await getPreMoveNext100Test(env));
                }

                if (url.pathname === "/hyperliquid-execution") {
                  try {
                    if (!env.DB) {
                      return json({
                        success: false,
                        worker: "cryptobot",
                        version: VERSION,
                        error: "D1_NOT_BOUND",
                        trading: "REAL_TRADING_DISABLED",
                      }, 500);
                    }

                    const latest: any = await env.DB.prepare(`
                      SELECT
                        id,
                        episode_id,
                        coin,
                        side,
                        crossing_ts,
                        crossing_datetime,
                        crossing_price,
                        crossing_score
                      FROM signal_65_crossings
                      ORDER BY crossing_ts DESC
                      LIMIT 1
                    `).first();

                    if (!latest) {
                      return json({
                        success: true,
                        worker: "cryptobot",
                        version: VERSION,
                        trading: "REAL_TRADING_DISABLED",
                        status: {
                          module: "hyperliquid-execution",
                          live_trading: false,
                          exchange_request_sent: false,
                          latest_crossing: null,
                          execution: null,
                          message: "NO_65_CROSSING_FOUND",
                        },
                      });
                    }

                    const execution = await buildHyperliquidExecutionCandidate({
                      coin: String(latest.coin),
                      side: String(latest.side) as "LONG" | "SHORT",
                      score: Number(latest.crossing_score),
                      price: Number(latest.crossing_price),
                      crossing_id: latest.id,
                      episode_id: latest.episode_id,
                      crossing_ts: Number(latest.crossing_ts),
                      execution_context: "READ_ONLY_STATUS",
                    }, env);

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      trading: "REAL_TRADING_DISABLED",
                      status: {
                        module: "hyperliquid-execution",
                        source: "LATEST_SIGNAL_65_CROSSING",
                        read_only_endpoint: true,
                        trade_policy: "ONE_TRADE_PER_COIN_PER_EPISODE",
                        same_episode_reentry: false,
                        concurrent_different_coins: true,
                        latest_crossing: latest,
                        execution,
                      },
                    });
                  } catch (error: any) {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      error: "HYPERLIQUID_EXECUTION_READ_ONLY_FAILED",
                      message: error?.message ?? String(error),
                      trading: "REAL_TRADING_DISABLED",
                    }, 500);
                  }
                }


                // HYPERLIQUID ACCOUNT V1 — READ ONLY
                // Public /info reads only. NO private key, signing, /exchange, or orders.
                if (url.pathname === "/hyperliquid-available") {
                  const DEFAULT_HYPERLIQUID_MASTER_ADDRESS =
                    "0xf1CF243f05024AE78aE2dFa31c2Bec1e1F6c9196";

                  const envAddress = env.HYPERLIQUID_ACCOUNT_ADDRESS?.trim();
                  const address = envAddress || DEFAULT_HYPERLIQUID_MASTER_ADDRESS;
                  const addressSource = envAddress
                    ? "ENV_HYPERLIQUID_ACCOUNT_ADDRESS"
                    : "KNOWN_MASTER_ADDRESS_FALLBACK";

                  const coin = String(url.searchParams.get("coin") ?? "BCH")
                    .trim()
                    .toUpperCase();

                  const requestedSide = String(url.searchParams.get("side") ?? "LONG")
                    .trim()
                    .toUpperCase();

                  if (!validCoin(coin)) {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      module: "hyperliquid-available",
                      error: "INVALID_OR_UNTRACKED_COIN",
                      coin,
                      tracked_coins: TRACKED_COINS,
                      safe_read_only: true,
                    }, 400);
                  }

                  if (requestedSide !== "LONG" && requestedSide !== "SHORT") {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      module: "hyperliquid-available",
                      error: "INVALID_SIDE_USE_LONG_OR_SHORT",
                      side: requestedSide,
                      safe_read_only: true,
                    }, 400);
                  }

                  try {
                    const response = await fetch(HYPERLIQUID_INFO, {
                      method: "POST",
                      headers: { "content-type": "application/json" },
                      body: JSON.stringify({
                        type: "activeAssetData",
                        user: address,
                        coin,
                      }),
                    });

                    const text = await response.text();
                    let data: any = null;
                    try { data = JSON.parse(text); } catch { data = text; }

                    if (!response.ok) {
                      return json({
                        success: false,
                        worker: "cryptobot",
                        version: VERSION,
                        module: "hyperliquid-available",
                        safe_read_only: true,
                        http_status: response.status,
                        address,
                        address_source: addressSource,
                        coin,
                        side: requestedSide,
                        raw: data,
                      }, 502);
                    }

                    const sideIndex = requestedSide === "LONG" ? 0 : 1;
                    const available = Array.isArray(data?.availableToTrade)
                      ? data.availableToTrade
                      : [];
                    const maxTrade = Array.isArray(data?.maxTradeSzs)
                      ? data.maxTradeSzs
                      : [];

                    const availableToTrade = Number(available[sideIndex]);
                    const maxTradeSz = Number(maxTrade[sideIndex]);
                    const markPx = Number(data?.markPx);

                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      module: "hyperliquid-available",
                      network: "MAINNET",
                      safe_read_only: true,
                      signing_performed: false,
                      exchange_endpoint_called: false,
                      address,
                      address_source: addressSource,
                      coin,
                      side: requestedSide,
                      side_index: sideIndex,
                      guard_view: {
                        configured_margin_example_usd: 10.04,
                        available_to_trade: Number.isFinite(availableToTrade)
                          ? availableToTrade
                          : null,
                        enough_for_10_04_margin:
                          Number.isFinite(availableToTrade)
                            ? availableToTrade >= 10.04
                            : null,
                      },
                      active_asset: {
                        available_to_trade: Number.isFinite(availableToTrade)
                          ? availableToTrade
                          : null,
                        available_to_trade_raw: available[sideIndex] ?? null,
                        available_to_trade_both_sides: available,
                        max_trade_sz: Number.isFinite(maxTradeSz) ? maxTradeSz : null,
                        max_trade_szs: maxTrade,
                        mark_px: Number.isFinite(markPx) ? markPx : null,
                        leverage: data?.leverage ?? null,
                      },
                      raw: data,
                      timestamp: new Date().toISOString(),
                    });
                  } catch (err: any) {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      module: "hyperliquid-available",
                      safe_read_only: true,
                      signing_performed: false,
                      exchange_endpoint_called: false,
                      address,
                      address_source: addressSource,
                      coin,
                      side: requestedSide,
                      error: String(err?.message ?? err),
                    }, 502);
                  }
                }

                if (url.pathname === "/hyperliquid-balance-diagnostic") {
                  // Public MASTER account address. Prefer env when configured,
                  // otherwise use the same known master account used by this CryptoBot.
                  // This is a public address, never a private key.
                  const DEFAULT_HYPERLIQUID_MASTER_ADDRESS =
                    "0xf1CF243f05024AE78aE2dFa31c2Bec1e1F6c9196";

                  const envAddress = env.HYPERLIQUID_ACCOUNT_ADDRESS?.trim();
                  const address = envAddress || DEFAULT_HYPERLIQUID_MASTER_ADDRESS;
                  const addressSource = envAddress
                    ? "ENV_HYPERLIQUID_ACCOUNT_ADDRESS"
                    : "KNOWN_MASTER_ADDRESS_FALLBACK";

                  const info = async (body: Record<string, any>) => {
                    try {
                      const r = await fetch("https://api.hyperliquid.xyz/info", {
                        method: "POST",
                        headers: { "Content-Type": "application/json" },
                        body: JSON.stringify(body),
                      });
                      const text = await r.text();
                      let data: any = null;
                      try { data = JSON.parse(text); } catch { data = text; }
                      return { ok: r.ok, http_status: r.status, data };
                    } catch (err: any) {
                      return {
                        ok: false,
                        http_status: null,
                        error: String(err?.message ?? err),
                        data: null,
                      };
                    }
                  };

                  const [perps, spot, metaCtxs] = await Promise.all([
                    info({ type: "clearinghouseState", user: address }),
                    info({ type: "spotClearinghouseState", user: address }),
                    info({ type: "metaAndAssetCtxs" }),
                  ]);

                  const perpsData: any = perps?.data ?? {};
                  const margin = perpsData?.marginSummary ?? {};
                  const cross = perpsData?.crossMarginSummary ?? {};
                  const spotData: any = spot?.data ?? {};
                  const spotBalances = Array.isArray(spotData?.balances) ? spotData.balances : [];

                  const usdc = spotBalances.find((b: any) =>
                    String(b?.coin ?? b?.token ?? "").toUpperCase() === "USDC"
                  ) ?? null;

                  const positions = Array.isArray(perpsData?.assetPositions)
                    ? perpsData.assetPositions
                    : [];

                  const nonZeroPositions = positions.filter((p: any) => {
                    const pos = p?.position ?? p ?? {};
                    return Math.abs(Number(pos?.szi ?? 0)) > 0;
                  });

                  const accountValue = Number(margin?.accountValue);
                  const totalMarginUsed = Number(margin?.totalMarginUsed);
                  const withdrawable = Number(perpsData?.withdrawable);
                  const availableBySummary =
                    Number.isFinite(accountValue) && Number.isFinite(totalMarginUsed)
                      ? Math.max(0, accountValue - totalMarginUsed)
                      : null;

                  return json({
                    success: true,
                    worker: "cryptobot",
                    version: VERSION,
                    module: "hyperliquid-balance-diagnostic",
                    network: "MAINNET",
                    safe_read_only: true,
                    signing_performed: false,
                    exchange_endpoint_called: false,
                    address,
                    address_source: addressSource,
                    interpretation: {
                      perps_account_value: Number.isFinite(accountValue) ? accountValue : null,
                      perps_total_margin_used: Number.isFinite(totalMarginUsed) ? totalMarginUsed : null,
                      perps_withdrawable: Number.isFinite(withdrawable) ? withdrawable : null,
                      perps_available_by_summary: availableBySummary,
                      cross_account_value: Number.isFinite(Number(cross?.accountValue)) ? Number(cross.accountValue) : null,
                      cross_total_margin_used: Number.isFinite(Number(cross?.totalMarginUsed)) ? Number(cross.totalMarginUsed) : null,
                      open_perps_positions: nonZeroPositions.length,
                      spot_usdc: usdc,
                    },
                    raw: {
                      clearinghouseState: perps,
                      spotClearinghouseState: spot,
                      metaAndAssetCtxs: metaCtxs,
                    },
                    note: "READ ONLY. Raw Hyperliquid /info responses are returned so balance parsing can be verified before changing the ENTRY guard.",
                    timestamp: new Date().toISOString(),
                  });
                }

                if (url.pathname === "/hyperliquid-account") {
                  try {
                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      trading: "REAL_TRADING_DISABLED",
                      status: await getHyperliquidAccountReadOnly(env),
                    });
                  } catch (error: any) {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      error: "HYPERLIQUID_ACCOUNT_READ_ONLY_FAILED",
                      message: error?.message ?? String(error),
                      trading: "REAL_TRADING_DISABLED",
                    }, 500);
                  }
                }


                // HYPERLIQUID SIGNING DIAGNOSTIC V2 — LOCAL API WALLET IDENTITY CHECK
                // Derives API-wallet address locally. Does NOT sign/call /exchange/place orders.
                if (url.pathname === "/hyperliquid-signing-diagnostic") {
                  try {
                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      trading: "REAL_TRADING_DISABLED",
                      status: await getHyperliquidSigningDiagnostic(env),
                    });
                  } catch (error: any) {
                    return json({
                      success: false,
                      worker: "cryptobot",
                      version: VERSION,
                      error: "HYPERLIQUID_SIGNING_DIAGNOSTIC_FAILED",
                      message: error?.message ?? String(error),
                      trading: "REAL_TRADING_DISABLED",
                    }, 500);
                  }
                }

                // V1.9.2 — ML MODULE BASE TEST
                // Safe health endpoints only. They do not change signals or place trades.
                if (url.pathname === "/ml-shadow") {
                  if (!env.DB) {
                    return json({ success: false, error: "D1_NOT_BOUND", required_binding: "DB" }, 503);
                  }
                  try {
                    await updateMLShadowLearning(env as any);
                    return json({
                      success: true,
                      worker: "cryptobot",
                      version: VERSION,
                      module: "shadow-learning",
                      mode: "BASE_TEST",
                      trading: "REAL_TRADING_DISABLED",
                      status: await getMLShadowStatus(env as any),
                    });
                  } catch (error: any) {
                    return json({
                      success: false,
                      error: "ML_SHADOW_BASE_TEST_FAILED",
                      message: error?.message ?? String(error),
                    }, 500);
                  }
                }

                // RAW learning retired: no module invocation or D1 access.
                if (url.pathname === "/ml-raw") {
                  return json({ success: false, worker: "cryptobot", version: VERSION,
                    module: "raw-learning", status: "DISABLED", error: "RAW_MODULE_REMOVED" }, 410);
                }

                // DEBUG

                if (url.pathname === "/lifecycle-diagnostic") {
                  try {
                    return json(await getHyperliquidLifecycleDiagnostic(env));
                  } catch (error:any) {
                    return json({success:false,worker:"cryptobot",version:VERSION,error:"LIFECYCLE_DIAGNOSTIC_FAILED",message:error?.message??String(error)},500);
                  }
                }

                if (url.pathname === "/debug-hyperliquid") {
                  return json({
                    worker: "cryptobot",
                    version: VERSION,
                    mode: "READ_ONLY",
                    ...(await debugHyperliquid()),
                  });
                }

                return json(
                  {
                    success: false,
                    error: "NOT_FOUND",
                    path: url.pathname,
                  },
                  404
                );
              },

              async scheduled(
                _controller: any,
                env: Env,
                _ctx: any
              ): Promise<void> {
                // Independent notification tick: must run even if LIVE COPY is stopped
                // or an unrelated scheduled module fails. No extra Hyperliquid calls.
                _ctx.waitUntil(
                  runLiveCopyAlerts(env).catch(() => {
                    console.warn("LIVE_COPY_ALERT_FAILED");
                  })
                );

                  await updateForwardLongShadow(env);
                  await updateForwardShortShadow(env);

                if (!env.DB) {
                  console.log(
                    "V1.4 snapshot skipped: D1 binding DB is missing"
                  );
                  return;
                }

                await ensureSnapshotTable(env);

                // SWING TOP50 price-only coverage. Isolated from FAST and LIVE execution.
                try {
                  console.log('SWING_DYNAMIC_SNAPSHOT_COVERAGE',
                    JSON.stringify(await saveSwingDynamicPriceSnapshots(env)));
                } catch (error: any) {
                  console.log('SWING_DYNAMIC_SNAPSHOT_ERROR', String(error?.message ?? error));
                }


                // V1.11.0 SWING RESEARCH: scans at most once per 15m; research only.
                try { await runSwingResearch(env, false); }
                catch (error:any) { console.log("Swing research failed:", error?.message ?? String(error)); }
                // V1.11.1 research-only FAST + SWING pullback/retest path tracker.
                try { await updatePullbackRetestShadow(env); }
                catch (error:any) { console.log("Pullback/retest shadow failed:", error?.message ?? String(error)); }

                // V1.9.9: reconcile real Hyperliquid positions before processing new signals.
                // Sends TP/SL close notifications and enforces MAX HOLD 30m.
                try {
                  await monitorHyperliquidExecutionLifecycle(env);
                } catch (error: any) {
                  console.log("Hyperliquid lifecycle monitor failed:", error?.message ?? String(error));
                }
                // V1.10.2: research-only continuation after REAL Initial SL.
                try {
                  await updateInitialSlForwardShadows(env);
                } catch (error: any) {
                  console.log("Initial SL forward shadow failed:", error?.message ?? String(error));
                }
        try {
          await autoSyncProgressiveWsMonitor(env);
        } catch (error: any) {
          console.log("Progressive WS auto-sync failed:", error?.message ?? String(error));
        }

                // Historical legacy repair is manual-only via existing diagnostic endpoint.
                // Do not repeatedly scan CLOSED historical episodes on every cron.

                // Fetch news once per cron run, not once per coin.
                // A feed failure must not stop market snapshots/paper tracking.
                let newsData: any = null;

                try {
                  newsData = await buildNewsOnly(env);
                } catch (error: any) {
                  console.log(
                    "V1.5.1 news preload failed:",
                    error?.message ?? String(error)
                  );
                }

                const results = await Promise.allSettled(
                  TRACKED_COINS.map(async (coin) => {
                    const signal = await buildSignal(coin, env);
                    await saveSnapshot(env, signal);

                    const news =
                      newsData?.scores?.[coin] ??
                      {
                        coin,
                        items_considered: 0,
                        active_items: 0,
                        expired_items: 0,
                        top_items: [],
                        signed_score: 0,
                        long_score: 0,
                        short_score: 0,
                        bias: "NEUTRAL",
                        breaking_high_impact: false,
                      };

                    const final = combineMarketAndNews(
                      signal.market,
                      news
                    );

                    const finalSignal = {
                      coin,
                      price: signal.price,
                      market: signal.market,
                      news_x: news,
                      final,
                    };

                    // V1.11.7 PRE-MOVE detector. Research only; no exchange call.
                    const preMove = await updatePreMoveDetector(env, signal, finalSignal);
                    if(preMove && typeof preMove === "object") preMove.coin = coin;
                    const liveAB = await claimLiveABSetup(env, preMove);

                    // V1.6: update 1m/5m/15m/30m outcomes for
                    // previously opened independent signal episodes.
                    await updateEpisodeOutcomes(
                      env,
                      coin
                    );

                    // Keep raw minute observations for backward comparison.
                    const observation =
                      await recordPaperObservation(
                        env,
                        signal,
                        finalSignal
                      );

                    // Deduplicated signal episode engine.
                    const episode =
                      await processSignalEpisode(
                        env,
                        signal,
                        finalSignal
                      );

                    // >=65 primary research + separate 60-64 control cohort.
                    await update65CrossingOutcomes(env, coin);
                    await update6064CrossingOutcomes(env, coin);
                    const crossing65 = await record65Crossing(env, signal, finalSignal);
                    const crossing6064 = await record6064Crossing(env, signal, finalSignal);

                    // V1.11.8: at the ORIGINAL FAST >=65 crossing (not at the later LIMIT fill),
                    // automatically compare the preceding 5 minutes of PRE-MOVE collection.
                    // Collection continues unchanged after the audit.
                    const preMoveFast65Audit = await auditPreMoveForFast65(env, crossing65);

                    // V1.11.6 research-only continuous 0–5m pullback -> trend reconfirmation shadow.
                    await updatePullbackReconfirmShadow(env, signal, finalSignal, crossing65);

                    // HYPERLIQUID LIVE BTC 1M CONTRA DIRECTION + PRE-MOVE FILTER V1.
                    // PRE-MOVE supplies potential movement features. BTC 1m chooses LONG/SHORT CONTRA.
                    // The corresponding target-side PRE-MOVE filter must then pass before ENTRY.
                    // Existing execution / 3m protection / Progressive lifecycle stays unchanged.
                    let hyperliquidExecution: any = {
                      eligible:false,status:"SKIPPED",reason:liveAB?.reason??"NO_NEW_AB_SETUP",
                      strategy_version:"BTC1M_DIRECTIONAL_V1",live_trading:true,exchange_request_sent:false,
                    };
                    if(liveAB?.recorded===true && preMove?.observation_id){
                      try {
                        const abId=`BTC1M:${preMove.observation_id}`;
                        hyperliquidExecution=await buildHyperliquidExecutionCandidate({
                          coin,
                          side: liveAB.side === "LONG" ? "SHORT" : "LONG", // REVERSE_V1: execution only; original signal/audit unchanged
                          score: Number(preMove.pre_move_score),
                          price: Number(signal.price),
                          crossing_id: abId,
                          episode_id: abId,
                          crossing_ts: Date.now(),
                          setup_name: liveAB.setup,
                          execution_context:"SIGNAL_PIPELINE",
                        },env);
                      } catch(error:any){
                        hyperliquidExecution={eligible:false,status:"ERROR",reason:error?.message??String(error),strategy_version:"BTC1M_DIRECTIONAL_V1",live_trading:true,exchange_request_sent:false};
                      }
                    }

                    await finishLiveABAttempt(env, preMove, liveAB, hyperliquidExecution);

                    // V1.11.56 BTC3M LIVE — three frozen formulas, independent metadata/cohort.
                    // Uses the same proven execution + Progressive + 3-minute fallback lifecycle.
                    const live3m = await claimBtc3mLiveSetup(env, preMove);
                    let hyperliquidExecution3m:any = {
                      eligible:false,status:"SKIPPED",reason:live3m?.reason??"NO_BTC3M_SETUP",
                      strategy_version:"BTC3M_DIRECTIONAL_V1",live_trading:true,exchange_request_sent:false,
                    };
                    if(live3m?.recorded===true && preMove?.observation_id){
                      try{
                        hyperliquidExecution3m=await buildHyperliquidExecutionCandidate({
                          coin,
                          side: live3m.side === "LONG" ? "SHORT" : "LONG", // REVERSE_V1: execution only; original signal/audit unchanged
                          score: Number(preMove.pre_move_score),
                          price: Number(signal.price),
                          crossing_id: live3m.crossing_id,
                          episode_id: live3m.crossing_id,
                          crossing_ts: Date.now(),
                          setup_name: live3m.setup,
                          strategy_version:"BTC3M_DIRECTIONAL_V1",
                          execution_context:"SIGNAL_PIPELINE",
                        },env);
                      }catch(error:any){
                        hyperliquidExecution3m={eligible:false,status:"ERROR",reason:error?.message??String(error),strategy_version:"BTC3M_DIRECTIONAL_V1",live_trading:true,exchange_request_sent:false};
                      }
                    }
                    await finishBtc3mAttempt(env, live3m, hyperliquidExecution3m);


                    // V1.11.57 BTC5M + BTC10M LIVE — four frozen formulas.
                    // Historical parity: BTC trigger first, first PRE-MOVE within 180s; existing lifecycle unchanged.
                    const liveMulti = await claimBtcMultiLiveSetups(env, preMove);
                    const hyperliquidExecutionMulti:any[]=[];
                    for(const lm of liveMulti){
                      let rr:any={eligible:false,status:"SKIPPED",reason:"NO_MULTI_SETUP",strategy_version:`BTC${lm.horizonMin}M_DIRECTIONAL_V1`,live_trading:true,exchange_request_sent:false};
                      try{
                        rr=await buildHyperliquidExecutionCandidate({coin,side:lm.side === "LONG" ? "SHORT" : "LONG",score:Number(preMove.pre_move_score),price:Number(signal.price),crossing_id:lm.crossing_id,episode_id:lm.crossing_id,crossing_ts:Date.now(),setup_name:lm.setup,strategy_version:`BTC${lm.horizonMin}M_DIRECTIONAL_V1`,execution_context:"SIGNAL_PIPELINE"},env);
                      }catch(error:any){ rr={eligible:false,status:"ERROR",reason:error?.message??String(error),strategy_version:`BTC${lm.horizonMin}M_DIRECTIONAL_V1`,live_trading:true,exchange_request_sent:false}; }
                      await finishBtcMultiAttempt(env,lm,rr);
                      hyperliquidExecutionMulti.push({setup:lm.setup,result:rr});
                    }

                    // Existing PAPER engine remains unchanged.
                    const paper = await processPaperCoin(
                      env,
                      signal,
                      finalSignal
                    );

                    return {
                      coin,
                      price: signal.price,
                      market_score: signal.market?.signed_score ?? 0,
                      news_score: news?.signed_score ?? 0,
                      active_news_items: news?.active_items ?? 0,
                      final_score: final?.signed_score ?? 0,
                      final_mode: final?.mode ?? null,
                      pre_move: preMove,
                      pre_move_fast65_audit: preMoveFast65Audit,
                      observation,
                      episode,
                      crossing65,
                      crossing6064,
                      hyperliquid_execution: hyperliquidExecution,
                      btc3m_live: live3m,
                      hyperliquid_execution_3m: hyperliquidExecution3m,
                      oi: signal.derivatives?.open_interest ?? null,
                      order_flow:
                        signal.microstructure?.order_flow?.signed_score ?? 0,
                      paper,
                    };
                  })
                );

                // V1.11.21 — INDEPENDENT ACTIVE TRACKER PRICE FEED (unchanged measurement path).
                // Active forward trackers no longer depend on the normal per-coin signal pipeline.
                // One Hyperliquid allMids snapshot feeds every DISTINCT coin that currently has a
                // TRACKING row. This is research-only collection; LIVE/PRE-MOVE/FAST formulas are unchanged.
                try {
                  const globalTrackerNow = Date.now();
                  const activeCoins:any[]=(await env.DB.prepare(`SELECT DISTINCT coin FROM pre_move_forward_v2 WHERE status='TRACKING' ORDER BY coin`)
                    .all()).results??[];

                  if(activeCoins.length){
                    const mids:any=await getAllMids();
                    for(const row of activeCoins){
                      const c=String(row.coin??'');
                      const px=Number(mids?.[c]);
                      if(c && Number.isFinite(px) && px>0){
                        await updatePreMoveForwardTrackersV2(env,c,globalTrackerNow,px);
                      }
                    }
                  }

                  // Safety terminal state only after the independent feed has had a full 10m
                  // opportunity. Missing exchange prices are explicit; no synthetic price is used.
                  const orphaned:any[]=(await env.DB.prepare(`SELECT trigger_id,trigger_ts FROM pre_move_forward_v2 WHERE status='TRACKING' AND trigger_ts<=?`)
                    .bind(globalTrackerNow-10*60_000).all()).results??[];
                  for (const t of orphaned) {
                    const ticks:any[]=(await env.DB.prepare(`SELECT age_sec FROM pre_move_forward_ticks_v2 WHERE trigger_id=? ORDER BY age_sec ASC`)
                      .bind(Number(t.trigger_id)).all()).results??[];
                    const lastAge=ticks.length?Number(ticks[ticks.length-1].age_sec):null;
                    await env.DB.prepare(`UPDATE pre_move_forward_v2 SET status='INSUFFICIENT_DATA',completed_at=?,tick_count=?,insufficient_reason=?,last_tick_age_sec=? WHERE trigger_id=? AND status='TRACKING'`)
                      .bind(globalTrackerNow,ticks.length,'INDEPENDENT_FEED_NO_POST3_PRICE',lastAge,Number(t.trigger_id)).run();
                  }
                } catch (error:any) {
                  console.log('V1.11.21 independent tracker price feed failed:', error?.message ?? String(error));
                }

                // V1.9.2 — isolated ML module health runs.
                // A module failure must never break the existing CryptoBot cron.
                try {
                  await updateMLShadowLearning(env as any);
                } catch (error: any) {
                  console.log("ML shadow module failed:", error?.message ?? String(error));
                }


                try { console.log('SWING_SHORT_MONITOR',JSON.stringify(await monitorSwingShortLive(env as any))); }
                catch(e:any){ console.log('SWING_SHORT_MONITOR_ERROR',String(e?.message??e)); }

                // SWING HUNTER V1.9.2 — research-only, isolated, bounded cron.
                // Runs only when SWING_DB is bound; never affects LIVE decisions.
                // Rotate up to 50 filtered markets in batches of <=3 across 1h/4h.
                // Daily timeframe remains disabled until its pattern detector is verified.
                try {
                  if ((env as any).SWING_DB?.prepare) {
                    const tick = Math.floor(Date.now() / 60_000);
                    const universe = await getSwingDynamicUniverse(env);
                    // 15 groups per timeframe for 44-45 coins; 17 for a full 50.
                    // Alternate 1h and 4h each minute, covering each universe within 34 minutes.
                    const groups = Math.ceil(universe.coins.length / 3);
                    const swingInterval = tick % 2 === 0 ? '1h' : '4h';
                    const swingOffset = (Math.floor(tick / 2) % groups) * 3;
                    const swingScan = await swingScanAndLog(env, {
                      interval: swingInterval,
                      offset: swingOffset,
                      limit: 3,
                      coins: universe.coins,
                    });
                    console.log('SWING_DYNAMIC_UNIVERSE', JSON.stringify({count:universe.coins.length,source:universe.source,refreshed_at:universe.refreshed_at,interval:swingInterval,offset:swingOffset}));
                    console.log('SWING_HUNTER_V1_9_2_SCAN', JSON.stringify(swingScan));

                    // Outcome tracking uses small, bounded D1 batches.
                    if (tick % 5 === 0) {
                      const swingOutcomes = await swingSettleSignals(env, 8);
                      console.log('SWING_HUNTER_V1_9_2_SETTLE', JSON.stringify(swingOutcomes));
                    }
                  } else {
                    console.log('SWING_HUNTER_V1_9_2_SKIPPED: SWING_DB not bound');
                  }
                } catch (swingError: any) {
                  console.log('SWING_HUNTER_V1_9_2_ERROR', swingError?.message ?? String(swingError));
                }

                // SWING FILTER CACHE V1 — isolated, bounded D1 materialization.
                // No exchange calls; errors cannot stop the existing LIVE runner.
                try {
                  const filtered = await swingFilterCron(env as any);
                  console.log('SWING_FILTER_CACHE_V1', JSON.stringify(filtered));
                } catch (filterError: any) {
                  console.log('SWING_FILTER_CACHE_V1_ERROR', String(filterError?.message ?? filterError));
                }

                // Collect SWING LIVE queue AFTER Swing Hunter has written fresh signals.
                // When SWING_LIVE_ENABLED is not 'true', this only updates D1; no orders.
                try { console.log('SWING_SHORT_LIVE',JSON.stringify(await runSwingShortLive(env as any))); }
                catch(e:any){console.log('SWING_SHORT_LIVE_ERROR',String(e?.message??e));}

                // Pre-confirmation AUDIT, AFTER LIVE queue execution: never blocks or changes order decisions.
                // Rotate 1 coin per scheduled run; 20 coins cover 20 cron cycles.
                try {
                  const auditOffset=Math.floor(Date.now()/60000)%20;
                  console.log('SWING_LIVE_CANDIDATES_PRECONFIRM',JSON.stringify(await runSwingLiveCandidatesAudit(env as any,auditOffset,1)));
                } catch (auditError:any) {
                  console.log('SWING_LIVE_CANDIDATES_PRECONFIRM_ERROR',String(auditError?.message??auditError));
                }

                // SWING EARLY EXIT V2 — SHADOW ONLY; monitor actual filled SWING positions.
                // Independent of EARLY ENTRY scanner; never places or closes orders.
                try {
                  if ((env as any).DB?.prepare) {
                    const exitResult = await runSwingEarlyExitCycle(env as any);
                    console.log('SWING_EARLY_EXIT_V2_AUTO', JSON.stringify(exitResult));
                  } else {
                    console.log('SWING_EARLY_EXIT_V2_SKIPPED: DB binding missing');
                  }
                } catch (exitError:any) {
                  console.log('SWING_EARLY_EXIT_V2_ERROR', String(exitError?.message ?? exitError));
                }

                // V5.3 EARLY shadow consumer: run automatically AFTER LIVE candidate audit.
                // Reads active LIVE candidates; writes only EARLY watch/observation tables.
                // No exchange calls or LIVE strategy changes.
                try {
                  if ((env as any).DB?.prepare && (env as any).SWING_DB?.prepare) {
                    const early = await runSwingEarlyCycle(env as any);
                    console.log('SWING_EARLY_V5_3_AUTO', JSON.stringify({
                      success:early.success,version:early.version,
                      active_candidate_groups:early.active_candidate_groups,
                      scanned:early.scanned,live:early.live,errors:early.errors
                    }));
                  } else {
                    console.log('SWING_EARLY_V5_3_SKIPPED: DB or SWING_DB binding missing');
                  }
                } catch (earlyError:any) {
                  console.log('SWING_EARLY_V5_3_ERROR',String(earlyError?.message??earlyError));
                }

                console.log(
                  JSON.stringify({
                    worker: "cryptobot",
                    version: VERSION,
                    action: "SNAPSHOT_CRON",
                    timestamp: Date.now(),
                    results,
                  })
                );
              },
            };
