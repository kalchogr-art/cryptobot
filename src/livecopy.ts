// STAGE18 V3.6: FAST MAKER replaces V3.5.x Maker policy; statistics scoped to new policy.
// ALO OPEN 2s, ADD / genuine PARTIAL_CLOSE 1s, confirmed terminal before IOC.
// Full closes/reversals/manual closes remain IOC. One durable exchange lane retained.
// No new bindings, no ledger reset. Existing untagged intents remain available for cleanup.
import {processLiveCopyAlerts} from "./livecopy-alerts";
// STAGE18 V3.5.1: explicit temporary tunnel opt-in for signed WRITE, same origin as READ. No retry/fallback. Existing trading guards retained.
// STAGE18 V3.5: optional signed exchange proxy with separate token, stable HTTPS, no retry/fallback. Existing trading guards retained.
// STAGE18 V3.4: independent full read proxy switch for LIVE COPY controller and target dashboard. Exchange writes remain DIRECT; no direct fallback on proxy errors.
// V3.3: WATCHER proxy route retained.
// STAGE18 MAKER FIRST V3.2: bounded per-coin source recovery for terminal ALO only; original deadline and one IOC fence retained.
// STAGE18 MAKER FIRST V3.1: unified margin fix, bounded shortage verification, ledger-based diagnostics.
// STAGE18 MAKER FIRST V3: one bounded snapshot retry, early cap guard, affordable entries/adds, quiet logs.
// STAGE18 MAKER FIRST V2: bounded verified source increase chain, conservative IOC remainder resizing, price rejection diagnostics.
// STAGE18 API MONITOR + LOW LOAD DASHBOARD: REST telemetry, 60s balance/target cache, 10min ready history. No trading logic changes.
// STAGE18 MAKER FIRST: explicit START arms ALO OPEN/ADD with one verified IOC fallback.
// The ALO terminal receipt is committed first; a separate durable IOC child uses only the confirmed unfilled remainder.
// Never retry ambiguous writes. Recheck source, ownership, price, margin, cap and authorization before fallback.
// A single durable outstanding Maker order is resolved or cancelled before any new execution.
// V3.6: only genuine PARTIAL_CLOSE may use reduce-only ALO; full/emergency/manual closes and reversal remain IOC.
// Maker statistics are local ledger counters; no extra exchange requests for dashboard.
// STAGE18 FAST RESUME: skip stale fill history, checkpoint current target snapshot, never replay historical orders.
// STAGE18 SOURCE RATE RECOVERY: prioritize fill pages, persistent bounded retry, suppress auxiliary REST while catching up.
// STAGE18 SOURCE RESUME: bounded fill windows, source alarm recovery, idle health diagnostics.
// STAGE18 RATE SAFE: unified metadata cache, durable rate backoff, coin-local metadata rejection.
// STAGE18 LOW-LOAD OVERVIEW: durable incremental history, shared rate-limit awareness, stale snapshots.
// STAGE18 EQUITY OVERVIEW: fixed initial capital, display-only unified USDC balance; lifetime window removed.
// STAGE18 PROPORTIONAL REDUCE + FRESH OPEN / REVERSAL + COPY RECENT EVENTS.
// STAGE18 CLOID FALLBACK: explicit unknownOid can enter existing two-snapshot recovery; never fabricate a fill.
// STAGE18 EXCHANGE RECOVERY: fair oldest-check scheduling, genuine-fill filtering, known-OID terminal reconciliation. No replay.
// STAGE18: ZEC enabled under the same execution rules as other assets.
// STAGE18 FULL RESET FIX: verified flat exchange + explicit abandonment of old local intents.

// STAGE18 API MONITOR: observe outgoing REST, never send a probe to Hyperliquid.
// Local isolate counters; no storage or D1 writes per request. No credentials/body logged.
// Rolling 60 one-second buckets; count requests at dispatch, including rejected HTTP calls.
type HLApiModule='TRADING'|'DASHBOARD'|'WATCHER'|'TARGET_DASHBOARD'|'LEGACY';
type HLReadProxyEnv={HL_WATCH_PROXY_MODE?:string;HL_WATCH_PROXY_URL?:string;HL_WATCH_PROXY_TOKEN?:string;HL_READ_PROXY_MODE?:string;HL_WRITE_PROXY_MODE?:string;HL_WRITE_PROXY_URL?:string;HL_WRITE_PROXY_TOKEN?:string;HL_WRITE_PROXY_ALLOW_TEMPORARY?:string};
type HLRoute='DIRECT'|'PROXY';
function hlReadProxyRoute(env:HLReadProxyEnv={}){const mode=String(env.HL_READ_PROXY_MODE||'DIRECT').trim().toUpperCase();return mode==='DIRECT'||mode==='PROXY'?mode:'INVALID';}
function hlWriteProxyRoute(env:HLReadProxyEnv={}){const configured=String(env.HL_WRITE_PROXY_MODE||'').trim().toUpperCase();const mode=configured||((env.HL_WRITE_PROXY_URL||env.HL_WRITE_PROXY_TOKEN)?'INVALID':'DIRECT');return mode==='DIRECT'||mode==='PROXY'?mode:'INVALID';}
function hlWriteProxyConfig(env:HLReadProxyEnv){
  const token=env.HL_WRITE_PROXY_TOKEN||'';let target:URL;
  try{target=new URL(env.HL_WRITE_PROXY_URL||'');}catch{throw Error('WRITE_PROXY_INVALID_URL');}
  const host=target.hostname.toLowerCase();
  if(target.protocol!=='https:'||target.username||target.password||target.search||target.hash||target.pathname!=='/exchange'||target.port||host==='api.hyperliquid.xyz'||!host.includes('.')||!/^([a-z0-9-]+\.)+[a-z0-9-]+$/.test(host)||token.length<32||/\s/.test(token)||token===env.HL_WATCH_PROXY_TOKEN)throw Error('WRITE_PROXY_REQUIRES_STABLE_HTTPS_AND_SEPARATE_TOKEN');
  if(host==='trycloudflare.com')throw Error('WRITE_PROXY_INVALID_TEMPORARY_HOST');
  if(host.endsWith('.trycloudflare.com')){
    if(env.HL_WRITE_PROXY_ALLOW_TEMPORARY!=='YES')throw Error('WRITE_PROXY_TEMPORARY_OPT_IN_REQUIRED');
    let read:URL;
    try{read=new URL(env.HL_WATCH_PROXY_URL||'');}catch{throw Error('WRITE_PROXY_TEMPORARY_READ_URL_INVALID');}
    if(read.origin!==target.origin||read.pathname!=='/info'||read.username||read.password||read.search||read.hash||hlReadProxyRoute(env)!=='PROXY'||String(env.HL_WATCH_PROXY_MODE||'').trim().toUpperCase()!=='PROXY')throw Error('WRITE_PROXY_TEMPORARY_REQUIRES_SAME_READ_ORIGIN');
  }
  return {target,token};
}
async function hlWriteProxyPreflight(env:HLReadProxyEnv){
  const mode=hlWriteProxyRoute(env);if(mode==='DIRECT')return;
  if(mode!=='PROXY')throw Error('WRITE_PROXY_INVALID_MODE');
  const {target,token}=hlWriteProxyConfig(env);target.pathname='/exchange-health';
  const r=await fetch(target.toString(),{method:'GET',headers:{authorization:'Bearer '+token},redirect:'manual',signal:AbortSignal.timeout(8000)});
  if(!r.ok||r.headers.get('x-hl-write-proxy')!=='v35')throw Error('WRITE_PROXY_PREFLIGHT_HTTP_'+r.status);
  const d:any=await r.json();if(d?.ok!==true||d?.mode!=='SIGNED_WRITE_V35')throw Error('WRITE_PROXY_PREFLIGHT_INVALID');
}
async function hlRoutedExchangeFetch(meter:HLApiMonitor,module:HLApiModule,url:string,init:RequestInit,env:HLReadProxyEnv){
  if(url!=='https://api.hyperliquid.xyz/exchange')throw Error('WRITE_PROXY_INVALID_ENDPOINT');
  const mode=hlWriteProxyRoute(env);if(mode==='DIRECT')return hlMeasuredFetch(meter,module,url,init);
  if(mode!=='PROXY'||init.method!=='POST'||typeof init.body!=='string')throw Error('WRITE_PROXY_INVALID_REQUEST');
  const {target,token}=hlWriteProxyConfig(env);
  return hlMeasuredFetch(meter,module,target.toString(),{method:'POST',headers:{'content-type':'application/json',authorization:'Bearer '+token},body:init.body,redirect:'manual',signal:AbortSignal.timeout(15000)},'PROXY');
}
type HLApiCount={requests:number;weight:number;http429:number;http_errors:number;network_errors:number;items:number;unknown_items:number};
type HLApiBucket={sec:number;rows:Map<string,HLApiCount>};
const hlCount=():HLApiCount=>({requests:0,weight:0,http429:0,http_errors:0,network_errors:0,items:0,unknown_items:0});
const hlAdd=(a:HLApiCount,b:HLApiCount)=>{for(const k of Object.keys(a) as (keyof HLApiCount)[])a[k]+=b[k];return a;};
const HL_API_LIGHT=new Set(['l2Book','allMids','clearinghouseState','orderStatus','spotClearinghouseState','exchangeStatus']);
const HL_API_ITEMS=new Set(['recentTrades','historicalOrders','userFills','userFillsByTime','fundingHistory','userFunding','nonUserFundingUpdates','twapHistory','userTwapSliceFills','userTwapSliceFillsByTime','delegatorHistory','delegatorRewards','validatorStats']);
function hlApiCost(url:string,init:RequestInit){
  let body:any={};try{body=typeof init.body==='string'?JSON.parse(init.body):{};}catch{}
  if(url.endsWith('/exchange')){
    const a=body?.action||{};
    const len=Math.max(0,...Object.values(a).filter(Array.isArray).map((v:any)=>v.length));
    return {endpoint:'exchange:'+String(a.type||'unknown').slice(0,60),base:1+Math.floor(len/40),per:0};
  }
  const type=String(body?.type||'unknown').slice(0,60);
  return {endpoint:type,base:HL_API_LIGHT.has(type)?2:type==='userRole'?60:20,per:HL_API_ITEMS.has(type)?20:type==='candleSnapshot'?60:0};
}
class HLApiMonitor {
  readonly since=Date.now();private slots:HLApiBucket[]=Array.from({length:60},()=>({sec:-1,rows:new Map()}));
  private peak=0;private total429=0;private last429:{at:number;module:HLApiModule;endpoint:string;local_weight:number;route:HLRoute;origin:string}|null=null;
  private total(now=Date.now()){const sec=Math.floor(now/1000);let w=0;for(const b of this.slots)if(b.sec<=sec&&b.sec>sec-60)for(const r of b.rows.values())w+=r.weight;return w;}
  private bump(){this.peak=Math.max(this.peak,this.total());}
  begin(module:HLApiModule,url:string,init:RequestInit,route:HLRoute){
    const spec=hlApiCost(url,init),sec=Math.floor(Date.now()/1000),idx=sec%60;
    let b=this.slots[idx];if(b.sec!==sec)this.slots[idx]=b={sec,rows:new Map()};
    const key=module+'|'+spec.endpoint+'|'+route;let row=b.rows.get(key);if(!row){row=hlCount();b.rows.set(key,row);}
    row.requests++;row.weight+=spec.base;this.bump();
    return {row,spec,module,route,settled:false};
  }
  response(t:ReturnType<HLApiMonitor['begin']>,status:number,origin:string){
    if(status>=400)t.row.http_errors++;
    if(status===429){t.row.http429++;this.total429++;this.last429={at:Date.now(),module:t.module,endpoint:t.spec.endpoint,local_weight:this.total(),route:t.route,origin};}
    if(status>=200&&status<300&&t.spec.per)t.row.unknown_items++;
  }
  items(t:ReturnType<HLApiMonitor['begin']>,data:any){
    if(t.settled||!t.spec.per)return;t.settled=true;
    if(Array.isArray(data)){t.row.unknown_items=Math.max(0,t.row.unknown_items-1);t.row.items+=data.length;
      // Conservative estimate: round an incomplete group up; exchange may round differently.
      t.row.weight+=Math.ceil(data.length/t.spec.per);this.bump();}
  }
  snapshot(){const at=Date.now(),sec=Math.floor(at/1000),rows=new Map<string,HLApiCount>();
    for(const b of this.slots)if(b.sec<=sec&&b.sec>sec-60)for(const [k,v] of b.rows){let row=rows.get(k);if(!row){row=hlCount();rows.set(k,row);}hlAdd(row,v);}
    const endpoints=[...rows].map(([key,v])=>{const [module,endpoint,route]=key.split('|');return {module,endpoint,route,...v};}).sort((a,b)=>b.weight-a.weight);
    const total=hlCount();for(const e of endpoints)hlAdd(total,e);
    return {at,since:this.since,window_seconds:60,weight:total.weight,requests:total.requests,http429:total.http429,http_errors:total.http_errors,network_errors:total.network_errors,unknown_items:total.unknown_items,peak_weight:Math.max(this.peak,total.weight),http429_since_start:this.total429,last429:this.last429,endpoints};
  }
}
const hlControllerMeter=new HLApiMonitor(),hlSourceMeter=new HLApiMonitor();
const hlTrackedResponses=new WeakMap<Response,{meter:HLApiMonitor;ticket:ReturnType<HLApiMonitor['begin']>}>();
async function hlMeasuredFetch(meter:HLApiMonitor,module:HLApiModule,url:string,init:RequestInit,route:HLRoute='DIRECT'){
  const t=meter.begin(module,url,init,route);let r:Response;
  try{r=await fetch(url,init);}catch(e){t.row.network_errors++;throw e;}
  meter.response(t,r.status,route==='PROXY'?(r.headers.get('x-hl-proxy-origin')==='hyperliquid'?'HYPERLIQUID':'PROXY_OR_TUNNEL'):'DIRECT_UNVERIFIED');if(r.ok&&t.spec.per)hlTrackedResponses.set(r,{meter,ticket:t});return r;
}
// Only the exact public read endpoint can be redirected. Never forward a signed write,
// credentials from the incoming request, or a redirect to another host.
async function hlRoutedReadFetch(meter:HLApiMonitor,module:HLApiModule,url:string,init:RequestInit,env:HLReadProxyEnv,mode:string=hlReadProxyRoute(env)){
  if(url!=='https://api.hyperliquid.xyz/info')return hlMeasuredFetch(meter,module,url,init);
  if(mode==='INVALID')throw Error('READ_PROXY_INVALID_MODE');
  if(mode==='DIRECT')return hlMeasuredFetch(meter,module,url,init);
  if(mode!=='PROXY'||init.method!=='POST'||typeof init.body!=='string')throw Error('READ_PROXY_INVALID_REQUEST');
  const token=env.HL_WATCH_PROXY_TOKEN||'';let target:URL;
  try{target=new URL(env.HL_WATCH_PROXY_URL||'');}catch{throw Error('READ_PROXY_INVALID_URL');}
  if(target.protocol!=='https:'||target.username||target.password||target.search||target.hash||target.pathname!=='/info'||target.port||target.hostname==='api.hyperliquid.xyz'||token.length<32||/\s/.test(token))throw Error('READ_PROXY_INVALID_CONFIG');
  return hlMeasuredFetch(meter,module,target.toString(),{method:'POST',headers:{'content-type':'application/json',authorization:'Bearer '+token},body:init.body,redirect:'manual',signal:AbortSignal.timeout(15000)},'PROXY');
}
async function hlLegacyReadFetch(meter:HLApiMonitor,module:HLApiModule,url:string,init:RequestInit,env:HLReadProxyEnv){
  const r=await hlRoutedReadFetch(meter,module,url,init,env);
  if(hlReadProxyRoute(env)==='PROXY'&&r.headers.get('x-hl-proxy-origin')!=='hyperliquid')throw Error(r.status===429?'HYPERLIQUID_HTTP_429:PROXY_OR_TUNNEL':'READ_PROXY_TRANSPORT_HTTP_'+r.status);
  return r;
}
function hlMeasureParsed(r:Response,data:any){const t=hlTrackedResponses.get(r);if(t){t.meter.items(t.ticket,data);hlTrackedResponses.delete(r);}return data;}
async function hlMeasuredJson(r:Response){return hlMeasureParsed(r,await r.json());}

// ===== LIVE COPY CONFIG — EDIT THESE VALUES ONLY =====
// OPEN sizing: start with $2 margin, but ALWAYS meet the $10.40 minimum order notional.
// Required margin = max($2, $10.40 / selected coin leverage).
// Examples: 10x => $20 notional / $2 margin; 5x => $10.40 / $2.08; 3x => $10.40 / $3.47.
const LIVE_COPY_MAKER_TEST = false; // FAST MAKER; explicit new LIVE START required; false = TAKER ONLY
const FAST_MAKER_POLICY = 'FAST_MAKER_V3_6';
const LIVE_COPY_MAKER_OPEN_WAIT_MS = 2_000;
const LIVE_COPY_MAKER_FAST_WAIT_MS = 1_000;
function fastMakerWaitMs(kind:string){return kind==='OPEN'?LIVE_COPY_MAKER_OPEN_WAIT_MS:LIVE_COPY_MAKER_FAST_WAIT_MS;}
const LIVE_COPY_MAKER_CANCEL_RETRY_MS = 3_000;
const LIVE_COPY_MAKER_UNKNOWN_RECHECK_MS = 5_000;
const LIVE_COPY_MAKER_STOPPED_RECHECK_MS = 20_000;
const LIVE_COPY_FALLBACK_RETRY_MS = 10_000; // earliest retry on regular sync, within original 30s deadline
const LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS = 30_000;
const LIVE_COPY_MAKER_RECHECK_MS = 1_000; // normal confirmed-open cancellation polling only
const LIVE_COPY_MAKER_HALT_MS = 30_000;
const LIVE_COPY_FAST_RESUME_AFTER_MS = 120_000; // abandon stale source history, not real exchange ownership
const LIVE_COPY_BASE_ENTRY_MARGIN_USD = 2;
const LIVE_COPY_PREFERRED_LEVERAGE = 10; // selected leverage = min(10, coin's Hyperliquid maxLeverage)
const LIVE_COPY_LEVERAGE_MODE = 'cross' as const;
const LIVE_COPY_MIN_ORDER_NOTIONAL_USD = 10.40; // OPEN and ADD execution floor
const LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD = 60; // maximum total copied exposure per coin, not margin
// ===== END LIVE COPY CONFIG =====
// For a fresh OPEN, increase margin only when $2 × leverage would be below $10.40.
// ADD sizing remains source-scaled and is NOT forced up to this initial-entry amount.
function liveCopyInitialEntryNotional(selectedLeverage:number):number {
  if(!Number.isFinite(selectedLeverage)||selectedLeverage<1)
    throw Error('INVALID_SELECTED_COIN_LEVERAGE');
  return Math.max(
    LIVE_COPY_BASE_ENTRY_MARGIN_USD*selectedLeverage,
    LIVE_COPY_MIN_ORDER_NOTIONAL_USD
  );
}

// Shared entry sizing, rounded UP to the exchange lot so the $10.40 floor is not lost.
function liveCopyInitialEntryQty(price:number,szDecimals:number,leverage:number):number {
  if(!Number.isFinite(price)||price<=0||!Number.isInteger(szDecimals)||szDecimals<0||szDecimals>8)
    throw Error('INVALID_ENTRY_PRICE_OR_PRECISION');
  const lot=10**szDecimals;
  const qty=Math.ceil(liveCopyInitialEntryNotional(leverage)/price*lot-1e-9)/lot;
  if(!(qty>0)||qty*price+1e-8<LIVE_COPY_MIN_ORDER_NOTIONAL_USD||qty*price>LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD+1e-8)
    throw Error('ENTRY_LOT_OUTSIDE_NOTIONAL_LIMITS');
  return qty;
}
// $2 is a target, not a mandatory collateral floor. Never round up an
// unaffordable order. Buffer covers the existing IOC price bound and base fee.
function liveCopyAffordableQty(requested:number,price:number,decimals:number,leverage:number,available:number):number {
  if(![requested,price,leverage,available].every(Number.isFinite)||requested<=0||price<=0||leverage<1||available<0||!Number.isInteger(decimals)||decimals<0||decimals>8)throw Error('INVALID_AFFORDABLE_SIZING');
  const lot=10**decimals, worstPrice=price*1.0075;
  const room=available/(worstPrice*(1/leverage+0.00045));
  const qty=Math.floor(Math.min(requested,room)*lot+1e-9)/lot;
  return qty>0&&qty*price+1e-8>=LIVE_COPY_MIN_ORDER_NOTIONAL_USD?qty:0;
}
function liveCopyCapNoRoom(own:number,sourcePrice:number,decimals:number):boolean {
  if(!Number.isFinite(own)||!Number.isFinite(sourcePrice)||sourcePrice<=0||!Number.isInteger(decimals)||decimals<0||decimals>8||!own)return false;
  // Valid mark range under |mark-source|/mark <= 0.005. At its lowest
  // endpoint remaining notional is maximal. If even that cannot fit the
  // minimum, a fresh API read cannot permit a valid ADD for this signal.
  return LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD-Math.abs(own)*sourcePrice/1.005+1e-8<LIVE_COPY_MIN_ORDER_NOTIONAL_USD;
}
// Do not rebase upward: retain unexecuted micro reductions across source fills.
function liveCopyReductionScale(scale:number,own:number,before:number,after:number):number {
  if(Math.abs(own)>1e-10 && Math.sign(own)===Math.sign(before) &&
      Math.sign(before)===Math.sign(after) && Math.abs(after)<Math.abs(before)-1e-10)
    return Math.min(scale,Math.abs(own)/Math.abs(before));
  return scale;
}

// STAGE18 SOURCE-REDUCTION GUARD (2026-11-20): Never increase copy exposure on a source PARTIAL_CLOSE / CLOSE. Preserve desired target and record skipped mismatch.
// Stage18 reconciliation: per-intent historical OID matching; rate-limited reconciliation; no trade sizing changes.
// STAGE18 SKIP-RECORD-CLEAR: definitive no-order rejects never become UNKNOWN; terminal IOC partials resolve; dropped source fills are never replayed. Genuine uncertain writes retain exchange reconciliation.
// STAGE18 FAST COIN RECOVERY: resolved markers checked each 5s, rejected historical orders no longer hold coin forever; skipped live fills retried immediately after verified resolution while fresh. No margin change.
// STAGE18 COIN RECOVERY PATCH: orphan pending markers cleared; latest skipped source event retried only while fresh after verified exchange reconciliation; shows pending_exchange_coins in /status. No margin change.
// STAGE18 PARTIAL/REVERSAL PATCH (2026-11-20):
// - LIVE COPY test sizing: $20 entry at cross 10x; $60 max per-coin notional for new exposure.
// - No total-position/global margin ceiling. Existing position sizing is preserved.
// - CPU SAFE optional PRE-LIVE and mirror calculations remain disabled.
// - Aggregate sub-minimum partials; near-flat (>=75% reduced) can FULL_CLOSE.
// - Preserve source scale for owned positions after isolated/missed fills.
// - Complete a recovered reversal even if sign crossed while source was skipped.
// - Separate REVERSAL_CLOSE_FILLED and REVERSAL_OPEN outcome logs.
/**
 * LIVE COPY V2.3 STAGE18 - consolidated single source.
 * All runtime TypeScript modules from the uploaded archive are namespaced here.
 * Original index-stage15-preserved-all-projects.ts is intentionally excluded.
 * Stage18 controller and dashboard are active (legacy Stage15 namespace retained for compatibility). Stage14 is isolated.
 * This is a source consolidation, NOT a production deployment or trading safety certification.
 * STAGE18 PATCH: Allow mixed-case Hyperliquid asset symbols (e.g. kPEPE)
 * consistently in event validation, order intents, ledger and manual close.
 * Required NPM dependencies: viem, @msgpack/msgpack.
 * Existing Cloudflare DO bindings, D1 bindings, routes and migrations still need project configuration.
 */
import { bytesToHex, concat, keccak256, recoverTypedDataAddress } from 'viem';
import { encode } from '@msgpack/msgpack';
import { privateKeyToAccount } from 'viem/accounts';


// ===== SOURCE: live-copy-accumulator-v2.3.ts =====
namespace M_live_copy_accumulator_v2_3 {

/**
 * LIVE COPY V2.3 — pure, persistence-friendly target accumulator.
 * No HTTP requests, no wallet access, no exchange orders.
 * Caller MUST serialize per coin, persist state, and only commit fills that
 * Hyperliquid confirmed. Never mark a proposed order as filled in advance.
 */
export type CopySide = 'LONG'|'SHORT';
export type CopyCoinState = {
  coin: string;
  anchorTargetQty: number;       // latest observed whale target qty
  scale: number;                 // own base-asset qty / whale base-asset qty
  confirmedOwnQty: number;       // exchange-confirmed signed position quantity
  pendingIntentId: string|null;  // one in-flight order per coin
  suspended: boolean;           // manual close or ambiguous write
  lastFillId: string|null;
};
export type CopyProposal = {
  kind:'OPEN'|'ADD'|'PARTIAL_CLOSE'|'FULL_CLOSE'|'NONE';
  coin:string; signedDelta:number; quantity:number; reduceOnly:boolean;
  desiredOwnQty:number; pendingNotional:number; reason:string;
};
const tiny=1e-10;
const sign=(x:number)=>Math.abs(x)<tiny?0:Math.sign(x);
const truncate=(q:number,d:number)=>Math.floor(Math.max(0,q)*10**d+1e-9)/10**d;
const round=(q:number)=>Math.round(q*1e10)/1e10;
export function planCopyAction(input:{
  state:CopyCoinState; whaleTargetQty:number; price:number; szDecimals:number;
  minimumNotional?:number; nearFlatFullClose?:boolean;
}):CopyProposal {
  const {state:s,whaleTargetQty:target,price,szDecimals:d}=input;
  const min=input.minimumNotional??LIVE_COPY_MIN_ORDER_NOTIONAL_USD;
  const none=(reason:string,desiredOwnQty=0,pendingNotional=0):CopyProposal=>({kind:'NONE',coin:s.coin,signedDelta:0,quantity:0,reduceOnly:false,desiredOwnQty,pendingNotional,reason});
  if(s.suspended)return none('MANUAL_OR_UNKNOWN_WRITE_SUSPENSION');
  if(s.pendingIntentId)return none('AWAITING_EXCHANGE_CONFIRMATION');
  if(!Number.isFinite(price)||price<=0||!Number.isFinite(target)||!Number.isFinite(s.scale)||s.scale<=0||!Number.isInteger(d)||d<0||d>8)return none('INVALID_INPUT');
  const desired=round(target*s.scale);
  const actual=s.confirmedOwnQty;
  const delta=round(desired-actual);
  const quantity=truncate(Math.abs(delta),d);
  const pendingNotional=Math.abs(delta)*price;
  if(sign(delta)===0)return none('SYNCED',desired,0);
  // A close to zero or a reversal is NOT equivalent to a new opening order.
  // The caller must close first and wait for confirmation before opening reverse.
  if(sign(actual)!==0 && (sign(desired)===0||sign(desired)!==sign(actual))) {
    const closeQty=truncate(Math.abs(actual),d);
    if(closeQty===0)return none('CLOSE_BELOW_PRECISION_REQUIRES_MANUAL_REVIEW',desired,pendingNotional);
    return {kind:'FULL_CLOSE',coin:s.coin,signedDelta:-actual,quantity:closeQty,reduceOnly:true,desiredOwnQty:desired,pendingNotional,reason:'TARGET_FLAT_OR_REVERSED'};
  }
  const increasing=sign(actual)===0||sign(delta)===sign(actual);
  // Small partial closes cannot generally pass the exchange's ~$10 notional
  // minimum at a $10.40 copied position. Accumulate them, but do not keep a
  // near-full position when the source has already reduced its exposure >=75%.
  // A single FULL_CLOSE reduce-only order replaces a sub-minimum partial only
  // when the current close quantity itself reaches the strategy minimum.
  if(input.nearFlatFullClose!==false && !increasing && sign(actual)!==0 && sign(desired)===sign(actual) &&
      Math.abs(desired)<=Math.abs(actual)*0.25+tiny &&
      Math.abs(actual)*price+tiny>=min){
    const closeQty=truncate(Math.abs(actual),d);
    if(closeQty>0)return {kind:'FULL_CLOSE',coin:s.coin,signedDelta:-sign(actual)*closeQty,
      quantity:closeQty,reduceOnly:true,desiredOwnQty:desired,pendingNotional,
      reason:'NEAR_FLAT_SOURCE_FULL_REDUCE'};
  }
  if(quantity===0||quantity*price+tiny<min)return none('ACCUMULATING_MICRO_DELTAS',desired,pendingNotional);
  if(!increasing && quantity>Math.abs(actual)+tiny)return none('CLOSE_EXCEEDS_CONFIRMED_POSITION',desired,pendingNotional);
  return {kind:sign(actual)===0?'OPEN':increasing?'ADD':'PARTIAL_CLOSE',coin:s.coin,
    signedDelta:round(sign(delta)*quantity),quantity,reduceOnly:!increasing,
    desiredOwnQty:desired,pendingNotional,reason:'EXECUTABLE_ACCUMULATED_DELTA'};
}
export function confirmCopyFill(state:CopyCoinState, signedFillQty:number, intentId:string):CopyCoinState {
  if(!intentId||state.pendingIntentId!==intentId)throw Error('INTENT_MISMATCH');
  if(!Number.isFinite(signedFillQty))throw Error('INVALID_FILL');
  return {...state,confirmedOwnQty:round(state.confirmedOwnQty+signedFillQty),pendingIntentId:null};
}
export function markManualClose(state:CopyCoinState):CopyCoinState {
  // Manual CLOSE stops recopying the same whale position until a fresh, separately
  // identified opening episode is observed and explicitly rearmed by the controller.
  return {...state,suspended:true,pendingIntentId:null};
}

}

// ===== SOURCE: live-copy-ledger-v2.3.ts =====
namespace M_live_copy_ledger_v2_3 {

/** LIVE COPY V2.3 Stage 3: durable intent ledger and conservative reconciliation.
 * Pure functions only. No trading is performed by importing this module.
 * All mutations must run in ONE serialized Durable Object and be persisted
 * before an exchange write. A pending/unknown write is NEVER retried blindly.
 */
export type IntentStatus = 'PREPARED'|'SUBMITTING'|'FILLED'|'PARTIAL'|'REJECTED'|'UNKNOWN'|'CANCELLED';
export type IntentKind = 'OPEN'|'ADD'|'PARTIAL_CLOSE'|'FULL_CLOSE'|'MANUAL_CLOSE';
export interface CopyIntent {
  id:string; coin:string; kind:IntentKind; side:'BUY'|'SELL'; reduceOnly:boolean;
  requestedQty:number; confirmedFillQty:number; status:IntentStatus;
  createdAt:number; updatedAt:number; sourceFillId:string; exchangeOid?:string;
  lastError?:string; clientOid?:string;
  makerTest?:boolean; makerPolicy?:string; makerOutcome?:'FILLED'|'PARTIAL'|'NO_FILL'|'OTHER_REJECTED';
  makerAveragePrice?:number; makerFeeUsd?:number; makerConfirmedAt?:number;
  fallbackConfirmedAt?:number; fallbackRejectDetail?:string;
  makerFallbackEnabled?:boolean; makerFallbackOf?:string; makerFallbackSkip?:string;
  sourceRecoveryQueuedAt?:number; sourceRecoveryFinishedAt?:number; sourceRecoveryOutcome?:string; sourceRecoveryReason?:string;
}
export interface LiveLedger {
  version:1; intents:Record<string,CopyIntent>;
  /** Signed quantities that were actually confirmed by the exchange. */
  confirmedByCoin:Record<string,number>;
  /** Manual close blocks recopy until a NEW flat-to-open whale episode. */
  suspendedCoins:Record<string,boolean>;
  /** Last-known exchange state. Do not use as a replacement for fresh reads. */
  lastReconciledAt:number|null;
}
export const emptyLiveLedger=():LiveLedger=>({version:1,intents:{},confirmedByCoin:{},suspendedCoins:{},lastReconciledAt:null});
const round=(v:number)=>Math.round(v*1e10)/1e10;
export const clientOidFor=(id:string)=>keccak256(bytesToHex(new TextEncoder().encode(id))).slice(0,34);
export function prepareIntent(ledger:LiveLedger, intent:Omit<CopyIntent,'status'|'confirmedFillQty'|'createdAt'|'updatedAt'>, now:number):LiveLedger {
  if (!Number.isFinite(now)||now<=0||!intent.id||!/^[A-Za-z0-9]{2,20}$/.test(intent.coin)||
      !Number.isFinite(intent.requestedQty)||intent.requestedQty<=0) throw Error('INVALID_INTENT');
  if(ledger.intents[intent.id])throw Error('DUPLICATE_INTENT_ID');
  if(ledger.suspendedCoins[intent.coin])throw Error('COIN_SUSPENDED');
  if(Object.values(ledger.intents).some(i=>i.coin===intent.coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status)))
    throw Error('UNRESOLVED_COIN_INTENT');
  return {...ledger,intents:{...ledger.intents,[intent.id]:{...intent,clientOid:clientOidFor(intent.id),status:'PREPARED',confirmedFillQty:0,createdAt:now,updatedAt:now}}};
}
export function markSubmitting(ledger:LiveLedger,id:string,now:number):LiveLedger {
  const old=ledger.intents[id];if(!old||old.status!=='PREPARED')throw Error('NOT_PREPARED');
  return {...ledger,intents:{...ledger.intents,[id]:{...old,status:'SUBMITTING',updatedAt:now}}};
}
/** Unknown outcomes must remain blocked until independently verified on Hyperliquid. */
export function markUnknown(ledger:LiveLedger,id:string,now:number,error:string):LiveLedger {
  const old=ledger.intents[id];if(!old||old.status!=='SUBMITTING')throw Error('NOT_SUBMITTING');
  return {...ledger,intents:{...ledger.intents,[id]:{...old,status:'UNKNOWN',lastError:error,updatedAt:now}}};
}
/** Call only with exchange-confirmed fill qty, never with a planned qty. */
export function recordExchangeFill(ledger:LiveLedger,id:string,filledQty:number,now:number,oid?:string):LiveLedger {
  const old=ledger.intents[id];
  if(!old||!['SUBMITTING','UNKNOWN','PARTIAL'].includes(old.status))throw Error('INVALID_FILL_STATE');
  if(!Number.isFinite(filledQty)||filledQty<=0||filledQty>old.requestedQty-old.confirmedFillQty+1e-9)
    throw Error('INVALID_CONFIRMED_QUANTITY');
  const total=round(old.confirmedFillQty+filledQty);
  const status:IntentStatus=total+1e-9>=old.requestedQty?'FILLED':'PARTIAL';
  const signed=old.side==='BUY'?filledQty:-filledQty;
  return {...ledger,
    confirmedByCoin:{...ledger.confirmedByCoin,[old.coin]:round((ledger.confirmedByCoin[old.coin]||0)+signed)},
    intents:{...ledger.intents,[id]:{...old,confirmedFillQty:total,status,updatedAt:now,exchangeOid:oid||old.exchangeOid}}};
}
export function markRejected(ledger:LiveLedger,id:string,now:number,reason:string):LiveLedger {
  const old=ledger.intents[id];if(!old||old.status!=='SUBMITTING')throw Error('INVALID_REJECTION_STATE');
  return {...ledger,intents:{...ledger.intents,[id]:{...old,status:'REJECTED',updatedAt:now,lastError:reason}}};
}
/** Refuse to run on a coin if the actual account position differs from our ledger.
 * This prevents touching pre-existing/manual positions on a shared wallet.
 */
export function assertPositionOwned(ledger:LiveLedger,coin:string,exchangeSignedQty:number,szDecimals:number):void {
  if(ledger.suspendedCoins[coin])throw Error('COIN_SUSPENDED');
  if(!Number.isFinite(exchangeSignedQty)||!Number.isInteger(szDecimals)||szDecimals<0||szDecimals>8)
    throw Error('INVALID_EXCHANGE_POSITION');
  const expected=ledger.confirmedByCoin[coin]||0;
  if(Math.abs(expected-exchangeSignedQty)>0.51*10**(-szDecimals))throw Error('POSITION_OWNERSHIP_MISMATCH');
  if(Object.values(ledger.intents).some(i=>i.coin===coin&&['SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status)))
    throw Error('PENDING_EXCHANGE_RECONCILIATION');
}
export function suspendCoin(ledger:LiveLedger,coin:string):LiveLedger {
  return {...ledger,suspendedCoins:{...ledger.suspendedCoins,[coin]:true}};
}

}

// ===== SOURCE: live-copy-settlement-v2.3.ts =====
namespace M_live_copy_settlement_v2_3 {
  type LiveLedger = M_live_copy_ledger_v2_3.LiveLedger;
  const recordExchangeFill = M_live_copy_ledger_v2_3.recordExchangeFill;
  const markRejected = M_live_copy_ledger_v2_3.markRejected;
  const markUnknown = M_live_copy_ledger_v2_3.markUnknown;
/** Stage 5: conservative exchange-result settlement for LIVE COPY.
 * Pure functions; NEVER sends an exchange order. A confirmed fill is not
 * inferred from HTTP 200, wallet delta, or an unverified client payload.
 */

export type ExchangeReceipt = {
  intentId:string; coin:string; status:string; executed:boolean;
  filledQty?:number; requestedQty?:number; oid?:number|string;
};
export type Settlement = {ledger:LiveLedger; outcome:'FILLED'|'PARTIAL'|'REJECTED'|'UNKNOWN'; reason:string};
const EPS=1e-9;
export function settleExchangeReceipt(ledger:LiveLedger, receipt:ExchangeReceipt, now:number):Settlement {
  const intent=ledger.intents[receipt.intentId];
  if (!intent || intent.coin!==receipt.coin) throw Error('RECEIPT_INTENT_MISMATCH');
  if (intent.status!=='SUBMITTING') throw Error('INTENT_NOT_SUBMITTING');
  if (!Number.isFinite(now)||now<=0) throw Error('INVALID_TIMESTAMP');
  if (receipt.status==='FILLED' && receipt.executed===true) {
    const qty=receipt.filledQty;
    if (typeof qty!=='number'||!Number.isFinite(qty)||qty<=0||qty>intent.requestedQty+EPS)
      throw Error('INVALID_EXCHANGE_FILL');
    if (receipt.requestedQty!==undefined && Math.abs(receipt.requestedQty-intent.requestedQty)>EPS)
      throw Error('REQUESTED_QUANTITY_MISMATCH');
    // The execution adapter must supply this receipt directly; never accept a browser-supplied receipt.
    const next=recordExchangeFill(ledger,intent.id,qty,now,receipt.oid===undefined?undefined:String(receipt.oid));
    // Hyperliquid IOC: an exchange-confirmed filled receipt is terminal, even
    // if it filled less than requested. The unfilled remainder is cancelled by
    // IOC semantics. Preserve ONLY the actual confirmed quantity in the ledger.
    // Leaving a terminal partial IOC as PARTIAL permanently blocked this coin.
    if(next.intents[intent.id].status==='PARTIAL'){
      next.intents[intent.id]={...next.intents[intent.id],status:'FILLED',
        lastError:'IOC_PARTIAL_FILL_REMAINDER_CANCELLED'};
    }
    return {ledger:next,outcome:'FILLED',reason:'EXCHANGE_CONFIRMED_TERMINAL_IOC_FILL'};
  }
  if (receipt.status==='REJECTED' && !receipt.executed) {
    return {ledger:markRejected(ledger,intent.id,now,'EXCHANGE_REJECTED'),outcome:'REJECTED',reason:'EXCHANGE_REJECTED'};
  }
  const uncertain=markUnknown(ledger,intent.id,now,'AMBIGUOUS_OR_UNFILLED_EXCHANGE_RESPONSE');
  if(receipt.oid!==undefined && receipt.oid!==null) uncertain.intents[intent.id].exchangeOid=String(receipt.oid);
  return {ledger:uncertain,outcome:'UNKNOWN',reason:'RECONCILE_BEFORE_RETRY'};
}

}

// ===== SOURCE: live-copy-bridge-v2.3-stage6.ts =====
namespace M_live_copy_bridge_v2_3_stage6 {
  const planCopyAction = M_live_copy_accumulator_v2_3.planCopyAction;
  type CopyCoinState = M_live_copy_accumulator_v2_3.CopyCoinState;
  type CopyProposal = M_live_copy_accumulator_v2_3.CopyProposal;
  const prepareIntent = M_live_copy_ledger_v2_3.prepareIntent;
  const markSubmitting = M_live_copy_ledger_v2_3.markSubmitting;
  type LiveLedger = M_live_copy_ledger_v2_3.LiveLedger;
  type CopyIntent = M_live_copy_ledger_v2_3.CopyIntent;
  const settleExchangeReceipt = M_live_copy_settlement_v2_3.settleExchangeReceipt;
  type ExchangeReceipt = M_live_copy_settlement_v2_3.ExchangeReceipt;
/** V2.3 Stage 6: atomic planning/ledger bridge (NO exchange writes).
 * Call only inside a serialized Durable Object. Persist returned state+ledger
 * together before an order is submitted. Never call this from a browser.
 */



export type BridgeResult={state:CopyCoinState;ledger:LiveLedger;proposal:CopyProposal;intent:CopyIntent|null};
const terminal=(status:string)=>status==='FILLED'||status==='REJECTED'||status==='CANCELLED';
const sideFor=(p:CopyProposal):'BUY'|'SELL'=>p.signedDelta>0?'BUY':'SELL';
export function planAndReserve(input:{state:CopyCoinState;ledger:LiveLedger;whaleTargetQty:number;price:number;szDecimals:number;sourceFillId:string;intentId:string;now:number;minimumNotional?:number;nearFlatFullClose?:boolean}):BridgeResult {
  const {state,ledger,sourceFillId,intentId,now}=input;
  if(!sourceFillId||!intentId||!Number.isFinite(now)||now<=0)throw Error('INVALID_EVENT_ID');
  if(ledger.suspendedCoins[state.coin]||state.suspended)throw Error('COIN_SUSPENDED');
  const expected=ledger.confirmedByCoin[state.coin]||0;
  if(Math.abs(expected-state.confirmedOwnQty)>1e-9)throw Error('LEDGER_STATE_MISMATCH');
  if(Object.values(ledger.intents).some(i=>i.coin===state.coin&&!terminal(i.status)))throw Error('UNRESOLVED_COIN_INTENT');
  const proposal=planCopyAction({state,whaleTargetQty:input.whaleTargetQty,price:input.price,szDecimals:input.szDecimals,minimumNotional:input.minimumNotional,nearFlatFullClose:input.nearFlatFullClose});
  if(proposal.kind==='NONE')return {state,ledger,proposal,intent:null};
  const nextLedger=prepareIntent(ledger,{id:intentId,coin:state.coin,kind:proposal.kind,side:sideFor(proposal),reduceOnly:proposal.reduceOnly,requestedQty:proposal.quantity,sourceFillId},now);
  return {state:{...state,pendingIntentId:intentId},ledger:nextLedger,proposal,intent:nextLedger.intents[intentId]};
}
export function beginSubmission(state:CopyCoinState,ledger:LiveLedger,intentId:string,now:number){
  if(state.pendingIntentId!==intentId)throw Error('INTENT_MISMATCH');
  return {state,ledger:markSubmitting(ledger,intentId,now)};
}
/** Only pass a receipt directly from the trusted exchange adapter, never a UI payload. */
export function applyTrustedReceipt(state:CopyCoinState,ledger:LiveLedger,receipt:ExchangeReceipt,now:number){
  if(state.pendingIntentId!==receipt.intentId)throw Error('INTENT_MISMATCH');
  const result=settleExchangeReceipt(ledger,receipt,now);
  const confirmed=result.ledger.confirmedByCoin[state.coin]||0;
  // IOC partial fills are unresolved until exchange reconciliation: do not re-enter.
  const release=result.outcome==='FILLED'||result.outcome==='REJECTED';
  return {state:{...state,confirmedOwnQty:confirmed,pendingIntentId:release?null:receipt.intentId,
    suspended:state.suspended||result.outcome==='UNKNOWN'},ledger:result.ledger,outcome:result.outcome};
}

}

// ===== SOURCE: live-copy-execution-v2.3.ts =====
namespace M_live_copy_execution_v2_3 {

/**
 * LIVE COPY V2.3 — isolated Hyperliquid execution adapter.
 * NOT connected to the watcher or dashboard yet. LIVE writes are gated by
 * LIVE_COPY_TRADING_ENABLED === 'true' and explicit caller authorization.
 * Use a Durable Object as the sole serialized caller. Never retry ambiguous writes.
 * Dependencies: viem, @msgpack/msgpack.
 */



const INFO = 'https://api.hyperliquid.xyz/info';
const EXCHANGE = 'https://api.hyperliquid.xyz/exchange';
const DEFAULT_MIN_NOTIONAL = LIVE_COPY_MIN_ORDER_NOTIONAL_USD; // strategy's conservative threshold, not exchange guarantee
const MAX_PRICE_DEVIATION = 0.0075;
const NONCE_LOCK = new Map<string, number>(); // worker-isolate only; DO must serialize requests
export interface LiveCopyEnv extends HLReadProxyEnv {
  HYPERLIQUID_API_PRIVATE_KEY?: string;
  HYPERLIQUID_MASTER_ACCOUNT?: string;
  LIVE_COPY_TRADING_ENABLED?: string;
  LIVE_COPY_LEVERAGE_VERIFIED?: string;
  LIVE_COPY_LEVERAGE_MODE?: string;
}
export type Direction = 'LONG' | 'SHORT';
export type LiveOrderIntent = {
  intentId: string; coin: string; direction: Direction; quantity: number;
  reduceOnly: boolean; referencePrice: number; marketClose?: boolean; postOnly?: boolean;
};
export type LiveResult = {
  ok: boolean; executed: boolean; status: string; coin: string;
  intentId: string; requestedQty?: number; filledQty?: number;
  averageFillPrice?: number; oid?: number | string; raw?: unknown;
};
const n = (x: unknown) => Number(x);
const validAddress = (x: string) => /^0x[0-9a-fA-F]{40}$/.test(x);
const keyFormat = (x: string) => /^0x[0-9a-fA-F]{64}$/.test(x);
const normalizeKey = (x?: string) => x ? (x.startsWith('0x') ? x : `0x${x}`) : '';
// Share the cooldown across the live-copy execution and controller HTTP paths.
let liveCopyRateUntil=0;
export function liveCopyRateDeadline(){return liveCopyRateUntil;}
export function restoreLiveCopyRateDeadline(until:number){if(Number.isFinite(until))liveCopyRateUntil=Math.max(liveCopyRateUntil,until);}
export async function guardedLiveCopyFetch(url:string,init:RequestInit,module:HLApiModule='TRADING',env:HLReadProxyEnv={}):Promise<Response>{
  if(Date.now()<liveCopyRateUntil)throw Error('HYPERLIQUID_HTTP_429:LOCAL_BACKOFF');
  const response=await (url===EXCHANGE?hlRoutedExchangeFetch(hlControllerMeter,module,url,init,env):hlRoutedReadFetch(hlControllerMeter,module,url,init,env));
  if(response.status===429){
    const retry=response.headers.get('Retry-After');
    const seconds=retry!==null?Number(retry):NaN;
    const retryAt=Number.isFinite(seconds)?Date.now()+Math.max(0,seconds)*1000:Date.parse(retry||'');
    liveCopyRateUntil=Math.max(liveCopyRateUntil,Date.now()+60_000,Number.isFinite(retryAt)?retryAt:0);
  }
  if(url===INFO&&hlReadProxyRoute(env)==='PROXY'&&response.headers.get('x-hl-proxy-origin')!=='hyperliquid'){
    throw Error(response.status===429?'HYPERLIQUID_HTTP_429:PROXY_OR_TUNNEL':'READ_PROXY_TRANSPORT_HTTP_'+response.status);
  }
  if(url===EXCHANGE&&hlWriteProxyRoute(env)==='PROXY'&&response.headers.get('x-hl-proxy-origin')!=='hyperliquid'){
    throw Error(response.status===429?'HYPERLIQUID_HTTP_429:WRITE_PROXY_OR_TUNNEL':'WRITE_PROXY_TRANSPORT_HTTP_'+response.status);
  }
  return response;
}
const post = async (url: string, body: unknown,module:HLApiModule='TRADING',env:HLReadProxyEnv={}) => {
  const r = await guardedLiveCopyFetch(url, { method: 'POST', headers: {'content-type':'application/json'}, body: JSON.stringify(body) },module,env);
  const raw = await r.text();
  let data: any; try { data = JSON.parse(raw); } catch { if(!r.ok)throw Error(`HYPERLIQUID_HTTP_${r.status}:${raw.slice(0,120)}`); throw Error(`NON_JSON_RESPONSE_${r.status}`); }
  if (!r.ok) throw Error(`HYPERLIQUID_HTTP_${r.status}:${JSON.stringify(data).slice(0,250)}`);
  return hlMeasureParsed(r,data);
};
const info = (body: unknown,module:HLApiModule='TRADING',env:HLReadProxyEnv={}) => post(INFO, body,module,env);
const decimalQty = (q: number, decimals: number) => {
  const factor = 10 ** decimals;
  return Math.floor((q + 1e-12) * factor) / factor;
};
function formatPrice(px: number, szDecimals: number): string {
  if (!Number.isFinite(px) || px <= 0) throw Error('INVALID_PRICE');
  // Hyperliquid perps: <=5 significant digits and <=(6-szDecimals) decimal places.
  const sig = Number(px.toPrecision(5));
  const decimals = Math.max(0, 6 - szDecimals);
  const factor = 10 ** decimals;
  return String(Math.round(sig * factor) / factor);
}
function u64be(v: bigint) {
  const bytes = new Uint8Array(8);
  for (let i=7;i>=0;i--) { bytes[i] = Number(v & 255n); v >>= 8n; }
  return bytes;
}
function nonceFor(wallet: string) {
  const now = Date.now(); const next = Math.max(now, (NONCE_LOCK.get(wallet) || 0) + 1);
  NONCE_LOCK.set(wallet, next); return next;
}
async function sendAction(action: Record<string,unknown>, key: `0x${string}`, master: string, env:LiveCopyEnv) {
  const account = privateKeyToAccount(key);
  const nonce = nonceFor(master);
  const hash = keccak256(concat([bytesToHex(encode(action)), bytesToHex(u64be(BigInt(nonce))), '0x00']));
  const domain = { chainId:1337, name:'Exchange', verifyingContract:'0x0000000000000000000000000000000000000000', version:'1' } as const;
  const types = { Agent:[{name:'source',type:'string'},{name:'connectionId',type:'bytes32'}] } as const;
  const message = {source:'a',connectionId:hash} as const;
  const signature = await account.signTypedData({domain,types,primaryType:'Agent',message});
  const recovered = await recoverTypedDataAddress({domain,types,primaryType:'Agent',message,signature});
  if (recovered.toLowerCase() !== account.address.toLowerCase()) throw Error('SIGNATURE_RECOVERY_FAILED');
  const hex = signature.slice(2);
  const rawV = parseInt(hex.slice(128,130),16);
  const sig = {r:`0x${hex.slice(0,64)}`,s:`0x${hex.slice(64,128)}`,v:rawV<27?rawV+27:rawV};
  // Never automatically retry: timeout can mean the order was accepted.
  return post(EXCHANGE, {action,nonce,signature:sig,vaultAddress:null},'TRADING',env);
}
// Metadata is independent of an account's positions. Cache it without caching
// clearinghouseState, which must remain fresh before every exchange write.
type MetaStorage={get<T>(key:string):Promise<T|undefined>;put(key:string,value:unknown):Promise<void>};
const SHARED_META_KEY='live_copy_v23_stage15_metadata_cache';
const SHARED_META_TTL=10*60_000;
let liveCopyMetaCache: {value:any; expiresAt:number}|null=null;
let liveCopyMetaInFlight: Promise<any>|null=null;
function validLiveCopyMeta(value:any):boolean{
  return Array.isArray(value?.universe)&&value.universe.length>0&&value.universe.every((a:any)=>
    typeof a?.name==='string'&&Number.isInteger(a.szDecimals)&&a.szDecimals>=0&&a.szDecimals<=8);
}
export async function cachedLiveCopyMeta(storage?:MetaStorage,module:HLApiModule='TRADING',env:HLReadProxyEnv={}):Promise<any>{
  if(liveCopyMetaCache && Date.now()<liveCopyMetaCache.expiresAt)return liveCopyMetaCache.value;
  if(!liveCopyMetaInFlight)liveCopyMetaInFlight=(async()=>{
    const stored=storage?await storage.get<{at:number;universe:any[]}>(SHARED_META_KEY):undefined;
    if(stored&&Date.now()-stored.at<SHARED_META_TTL&&Date.now()>=stored.at&&validLiveCopyMeta(stored)){
      liveCopyMetaCache={value:{universe:stored.universe},expiresAt:stored.at+SHARED_META_TTL};
      return liveCopyMetaCache.value;
    }
    const value=await info({type:'meta'},module,env);
    if(!validLiveCopyMeta(value))throw Error('META_INVALID_RESPONSE');
    const at=Date.now();
    if(storage)await storage.put(SHARED_META_KEY,{at,universe:value.universe});
    liveCopyMetaCache={value,expiresAt:at+SHARED_META_TTL};return value;
  })().finally(()=>{liveCopyMetaInFlight=null;});
  return liveCopyMetaInFlight;
}
export async function resolveCoinLeverage(coin:string,storage?:MetaStorage,env:HLReadProxyEnv={}):Promise<{preferredLeverage:number;maxLeverage:number;selectedLeverage:number}>{
  const meta=await cachedLiveCopyMeta(storage,'TRADING',env);
  const asset=(meta?.universe||[]).find((a:any)=>a?.name===coin);
  const maxLeverage=Number(asset?.maxLeverage);
  if(!Number.isFinite(maxLeverage)||maxLeverage<1)
    throw Error(`COIN_MAX_LEVERAGE_UNAVAILABLE:${coin}`);
  return {preferredLeverage:LIVE_COPY_PREFERRED_LEVERAGE,maxLeverage,
    selectedLeverage:Math.min(LIVE_COPY_PREFERRED_LEVERAGE,maxLeverage)};
}
export async function readLiveAccount(env: LiveCopyEnv,storage?:MetaStorage,module:HLApiModule='TRADING') {
  const master = env.HYPERLIQUID_MASTER_ACCOUNT?.trim() || '';
  if (!validAddress(master)) throw Error('MASTER_ACCOUNT_NOT_CONFIGURED');
  const meta=await cachedLiveCopyMeta(storage,module,env);
  const state=await info({type:'clearinghouseState',user:master},module,env);
  if(!Array.isArray(state?.assetPositions)||!Array.isArray(meta?.universe)||!meta.universe.length||state.assetPositions.some((e:any)=>!e?.position||typeof e.position.coin!=='string'||e.position.szi===null||e.position.szi===''||!Number.isFinite(Number(e.position.szi))))throw Error('INVALID_ACCOUNT_SNAPSHOT');
  const positions = state.assetPositions.map((entry:any) => {
    const p = entry.position || {};
    return {coin:p.coin, qty:n(p.szi), entry:n(p.entryPx), unrealized:n(p.unrealizedPnl),
      marginUsed:n(p.marginUsed), leverage:p.leverage, liquidationPx:p.liquidationPx};
  }).filter((p:any)=>Number.isFinite(p.qty) && p.qty!==0);
  return {ok:true, mode:'READ_ONLY', masterAccount:master,
    accountValue:n(state.marginSummary?.accountValue), withdrawable:n(state.withdrawable),
    totalMarginUsed:n(state.marginSummary?.totalMarginUsed), positions,
    assetMeta:(meta.universe||[]).map((a:any,i:number)=>({coin:a.name,assetId:i,szDecimals:a.szDecimals,maxLeverage:a.maxLeverage}))};
}
export async function executeLiveIoc(env: LiveCopyEnv, intent: LiveOrderIntent, precheckedAccount?: Awaited<ReturnType<typeof readLiveAccount>>): Promise<LiveResult> {
  const base = {ok:false,executed:false,status:'REJECTED',coin:intent.coin,intentId:intent.intentId};
  if (env.LIVE_COPY_TRADING_ENABLED !== 'true') return {...base,status:'REJECTED'};
  const key = normalizeKey(env.HYPERLIQUID_API_PRIVATE_KEY);
  const master = env.HYPERLIQUID_MASTER_ACCOUNT?.trim() || '';
  if (!keyFormat(key) || !validAddress(master)) return {...base,status:'REJECTED'};
  if (!intent.intentId || !/^[A-Za-z0-9]{2,20}$/.test(intent.coin) ||
      !['LONG','SHORT'].includes(intent.direction) || !Number.isFinite(intent.quantity) ||
      intent.quantity<=0 || !Number.isFinite(intent.referencePrice) || intent.referencePrice<=0)
    return {...base,status:'REJECTED'};
  // An account snapshot checked in the same serialized Durable Object event may be reused.
  // Manual orders and reversal second legs still fetch fresh exchange positions.
  const snapshot = precheckedAccount ?? await readLiveAccount(env);
  const asset = snapshot.assetMeta.find((a:any)=>a.coin===intent.coin);
  if (!asset) return {...base,status:'REJECTED'};
  const qty = decimalQty(intent.quantity, asset.szDecimals);
  if (!(qty>0)) return {...base,status:'REJECTED'};
  const pos = snapshot.positions.find((p:any)=>p.coin===intent.coin);
  const current = pos?.qty || 0;
  const buy = intent.reduceOnly ? current < 0 : intent.direction === 'LONG';
  if (intent.reduceOnly) {
    if (current===0) return {...base,status:'REJECTED'};
    if (qty > Math.abs(current)+1e-10) return {...base,status:'REJECTED'};
  } else if (current!==0 && Math.sign(current)!==(buy?1:-1)) {
    return {...base,status:'REJECTED'};
  }
  // Verify or configure leverage using the exchange itself. An environment flag alone
  // is NOT evidence of the leverage actually configured on Hyperliquid.
  // Do not change leverage for reduce-only orders (closing should remain possible).
  if (!intent.reduceOnly) {
    if (env.LIVE_COPY_LEVERAGE_VERIFIED !== 'true') return {...base,status:'REJECTED'};
    if (env.LIVE_COPY_LEVERAGE_MODE !== LIVE_COPY_LEVERAGE_MODE) return {...base,status:'REJECTED'};
    const coinMaxLeverage=Number(asset.maxLeverage);
    if (!Number.isFinite(coinMaxLeverage)||coinMaxLeverage<1) return {...base,status:'REJECTED',raw:'COIN_MAX_LEVERAGE_UNAVAILABLE'};
    const selectedLeverage=Math.min(LIVE_COPY_PREFERRED_LEVERAGE,coinMaxLeverage);
    // Configure the lower of our preferred leverage and the exchange max for this coin.
    // Exchange confirms this action before any opening/add order is submitted.
    const verifiedExisting=!!pos&&Number(pos.leverage?.value)===selectedLeverage&&pos.leverage?.type===LIVE_COPY_LEVERAGE_MODE;
    if(!verifiedExisting){
    let leverageResponse:any;
    try {
      leverageResponse = await sendAction({type:'updateLeverage',asset:asset.assetId,isCross:LIVE_COPY_LEVERAGE_MODE==='cross',leverage:selectedLeverage},key as `0x${string}`,master,env);
    } catch (error) {
      return {...base,status:'REJECTED',raw:String(error)};
    }
    if (leverageResponse?.status !== 'ok' || leverageResponse?.response?.type !== 'default')
      return {...base,status:'REJECTED',raw:leverageResponse};
    }
  }
  const px = n(intent.referencePrice);
  if (!intent.reduceOnly && qty*px < DEFAULT_MIN_NOTIONAL) return {...base,status:'REJECTED'};
  // IOC price bound relative to the supplied *fresh* reference price.
  // Caller must verify reference freshness and use an account-level serialized executor.
  // Full-position market-close equivalent: a bounded aggressive IOC, never a resting order.
  // Use 2% maximum price deviation on this safety path; ordinary orders remain 0.75%.
  if(intent.marketClose && (!intent.reduceOnly || Math.abs(qty-Math.abs(current))>0.1*10**(-asset.szDecimals)))
    return {...base,status:'REJECTED',raw:'MARKET_CLOSE_MUST_REDUCE_ENTIRE_VERIFIED_POSITION'};
  // Maker pilot uses the already-read mid; ALO itself enforces passive execution.
  // No extra book read or repricing loop. Never change the dedicated close path.
  if(intent.postOnly&&intent.marketClose)return {...base,status:'REJECTED',raw:'MAKER_MARKET_CLOSE_DISABLED'};
  const deviation=intent.marketClose?0.02:MAX_PRICE_DEVIATION;
  const limitPx = n(formatPrice(intent.postOnly?px*(buy?0.9999:1.0001):px*(buy?(1+deviation):(1-deviation)),asset.szDecimals));
  if(intent.postOnly&&(!Number.isFinite(limitPx)||qty*limitPx<10||
      (!intent.reduceOnly&&(Math.abs(current)+qty)*Math.max(px,limitPx)>LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD+1e-8)))
    return {...base,status:'REJECTED',raw:'MAKER_PRICE_NOTIONAL_PRECHECK'};
  // Canonical decimal wire values: sign exactly the strings sent to the exchange.
  const canonicalDecimal = (value:number, decimals:number) => {
    const fixed=value.toFixed(decimals);
    return fixed.includes('.') ? fixed.replace(/0+$/, '').replace(/\.$/, '') : fixed;
  };
  const wirePrice=canonicalDecimal(limitPx,Math.max(0,6-asset.szDecimals));
  const wireSize=canonicalDecimal(qty,asset.szDecimals);
  if(!/^[0-9]+(?:\.[0-9]+)?$/.test(wirePrice)||!Number(wirePrice)||
     !/^[0-9]+(?:\.[0-9]+)?$/.test(wireSize)||!Number(wireSize))
    return {...base,status:'REJECTED',raw:'INVALID_CANONICAL_ORDER_DECIMAL'};
  const action = {type:'order',orders:[{a:asset.assetId,b:buy,p:wirePrice,s:wireSize,r:intent.reduceOnly,t:{limit:{tif:intent.postOnly?'Alo':'Ioc'}},c:M_live_copy_ledger_v2_3.clientOidFor(intent.intentId)}],grouping:'na'};
  let result:any;
  try { result = await sendAction(action,key as `0x${string}`,master,env); }
  catch (e) { return {...base,status:'UNKNOWN_WRITE_OUTCOME_CHECK_EXCHANGE_BEFORE_RETRY',raw:String(e)}; }
  const item = result?.response?.data?.statuses?.[0];
  if (item?.filled) return {ok:true,executed:true,status:'FILLED',coin:intent.coin,intentId:intent.intentId,
    requestedQty:qty,filledQty:n(item.filled.totalSz),averageFillPrice:n(item.filled.avgPx),oid:item.filled.oid,raw:result};
  if (item?.resting) return {...base,status:intent.postOnly?'MAKER_RESTING':'UNEXPECTED_RESTING_ORDER',oid:item.resting.oid,raw:result};
  // Documented deterministic pre-validation rejections may be returned at the batch level.
  // A transport failure, HTTP 429 or an unfamiliar response is NOT a definitive reject.
  const definiteBatchReject=result?.status==='err' && typeof result.response==='string' &&
    /^(?:Order must have minimum value of \$10|Insufficient margin to place order|Reduce only order would increase position|Order could not immediately match|No liquidity available for market order|Price must be divisible by tick size|Order price too far from oracle|Post only order would have immediately matched)(?:[,. :]|$)/i.test(result.response);
  const walletReject=result?.status==='err' && typeof result.response==='string' &&
    /^User or API Wallet 0x[0-9a-f]{40} does not exist\.?$/i.test(result.response.trim());
  // The returned address may be a recovered signer from a noncanonical payload.
  // Diagnose without exposing private keys or changing the configured wallet.
  const raw=walletReject?{...result,signer_diagnostic:{configured_api_wallet:privateKeyToAccount(key as `0x${string}`).address,
    returned_wallet:result.response.match(/0x[0-9a-f]{40}/i)?.[0],wire_price:wirePrice,wire_size:wireSize}}:result;
  return {...base,status:(typeof item?.error==='string'||definiteBatchReject||walletReject)?'REJECTED':'UNKNOWN_EXCHANGE_STATUS',raw};
}

// Cancel ONLY our journaled cloid. No cancel-all, no new exposure, even during STOP.
export async function cancelJournaledMaker(env:LiveCopyEnv, assetId:number, cloid:string){
  const key=normalizeKey(env.HYPERLIQUID_API_PRIVATE_KEY), master=env.HYPERLIQUID_MASTER_ACCOUNT?.trim()||'';
  if(!keyFormat(key)||!validAddress(master)||!Number.isInteger(assetId)||assetId<0||!/^0x[0-9a-f]{32}$/i.test(cloid))
    throw Error('MAKER_CANCEL_INVALID_IDENTITY');
  return sendAction({type:'cancelByCloid',cancels:[{asset:assetId,cloid}]},key as `0x${string}`,master,env);
}
export async function makerInfo(body:unknown,env:HLReadProxyEnv={}){return info(body,'TRADING',env);}

}

// ===== SOURCE: live-copy-reconciliation-v2.3.ts =====
namespace M_live_copy_reconciliation_v2_3 {
  type LiveLedger = M_live_copy_ledger_v2_3.LiveLedger;
/** Stage 4: read-only reconciliation of LIVE COPY ledger against Hyperliquid.
 * Never adopts pre-existing positions, never assumes an order filled from a balance change.
 */

export type ExchangePosition = { coin:string; qty:number };
export type ExchangeAsset = { coin:string; szDecimals:number };
export type ReconciliationRow = { coin:string; expectedQty:number; exchangeQty:number; differenceQty:number; status:'MATCH'|'MISMATCH'|'UNRESOLVED_INTENT'|'UNKNOWN_ASSET'|'UNOWNED_POSITION' };
export type ReconciliationReport = { safeToTrade:boolean; rows:ReconciliationRow[]; blockers:string[] };
export function reconcileCopyLedger(ledger:LiveLedger, positions:ExchangePosition[], assets:ExchangeAsset[]):ReconciliationReport {
  const pos=new Map(positions.map(p=>[p.coin,p.qty]));
  const meta=new Map(assets.map(a=>[a.coin,a.szDecimals]));
  const coins=new Set([...Object.keys(ledger.confirmedByCoin),...pos.keys(),...Object.values(ledger.intents).map(i=>i.coin)]);
  const rows:ReconciliationRow[]=[];const blockers:string[]=[];
  for(const coin of [...coins].sort()){
    const expected=ledger.confirmedByCoin[coin]||0, actual=pos.get(coin)||0;
    const d=meta.get(coin);
    const unresolved=Object.values(ledger.intents).some(i=>i.coin===coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
    let status:ReconciliationRow['status'];
    if(d===undefined||!Number.isInteger(d)||d<0||d>8)status='UNKNOWN_ASSET';
    else if(unresolved)status='UNRESOLVED_INTENT';
    else if(expected===0&&actual!==0)status='UNOWNED_POSITION';
    else if(Math.abs(expected-actual)>0.51*10**(-d))status='MISMATCH';
    else status='MATCH';
    rows.push({coin,expectedQty:expected,exchangeQty:actual,differenceQty:actual-expected,status});
    if(status!=='MATCH')blockers.push(`${coin}:${status}`);
  }
  return {safeToTrade:blockers.length===0,rows,blockers};
}

}

// ===== SOURCE: live-copy-manual-close-v2.3-stage12.ts =====
namespace M_live_copy_manual_close_v2_3_stage12 {
  const assertPositionOwned = M_live_copy_ledger_v2_3.assertPositionOwned;
  const markSubmitting = M_live_copy_ledger_v2_3.markSubmitting;
  const markUnknown = M_live_copy_ledger_v2_3.markUnknown;
  const prepareIntent = M_live_copy_ledger_v2_3.prepareIntent;
  type LiveLedger = M_live_copy_ledger_v2_3.LiveLedger;
  const settleExchangeReceipt = M_live_copy_settlement_v2_3.settleExchangeReceipt;
/** Stage 12 — manual-close command engine. No UI-provided position sizes trusted.
 * Must be called by the SINGLE serialized Durable Object; persist the ledger
 * at each transition before an external exchange write. LIVE remains disabled
 * until the controller routes are integrated and audited.
 */


export type ExchangePosition={coin:string;qty:number;szDecimals:number;markPrice:number};
export type CloseAdapter={
  positions():Promise<ExchangePosition[]>;
  execute(input:{intentId:string;coin:string;direction:'LONG'|'SHORT';quantity:number;reduceOnly:true;referencePrice:number}):Promise<{status:string;executed:boolean;filledQty?:number;requestedQty?:number;oid?:string|number}>;
};
export type LedgerStore={load():Promise<LiveLedger>;save(value:LiveLedger):Promise<void>};
export type CloseResult={coin:string;status:string;intentId?:string;filledQty?:number;reason?:string};
const safeCoin=(s:string)=>/^[A-Za-z0-9]{2,20}$/.test(s);
const quantize=(q:number,d:number)=>Math.floor((q+1e-12)*10**d)/10**d;
/** Must be invoked after STOP is durably saved. One call at a time per DO. */
export async function closeOwnedPosition(input:{coin:string;store:LedgerStore;exchange:CloseAdapter;commandId:string;now?:()=>number}):Promise<CloseResult>{
  const {coin,store,exchange,commandId}=input;const now=input.now||Date.now;
  if(!safeCoin(coin)||!/^[-A-Za-z0-9_:]{8,150}$/.test(commandId))throw Error('INVALID_CLOSE_COMMAND');
  const id=`MANUAL:${commandId}:${coin}`;
  let ledger=await store.load();
  const existing=ledger.intents[id];
  if(existing)return {coin,status:existing.status,intentId:id,reason:'EXISTING_COMMAND_NO_RESUBMIT'};
  if(Object.values(ledger.intents).some(i=>i.coin===coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status)))
    return {coin,status:'BLOCKED',reason:'UNRESOLVED_INTENT'};
  const positions=await exchange.positions();
  const p=positions.find(x=>x.coin===coin);
  if(!p||!Number.isFinite(p.qty)||p.qty===0){
    if(Math.abs(ledger.confirmedByCoin[coin]||0)>1e-9)throw Error('LEDGER_EXCHANGE_POSITION_MISMATCH');
    return {coin,status:'NO_POSITION'};
  }
  if(!Number.isFinite(p.markPrice)||p.markPrice<=0||!Number.isInteger(p.szDecimals)||p.szDecimals<0||p.szDecimals>8)throw Error('INVALID_EXCHANGE_METADATA');
  assertPositionOwned(ledger,coin,p.qty,p.szDecimals);
  const quantity=quantize(Math.abs(p.qty),p.szDecimals);
  if(quantity<=0)throw Error('QUANTITY_BELOW_PRECISION');
  ledger=prepareIntent(ledger,{id,coin,kind:'MANUAL_CLOSE',side:p.qty>0?'SELL':'BUY',reduceOnly:true,requestedQty:quantity,sourceFillId:`manual:${commandId}`},now());
  await store.save(ledger); // durable reservation BEFORE the write
  ledger=markSubmitting(ledger,id,now());
  await store.save(ledger); // persist SUBMITTING BEFORE the write
  let receipt:{status:string;executed:boolean;filledQty?:number;requestedQty?:number;oid?:string|number};
  try{
    receipt=await exchange.execute({intentId:id,coin,direction:p.qty>0?'LONG':'SHORT',quantity,reduceOnly:true,referencePrice:p.markPrice});
  }catch(error){
    ledger=markUnknown(ledger,id,now(),`WRITE_OUTCOME_UNKNOWN:${String(error).slice(0,100)}`);
    await store.save(ledger);
    return {coin,status:'UNKNOWN',intentId:id,reason:'VERIFY_EXCHANGE_BEFORE_ANY_RETRY'};
  }
  const result=settleExchangeReceipt(ledger,{intentId:id,coin,...receipt},now());
  ledger=result.ledger;
  // Manual CLOSE suspends re-copying until a new, explicit whale episode.
  // Even a rejected close must not cause an immediate automated re-open.
  ledger={...ledger,suspendedCoins:{...ledger.suspendedCoins,[coin]:true}};
  await store.save(ledger);
  return {coin,status:result.outcome,intentId:id,filledQty:receipt.filledQty,reason:result.reason};
}
/** Never issue parallel close orders. Caller must first STOP auto-copy. */
export async function closeAllOwned(input:{store:LedgerStore;exchange:CloseAdapter;commandId:string;now?:()=>number}){
  const positions=await input.exchange.positions();
  const results:CloseResult[]=[];
  for(const p of positions){
    const ledger=await input.store.load();
    if(!Object.prototype.hasOwnProperty.call(ledger.confirmedByCoin,p.coin)){
      results.push({coin:p.coin,status:'SKIPPED',reason:'NOT_OWNED_BY_LIVE_COPY'});continue;
    }
    try{results.push(await closeOwnedPosition({...input,coin:p.coin}));}
    catch(e){results.push({coin:p.coin,status:'BLOCKED',reason:String(e)});}
  }
  return {results,allConfirmedClosed:results.every(x=>x.status==='FILLED'||x.status==='NO_POSITION')};
}

}

// ===== SOURCE: live-copy-controller-v2.3-stage14.ts =====
namespace M_live_copy_controller_v2_3_stage14 {
  const planCopyAction = M_live_copy_accumulator_v2_3.planCopyAction;
  type CopyCoinState = M_live_copy_accumulator_v2_3.CopyCoinState;
  const planAndReserve = M_live_copy_bridge_v2_3_stage6.planAndReserve;
  const beginSubmission = M_live_copy_bridge_v2_3_stage6.beginSubmission;
  const applyTrustedReceipt = M_live_copy_bridge_v2_3_stage6.applyTrustedReceipt;
  const assertPositionOwned = M_live_copy_ledger_v2_3.assertPositionOwned;
  const markUnknown = M_live_copy_ledger_v2_3.markUnknown;
  const emptyLiveLedger = M_live_copy_ledger_v2_3.emptyLiveLedger;
  type LiveLedger = M_live_copy_ledger_v2_3.LiveLedger;
  const readLiveAccount = M_live_copy_execution_v2_3.readLiveAccount;
  const executeLiveIoc = M_live_copy_execution_v2_3.executeLiveIoc;
  type LiveCopyEnv = M_live_copy_execution_v2_3.LiveCopyEnv;
  const closeOwnedPosition = M_live_copy_manual_close_v2_3_stage12.closeOwnedPosition;
  const closeAllOwned = M_live_copy_manual_close_v2_3_stage12.closeAllOwned;
  type CloseAdapter = M_live_copy_manual_close_v2_3_stage12.CloseAdapter;
  const reconcileCopyLedger = M_live_copy_reconciliation_v2_3.reconcileCopyLedger;
/** V2.3 Stage 7 — integrated Durable Object controller, SAFE DRY RUN.
 * Uses V2.3 accumulator and ledger, but NEVER submits exchange orders.
 * Does not mutate the existing V2.2 virtual simulations.
 */







type Env=LiveCopyEnv & {LIVE_COPY_AUTO_EXECUTION_ENABLED?:string;LIVE_COPY_ADMIN_TOKEN?:string;DB?:{prepare(sql:string):{bind(...args:any[]):{first<T>():Promise<T|null>;all<T>():Promise<{results:T[]}>}}}};
type Storage={get<T>(key:string):Promise<T|undefined>;put(key:string,value:unknown):Promise<void>;setAlarm?(when:number):Promise<void>;deleteAlarm?():Promise<void>};
type State={storage:Storage};
type Coin=CopyCoinState & {lastWhaleTarget:number;lastPrice:number;lastEventAt:number;episode:number;needsSourceRebase?:boolean};
type Snapshot={version:2;mode:'STOPPED'|'RUNNING';startedAt:number|null;coins:Record<string,Coin>;seen:Record<string,number>;recent:{at:number;kind:string;coin?:string;detail?:string}[]};
const KEY='live_copy_v23_stage7';
const fresh=():Snapshot=>({version:2,mode:'STOPPED',startedAt:null,coins:{},seen:{},recent:[]});
const json=(v:unknown,status=200)=>new Response(JSON.stringify(v),{status,headers:{'content-type':'application/json','cache-control':'no-store'}});
const finite=(v:unknown)=>typeof v==='number'&&Number.isFinite(v);
const round=(n:number)=>Math.round(n*1e10)/1e10;
export class LiveCopyControllerStage7 {
  constructor(private state:State,private env:Env){}
  private async load(){return await this.state.storage.get<Snapshot>(KEY)||fresh();}
  private async save(s:Snapshot){await this.state.storage.put(KEY,s);}
  private audit(s:Snapshot,kind:string,coin?:string,detail?:string){s.recent.unshift({at:Date.now(),kind,coin,detail});s.recent=s.recent.slice(0,100);}
  // Alarms are serialized by the Durable Object. Never overwrite fresh state from /sync.
  async alarm():Promise<void>{
    const s=await this.load();
    if(s.mode!=='RUNNING')return;
    try{
      const response=await this.fetch(new Request('https://live-copy.internal/sync',{
        method:'POST',headers:{authorization:`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`,'content-type':'application/json'},body:'{}'
      }));
      const result:any=await response.json();
      if(!response.ok){
        const latest=await this.load();this.audit(latest,'AUTO_SYNC_ERROR',undefined,JSON.stringify(result).slice(0,240));
        latest.mode='STOPPED';await this.save(latest);return;
      }
      const latest=await this.load();
      this.audit(latest,'AUTO_SYNC_OK',undefined,`processed=${result.processed||0} ignored=${result.ignored||0}`);
      await this.save(latest);
    }catch(error){
      const latest=await this.load();this.audit(latest,'AUTO_SYNC_EXCEPTION',undefined,String(error).slice(0,240));
      latest.mode='STOPPED';await this.save(latest);return;
    }
    if((await this.load()).mode==='RUNNING'&&this.state.storage.setAlarm)await this.state.storage.setAlarm(Date.now()+5000);
  }
  private async ledger(){return await this.state.storage.get<LiveLedger>('live_copy_v23_ledger')||emptyLiveLedger();}
  private liveEnabled(){return this.env.LIVE_COPY_TRADING_ENABLED==='true'&&this.env.LIVE_COPY_AUTO_EXECUTION_ENABLED==='true';}
  private async halt(reason:string,coin?:string){const s=await this.load();s.mode='STOPPED';this.audit(s,'LIVE_HALTED',coin,reason);await this.save(s);if(this.state.storage.deleteAlarm)await this.state.storage.deleteAlarm();}
  async fetch(request:Request):Promise<Response>{
    if(!this.env.LIVE_COPY_ADMIN_TOKEN||request.headers.get('authorization')!==`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`)return json({ok:false,error:'UNAUTHORIZED'},401);
    const path=new URL(request.url).pathname;
    const s=await this.load();
    if(request.method==='GET'&&path==='/status')return json({ok:true,version:'V2.3_STAGE_14_AUTO_EXECUTION_GATED',mode:s.mode,auto_sync_enabled:s.mode==='RUNNING',poll_interval_seconds:5,live_execution_wired:true,manual_close_wired:true,manual_close_enabled:this.env.LIVE_COPY_TRADING_ENABLED==='true'&&(this.env as any).LIVE_COPY_MANUAL_CLOSE_ENABLED==='true',trading_enabled:this.liveEnabled()&&s.mode==='RUNNING',auto_execution_configured:this.liveEnabled(),started_at:s.startedAt,coins:Object.values(s.coins),recent:s.recent,processed_event_ids:Object.keys(s.seen).length,ledger_intents:Object.keys((await this.ledger()).intents).length});
    if(request.method!=='POST')return json({ok:false,error:'NOT_FOUND'},404);
    let body:any={};try{body=await request.json();}catch{return json({ok:false,error:'INVALID_JSON'},400);}
    if(path==='/stop'){s.mode='STOPPED';this.audit(s,'STOP');await this.save(s);if(this.state.storage.deleteAlarm)await this.state.storage.deleteAlarm();return json({ok:true,mode:s.mode,positions_untouched:true});}
    if(path==='/start'){if(this.liveEnabled()&&body.confirm!=='START_REAL_HYPERLIQUID_COPY')return json({ok:false,error:'EXPLICIT_LIVE_CONFIRMATION_REQUIRED'},409);if(this.liveEnabled()){try{await hlWriteProxyPreflight(this.env);const account=await readLiveAccount(this.env);const ledger=await this.ledger();const report=reconcileCopyLedger(ledger,account.positions,account.assetMeta);if(!report.safeToTrade)return json({ok:false,error:'PRE_START_RECONCILIATION_BLOCKED',report},409);}catch(e){return json({ok:false,error:'PRE_START_ACCOUNT_CHECK_FAILED',detail:String(e)},409);}}if(!this.state.storage.setAlarm)return json({ok:false,error:'ALARM_STORAGE_UNAVAILABLE'},503);s.mode='RUNNING';s.startedAt=Date.now();this.audit(s,this.liveEnabled()?'START_AUTO_SYNC_LIVE':'START_AUTO_SYNC_DRY_RUN');await this.save(s);await this.state.storage.setAlarm(Date.now()+1000);return json({ok:true,mode:s.mode,trading_enabled:this.liveEnabled()});}
    if(path==='/sync'){
      if(s.mode!=='RUNNING')return json({ok:false,error:'STOPPED'},409);
      if(!this.env.DB)return json({ok:false,error:'DB_BINDING_MISSING'},503);
      type Cursor={session:string;rowid:number};
      let cursor=await this.state.storage.get<Cursor>('live_copy_v23_d1_cursor');
      // The first sync is intentionally anchored to the most recent row.
      // Never retroactively trade fills from before LIVE START.
      if(!cursor){
        const last=await this.env.DB.prepare('SELECT session_id AS session, rowid FROM mc_watch_events ORDER BY rowid DESC LIMIT 1').bind().first<Cursor>();
        cursor={session:last?.session||'',rowid:last?.rowid||0};
        await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
        return json({ok:true,bootstrapped:true,session:cursor.session,rowid:cursor.rowid,processed:0,trading_enabled:this.liveEnabled()});
      }
      const rows=await this.env.DB.prepare('SELECT rowid,session_id,fill_id,at,coin,payload FROM mc_watch_events WHERE rowid>? ORDER BY rowid ASC LIMIT 100').bind(cursor.rowid).all<{rowid:number;session_id:string;fill_id:string;at:number;coin:string;payload:string}>();
      const metadata=await (async()=>{try{const r=await hlLegacyReadFetch(hlControllerMeter,'LEGACY','https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'meta'})},this.env);if(!r.ok)throw Error('META_HTTP_'+r.status);return await r.json() as any;}catch{return null;}})();
      if(!metadata?.universe)return json({ok:false,error:'METADATA_UNAVAILABLE',cursor},503);
      const precisions=new Map<string,number>(metadata.universe.map((a:any)=>[a.name,a.szDecimals]));
      let processed=0,ignored=0;let failure:any=null;
      for(const row of rows.results||[]){
        // A changed watcher session must not be spliced into the old target chain.
        if(cursor.session && row.session_id!==cursor.session){failure={error:'WATCHER_SESSION_CHANGED_REQUIRES_REARM',rowid:row.rowid};break;}
        let e:any;try{e=JSON.parse(row.payload);}catch{failure={error:'BAD_SOURCE_PAYLOAD',rowid:row.rowid};break;}
        const decimals=precisions.get(row.coin);
        if(decimals===undefined){failure={error:'UNKNOWN_ASSET_PRECISION',coin:row.coin,rowid:row.rowid};break;}
        const event={coin:row.coin,fill_id:row.fill_id,whale_before_qty:e.target_before,whale_target_qty:e.target_after,price:e.price,sz_decimals:decimals,time:row.at};
        const response=await this.fetch(new Request('https://live-copy.internal/event',{method:'POST',headers:{authorization:`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`,'content-type':'application/json'},body:JSON.stringify(event)}));
        const result:any=await response.json();
        if(!response.ok){failure={error:'EVENT_REJECTED',rowid:row.rowid,coin:row.coin,detail:result};break;}
        if(result.ignored)ignored++;else processed++;
        cursor={session:row.session_id,rowid:row.rowid};
        // Commit after each processed event to avoid skipping events on crash.
        await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
      }
      return json({ok:!failure,trading_enabled:this.liveEnabled(),processed,ignored,cursor,failure,has_more:(rows.results||[]).length===100},failure?409:200);
    }
    if(path==='/reconcile'){
      try{const account=await readLiveAccount(this.env);const report=reconcileCopyLedger(await this.ledger(),account.positions,account.assetMeta);this.audit(s,report.safeToTrade?'RECONCILE_OK':'RECONCILE_BLOCKED');await this.save(s);return json({ok:true,read_only:true,...report});}
      catch(e){return json({ok:false,error:'ACCOUNT_READ_FAILED',detail:String(e)},503);}
    }
    if(path==='/account'){
      try { const account=await readLiveAccount(this.env);return json({ok:true,account}); }
      catch(e){return json({ok:false,error:'ACCOUNT_READ_FAILED',detail:String(e)},503);}
    }
    if(path==='/close'||path==='/close-all'){
      // Close commands are independent of auto-sync, but require STOP persisted first.
      // This explicit second flag prevents accidental live writes on deployment.
      if(s.mode!=='STOPPED')return json({ok:false,error:'STOP_REQUIRED_BEFORE_MANUAL_CLOSE'},409);
      if(this.env.LIVE_COPY_TRADING_ENABLED!=='true'||(this.env as any).LIVE_COPY_MANUAL_CLOSE_ENABLED!=='true')
        return json({ok:false,error:'LIVE_MANUAL_CLOSE_DISABLED',positions_untouched:true},409);
      if(body.confirm!=='CLOSE_REAL_HYPERLIQUID_POSITION')return json({ok:false,error:'EXPLICIT_CONFIRMATION_REQUIRED'},400);
      const commandId=body.command_id;
      if(typeof commandId!=='string'||!/^[-A-Za-z0-9_:]{8,150}$/.test(commandId))return json({ok:false,error:'INVALID_COMMAND_ID'},400);
      const store={load:()=>this.ledger(),save:(v:LiveLedger)=>this.state.storage.put('live_copy_v23_ledger',v)};
      const exchange:CloseAdapter={
        positions:async()=>[],
        execute:async(i)=>{
          const r=await executeLiveIoc(this.env,i);
          return {status:r.status,executed:r.executed,filledQty:r.filledQty,requestedQty:r.requestedQty,oid:r.oid};
        }
      };
      // Fetch fresh mark prices from exchange; entry price is NOT a current reference.
      exchange.positions=async()=>{
        const a=await readLiveAccount(this.env);
        const r=await hlLegacyReadFetch(hlControllerMeter,'LEGACY','https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'allMids'})},this.env);
        if(!r.ok)throw Error('MID_PRICES_UNAVAILABLE');
        const mids=await r.json() as Record<string,string>;
        return a.positions.map((p:any)=>{
          const m=a.assetMeta.find((x:any)=>x.coin===p.coin);
          return {coin:p.coin,qty:p.qty,szDecimals:m?.szDecimals??-1,markPrice:Number(mids[p.coin])};
        });
      };
      try{
        const result=path==='/close'
          ? await closeOwnedPosition({coin:body.coin,commandId,store,exchange})
          : await closeAllOwned({commandId,store,exchange});
        this.audit(s,'MANUAL_CLOSE_COMMAND',body.coin,JSON.stringify(result).slice(0,240));await this.save(s);
        return json({ok:true,result,live_write_attempted:true});
      }catch(e){return json({ok:false,error:'MANUAL_CLOSE_FAILED',detail:String(e)},409);}
    }
    if(path!=='/event')return json({ok:false,error:'NOT_FOUND'},404);
    if(s.mode!=='RUNNING')return json({ok:false,error:'STOPPED'},409);
    const {coin,fill_id,whale_target_qty,whale_before_qty,price,sz_decimals,time}=body;
    if(typeof coin!=='string'||!/^[A-Za-z0-9]{2,20}$/.test(coin)||typeof fill_id!=='string'||!fill_id||fill_id.length>180||!finite(whale_target_qty)||!finite(whale_before_qty)||!finite(price)||price<=0||!Number.isInteger(sz_decimals)||sz_decimals<0||sz_decimals>8||!finite(time)||time<=0)return json({ok:false,error:'INVALID_EVENT'},400);
    const id=`${coin}:${fill_id}`;
    if(s.seen[id])return json({ok:true,duplicate:true,exchange_order_sent:false});
    const old=s.coins[coin];
    if(old&&time<old.lastEventAt)return json({ok:false,error:'OUT_OF_ORDER_EVENT'},409);
    if(old&&Math.abs(whale_before_qty-old.lastWhaleTarget)>1e-7)return json({ok:false,error:'TARGET_CHAIN_GAP'},409);
    if(old?.suspended)return json({ok:true,ignored:true,reason:'COIN_SUSPENDED',exchange_order_sent:false});
    if(!old && (Math.abs(whale_before_qty)>1e-10||Math.abs(whale_target_qty)<1e-10)){
      s.seen[id]=Date.now();this.audit(s,'SKIP_INHERITED',coin);await this.save(s);
      return json({ok:true,ignored:true,reason:'WAIT_NEW_FLAT_TO_OPEN',exchange_order_sent:false});
    }
    // A new episode after a confirmed flat target gets a fresh scaling anchor.
    // Refuse to rearm when the previous position is still open or unresolved.
    const newEpisode=!!old&&Math.abs(old.lastWhaleTarget)<1e-10&&Math.abs(whale_target_qty)>1e-10;
    if(newEpisode){
      const prior=await this.ledger();
      if(Math.abs(prior.confirmedByCoin[coin]||0)>1e-9 || Object.values(prior.intents).some(i=>i.coin===coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status)))
        return json({ok:false,error:'PRIOR_EPISODE_NOT_CLOSED'},409);
    }
    const scale=(!old||newEpisode)?10.40/(Math.abs(whale_target_qty)*price):old.scale;
    if(!Number.isFinite(scale)||scale<=0)return json({ok:false,error:'INVALID_SCALE'},400);
    const record:Coin=(old&&!newEpisode)?{...old,lastWhaleTarget:whale_target_qty,lastPrice:price,lastEventAt:time,lastFillId:fill_id}:{coin,anchorTargetQty:whale_target_qty,scale,confirmedOwnQty:0,pendingIntentId:null,suspended:false,lastFillId:fill_id,lastWhaleTarget:whale_target_qty,lastPrice:price,lastEventAt:time,episode:(old?.episode||0)+1};
    const ledger=await this.ledger();
    if(!this.liveEnabled()){
      const proposal=planCopyAction({state:record,whaleTargetQty:whale_target_qty,price,szDecimals:sz_decimals});
      s.coins[coin]=record;s.seen[id]=Date.now();this.audit(s,'DRY_RUN_PROPOSAL',coin,`${proposal.kind}:${proposal.reason}`);
      if(Object.keys(s.seen).length>=25000){s.mode='STOPPED';this.audit(s,'DEDUP_CAP_STOP');}
      await this.save(s);
      return json({ok:true,mode:s.mode,proposal,exchange_order_sent:false,trading_enabled:false});
    }
    // No exchange write unless the wallet is freshly reconciled and the current
    // exchange mark is close to the source reference. All live writes are opt-in.
    let account:Awaited<ReturnType<typeof readLiveAccount>>;
    let markPrice:number;
    try{
      account=await readLiveAccount(this.env);
      const r=await hlLegacyReadFetch(hlControllerMeter,'LEGACY','https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'allMids'})},this.env);
      if(!r.ok)throw Error('MARK_PRICE_HTTP_'+r.status);
      const mids=await r.json() as Record<string,string>;
      markPrice=Number(mids[coin]);
      if(!Number.isFinite(markPrice)||markPrice<=0||Math.abs(markPrice-price)/markPrice>0.005)throw Error('STALE_SOURCE_PRICE');
      assertPositionOwned(ledger,coin,account.positions.find(p=>p.coin===coin)?.qty||0,sz_decimals);
    }catch(e){await this.halt('PRE_TRADE_CHECK_FAILED:'+String(e).slice(0,120),coin);return json({ok:false,error:'PRE_TRADE_CHECK_FAILED',detail:String(e)},409);}
    const intentId=`AUTO:${coin}:${fill_id}`;
    let planned;
    try{planned=planAndReserve({state:record,ledger,whaleTargetQty:whale_target_qty,price:markPrice,szDecimals:sz_decimals,sourceFillId:fill_id,intentId,now:Date.now()});}
    catch(e){await this.halt('INTENT_PLANNING_FAILED:'+String(e).slice(0,120),coin);return json({ok:false,error:'INTENT_PLANNING_FAILED',detail:String(e)},409);}
    if(!planned.intent){s.coins[coin]=record;s.seen[id]=Date.now();this.audit(s,'LIVE_ACCUMULATING',coin,`${planned.proposal.reason}; own=${record.confirmedOwnQty}; desired=${planned.proposal.desiredOwnQty}; pending_notional=${planned.proposal.pendingNotional}`);await this.save(s);return json({ok:true,proposal:planned.proposal,exchange_order_sent:false,trading_enabled:true});}
    // Persist the reservation and in-flight state BEFORE the exchange request.
    await this.state.storage.put('live_copy_v23_ledger',planned.ledger);
    s.coins[coin]=planned.state as Coin;await this.save(s);
    const submitting=beginSubmission(planned.state,planned.ledger,intentId,Date.now());
    await this.state.storage.put('live_copy_v23_ledger',submitting.ledger);
    let receipt;
    try{
      const result=await executeLiveIoc(this.env,{intentId,coin,direction:planned.proposal.signedDelta>0?'LONG':'SHORT',quantity:planned.proposal.quantity,reduceOnly:planned.proposal.reduceOnly,referencePrice:markPrice});
      receipt={intentId,coin,status:result.status,executed:result.executed,filledQty:result.filledQty,requestedQty:result.requestedQty,oid:result.oid};
    }catch(e){receipt={intentId,coin,status:'UNKNOWN_WRITE_OUTCOME',executed:false};}
    let settled;
    try{settled=applyTrustedReceipt(submitting.state,submitting.ledger,receipt,Date.now());}
    catch(e){await this.halt('SETTLEMENT_FAILED:'+String(e).slice(0,120),coin);return json({ok:false,error:'SETTLEMENT_FAILED_RECONCILE',detail:String(e)},409);}
    await this.state.storage.put('live_copy_v23_ledger',settled.ledger);
    s.coins[coin]=settled.state as Coin;
    this.audit(s,'LIVE_ORDER_'+settled.outcome,coin,intentId);
    if(settled.outcome==='UNKNOWN'||settled.outcome==='PARTIAL'){
      s.mode='STOPPED';await this.save(s);if(this.state.storage.deleteAlarm)await this.state.storage.deleteAlarm();
      return json({ok:false,error:'EXCHANGE_RECONCILIATION_REQUIRED',outcome:settled.outcome,intentId},409);
    }
    s.seen[id]=Date.now();await this.save(s);
    return json({ok:true,proposal:planned.proposal,outcome:settled.outcome,intentId,exchange_order_sent:true,trading_enabled:true});
  }
}

}

// ===== SOURCE: live-copy-controller-v2.3-stage15.ts =====
namespace M_live_copy_controller_v2_3_stage15 {
  const planCopyAction = M_live_copy_accumulator_v2_3.planCopyAction;
  type CopyCoinState = M_live_copy_accumulator_v2_3.CopyCoinState;
  const planAndReserve = M_live_copy_bridge_v2_3_stage6.planAndReserve;
  const beginSubmission = M_live_copy_bridge_v2_3_stage6.beginSubmission;
  const applyTrustedReceipt = M_live_copy_bridge_v2_3_stage6.applyTrustedReceipt;
  const assertPositionOwned = M_live_copy_ledger_v2_3.assertPositionOwned;
  const markUnknown = M_live_copy_ledger_v2_3.markUnknown;
  const emptyLiveLedger = M_live_copy_ledger_v2_3.emptyLiveLedger;
  type LiveLedger = M_live_copy_ledger_v2_3.LiveLedger;
  const readLiveAccount = M_live_copy_execution_v2_3.readLiveAccount;
  const resolveCoinLeverage = M_live_copy_execution_v2_3.resolveCoinLeverage;
  const executeLiveIoc = M_live_copy_execution_v2_3.executeLiveIoc;
  const sharedMeta = M_live_copy_execution_v2_3.cachedLiveCopyMeta;

  const rateDeadline = M_live_copy_execution_v2_3.liveCopyRateDeadline;
  const restoreRateDeadline = M_live_copy_execution_v2_3.restoreLiveCopyRateDeadline;
  type LiveCopyEnv = M_live_copy_execution_v2_3.LiveCopyEnv;
  const closeOwnedPosition = M_live_copy_manual_close_v2_3_stage12.closeOwnedPosition;
  const closeAllOwned = M_live_copy_manual_close_v2_3_stage12.closeAllOwned;
  type CloseAdapter = M_live_copy_manual_close_v2_3_stage12.CloseAdapter;
  const reconcileCopyLedger = M_live_copy_reconciliation_v2_3.reconcileCopyLedger;
/** V2.3 Stage 7 — integrated Durable Object controller, SAFE DRY RUN.
 * Uses V2.3 accumulator and ledger, but NEVER submits exchange orders.
 * Does not mutate the existing V2.2 virtual simulations.
 */







type Env=LiveCopyEnv & {TELEGRAM_BOT_TOKEN?:string;TELEGRAM_CHAT_ID?:string|number;LIVE_COPY_LEVERAGE_VERIFIED?:string;LIVE_COPY_AUTO_EXECUTION_ENABLED?:string;LIVE_COPY_ADMIN_TOKEN?:string;DB?:{prepare(sql:string):{bind(...args:any[]):{first<T>():Promise<T|null>;all<T>():Promise<{results:T[]}>}}}};
type Storage={get<T>(key:string):Promise<T|undefined>;put(key:string,value:unknown):Promise<void>;setAlarm?(when:number):Promise<void>;deleteAlarm?():Promise<void>;list?<T>(options:{prefix:string;limit?:number}):Promise<Map<string,T>>;delete?(key:string|string[]):Promise<unknown>};
type State={storage:Storage};
type Coin=CopyCoinState & {lastWhaleTarget:number;lastPrice:number;lastEventAt:number;episode:number;needsSourceRebase?:boolean;reversalAccumulating?:boolean;fastResumeNeedsAnchor?:boolean;capLocked?:boolean};
type AlertEvent={id:string;at:number;kind:string;coin?:string;reason?:string};
type Snapshot={alertEvents?:AlertEvent[];fastMakerStartedAt?:number;makerTestStartedAt?:number;makerFallbackStartedAt?:number;version:2;mode:'STOPPED'|'RUNNING';sessionKind?:'DRY_RUN'|'LIVE';startedAt:number|null;coins:Record<string,Coin>;seen:Record<string,number>;recent:{at:number;kind:string;coin?:string;detail?:string}[];skippedCoins?:Record<string,{at:number;kind:string;reason:string;count:number}>};
type CloseTask={coin:string;sourceTarget:number;sourcePrice:number;sourceTime:number;sourceFillId:string;scale:number;episode:number;lastAttempt:number;attempts:number};
const CLOSE_TASKS_KEY='live_copy_v23_market_close_tasks';
const MAKER_PENDING_KEY='live_copy_v23_maker_pending_v1';
const SOURCE_RECOVERY_KEY='live_copy_v23_maker_source_recovery_v1';
type RecoveryAnchor={session:string;rowid:number;resumeFloor:number;queuedAt:number;notBefore:number;observedTarget:number;heldThrough?:number};
type MakerOutcome='FILLED'|'PARTIAL'|'NO_FILL'|'OTHER_REJECTED';
type MakerTerminal={status:'FILLED'|'REJECTED';executed:boolean;filledQty?:number;requestedQty?:number;oid?:number|string;averageFillPrice?:number;makerOutcome:MakerOutcome;reason:string;confirmedAt?:number;feeUsd?:number};
type MakerPending={intentId:string;coin:string;wallet:string;signalId:string;sourceTarget:number;freshEntry:boolean;qty:number;assetId:number;szDecimals:number;side:'BUY'|'SELL';cloid:string;createdAt:number;nextAt:number;oid?:number|string;cancelRequested?:boolean;lastCancelAt?:number;lastError?:string;terminal?:MakerTerminal;
  policy?:string;reduceOnly?:boolean;waitMs?:number;restingVerified?:boolean;fallbackEnabled?:boolean;sourceTime?:number;sourcePrice?:number;sessionStartedAt?:number|null;
  fallbackReceipt?:M_live_copy_execution_v2_3.LiveResult;fallbackReceiptAt?:number;fallbackWaited?:boolean;sourceCursor?:{session:string;rowid:number};recoveryAnchor?:RecoveryAnchor;recoveryRetry?:boolean};
const KEY='live_copy_v23_stage7';
const fresh=():Snapshot=>({version:2,mode:'STOPPED',sessionKind:'DRY_RUN',startedAt:null,coins:{},seen:{},recent:[]});
const json=(v:unknown,status=200)=>new Response(JSON.stringify(v),{status,headers:{'content-type':'application/json','cache-control':'no-store'}});
const finite=(v:unknown)=>typeof v==='number'&&Number.isFinite(v);
const round=(n:number)=>Math.round(n*1e10)/1e10;
// MAKER FIRST V2: verify a bounded, contiguous sequence of genuine new source
// increases. A matching source snapshot alone cannot prove episode identity.
// Never consume or advance D1 here; regular sync still owns every source row.
type MakerTailRow={rowid:number;session_id:string;coin:string;fill_id:string;action:string;at:number;payload:string};
function makerFallbackSourceV2(input:{rows:MakerTailRow[];session:string;coin:string;fillId:string;target:number;price:number;time:number;sourceTarget:number;startedAt:number;resumeFloor:number;now:number;repairOrder?:boolean;observedTarget?:number}){
  const {rows,session,coin,fillId,sourceTarget,startedAt,resumeFloor,now}=input;
  if(!Array.isArray(rows)||rows.length>100)throw Error('FALLBACK_SOURCE_BACKLOG_LIMIT');
  if(!Number.isFinite(input.target)||Math.abs(input.target)<1e-10||!Number.isFinite(input.price)||input.price<=0||!Number.isFinite(input.time))throw Error('FALLBACK_SOURCE_ANCHOR_INVALID');
  let target=input.target,price=input.price,time=input.time,merged=0;
  const direction=Math.sign(target),seen=new Set<string>();
  const same=(a:number,b:number)=>Math.abs(a-b)<=1e-7;
  let ordered=rows;
  let observedMatched=input.observedTarget===undefined||same(input.observedTarget,target);
  if(input.observedTarget!==undefined&&(!Number.isFinite(input.observedTarget)||Math.sign(input.observedTarget)!==direction||Math.abs(input.observedTarget)<Math.abs(target)-1e-7||Math.sign(sourceTarget)!==direction||Math.abs(sourceTarget)<Math.abs(input.observedTarget)-1e-7))throw Error('FALLBACK_SOURCE_SNAPSHOT_REDUCED_OR_REVERSED');
  if(input.repairOrder){
    // A missing link can be inserted later with a higher D1 rowid. Only on the
    // deferred path, reconstruct order from strictly increasing position sizes;
    // timestamps, uniqueness, exact continuity and the final live snapshot are
    // still independently checked below. Any reduction anywhere forbids repair.
    if(rows.some(r=>r.session_id!==session||r.action==='SOURCE_FAST_RESUME'))throw Error('FALLBACK_SOURCE_SESSION_OR_RESUME_CHANGED');
    const links=rows.filter(r=>r.coin===coin&&r.fill_id!==fillId).map(row=>{
      let e:any;try{e=JSON.parse(row.payload);}catch{throw Error('FALLBACK_SOURCE_BAD_PAYLOAD');}
      if(['GAP_CLOSE','RESYNC_CLOSE','RESYNC_REVERSAL'].includes(row.action)||e?.source!=='HYPERLIQUID_PUBLIC_FILL'||e?.recovered_from_verified_skipped_fill===true)throw Error('FALLBACK_SOURCE_CHAIN_UNVERIFIED');
      const before=e?.target_before,after=e?.target_after;
      if(![before,after].every(v=>typeof v==='number'&&Number.isFinite(v)))throw Error('FALLBACK_SOURCE_EVENT_INVALID_OR_STALE');
      if(Math.sign(before)!==direction||Math.sign(after)!==direction||Math.abs(after)<=Math.abs(before)+1e-10)throw Error('FALLBACK_SOURCE_REDUCTION_OR_REVERSAL');
      return {row,before:Math.abs(before)};
    });
    ordered=links.sort((a,b)=>a.before-b.before).map(x=>x.row);
  }
  for(const row of ordered){
    if(row.session_id!==session||row.action==='SOURCE_FAST_RESUME')throw Error('FALLBACK_SOURCE_SESSION_OR_RESUME_CHANGED');
    if(row.coin!==coin||row.fill_id===fillId)continue;
    if(!row.fill_id||seen.has(row.fill_id))throw Error('FALLBACK_SOURCE_DUPLICATE_OR_INVALID');
    seen.add(row.fill_id);
    let e:any;try{e=JSON.parse(row.payload);}catch{throw Error('FALLBACK_SOURCE_BAD_PAYLOAD');}
    if(['GAP_CLOSE','RESYNC_CLOSE','RESYNC_REVERSAL'].includes(row.action)||e?.source!=='HYPERLIQUID_PUBLIC_FILL'||e?.recovered_from_verified_skipped_fill===true)throw Error('FALLBACK_SOURCE_CHAIN_UNVERIFIED');
    const at=Number(row.at)<1e11?Number(row.at)*1000:Number(row.at);
    const before=e.target_before,after=e.target_after,px=e.price;
    if(![at,before,after,px].every(v=>typeof v==='number'&&Number.isFinite(v))||px<=0||at<time||at<startedAt||at<=resumeFloor||now-at>120_000||at-now>30_000)throw Error('FALLBACK_SOURCE_EVENT_INVALID_OR_STALE');
    if(!same(before,target))throw Error('FALLBACK_SOURCE_CHAIN_GAP');
    // Do not open/increase on a later reduction, flat or reversal. This also
    // prevents same-side close/reopen from being mistaken for the old episode.
    if(Math.sign(before)!==direction||Math.sign(after)!==direction||Math.abs(after)<=Math.abs(before)+1e-10)throw Error('FALLBACK_SOURCE_REDUCTION_OR_REVERSAL');
    target=after;price=px;time=at;merged++;
    if(input.observedTarget!==undefined&&same(target,input.observedTarget))observedMatched=true;
  }
  if(!Number.isFinite(sourceTarget)||Math.sign(sourceTarget)!==direction||Math.abs(sourceTarget)<Math.abs(target)-1e-7)throw Error('FALLBACK_SOURCE_SNAPSHOT_REDUCED_OR_REVERSED');
  if(!same(sourceTarget,target))throw Error('FALLBACK_SOURCE_SNAPSHOT_NOT_YET_MATCHED');
  if(!observedMatched)throw Error('FALLBACK_SOURCE_OBSERVATION_NOT_IN_CHAIN');
  return {target,price,time,merged};
}
// A reduction IOC may only follow a proven same-side reduction chain.
// Do not replay a missed increase, close/flip a new episode or cross zero.
function fastMakerReductionSource(input:{rows:MakerTailRow[];session:string;coin:string;fillId:string;target:number;price:number;time:number;sourceTarget:number;startedAt:number;resumeFloor:number;now:number}){
  const {rows,session,coin,fillId,sourceTarget,startedAt,resumeFloor,now}=input;
  if(!Array.isArray(rows)||rows.length>100)throw Error('FALLBACK_SOURCE_BACKLOG_LIMIT');
  let {target,price,time}=input,merged=0;
  if(![target,price,time,sourceTarget].every(Number.isFinite)||!target||price<=0)throw Error('FALLBACK_SOURCE_ANCHOR_INVALID');
  const direction=Math.sign(target),seen=new Set<string>();
  for(const row of rows){
    if(row.session_id!==session||row.action==='SOURCE_FAST_RESUME')throw Error('FALLBACK_SOURCE_SESSION_OR_RESUME_CHANGED');
    if(row.coin!==coin||row.fill_id===fillId)continue;
    if(!row.fill_id||seen.has(row.fill_id))throw Error('FALLBACK_SOURCE_DUPLICATE_OR_INVALID');seen.add(row.fill_id);
    let e:any;try{e=JSON.parse(row.payload);}catch{throw Error('FALLBACK_SOURCE_BAD_PAYLOAD');}
    if(['GAP_CLOSE','RESYNC_CLOSE','RESYNC_REVERSAL'].includes(row.action)||e?.source!=='HYPERLIQUID_PUBLIC_FILL'||e?.recovered_from_verified_skipped_fill===true)throw Error('FALLBACK_SOURCE_CHAIN_UNVERIFIED');
    const at=Number(row.at)<1e11?Number(row.at)*1000:Number(row.at),before=e.target_before,after=e.target_after,px=e.price;
    if(![at,before,after,px].every(finite)||px<=0||at<time||at<startedAt||at<=resumeFloor||now-at>120_000||at-now>30_000)throw Error('FALLBACK_SOURCE_EVENT_INVALID_OR_STALE');
    if(Math.abs(before-target)>1e-7)throw Error('FALLBACK_SOURCE_CHAIN_GAP');
    if(Math.sign(before)!==direction||Math.sign(after)!==direction||Math.abs(after)>=Math.abs(before)-1e-10)throw Error('FALLBACK_SOURCE_REDUCTION_CHANGED_OR_REVERSAL');
    target=after;price=px;time=at;merged++;
  }
  if(Math.sign(sourceTarget)!==direction||Math.abs(sourceTarget)>Math.abs(target)+1e-7)throw Error('FALLBACK_SOURCE_REDUCTION_CHANGED_OR_REVERSAL');
  if(Math.abs(sourceTarget-target)>1e-7)throw Error('FALLBACK_SOURCE_SNAPSHOT_NOT_YET_MATCHED');
  return {target,price,time,merged};
}
function fastMakerReductionQty(input:{remaining:number;target:number;scale:number;own:number;mark:number;decimals:number;side:'BUY'|'SELL'}){
  const {remaining,target,scale,own,mark,decimals,side}=input;
  if(![remaining,target,scale,own,mark].every(Number.isFinite)||remaining<=0||scale<=0||mark<=0||!Number.isInteger(decimals)||decimals<0||decimals>8||!own||Math.sign(own)!==Math.sign(target)||Math.sign(own)===(side==='BUY'?1:-1))throw Error('FALLBACK_OWN_DIRECTION_CHANGED');
  const lot=10**decimals,desired=Math.abs(target)*scale;
  // Leave the intended same-side remainder; full close belongs to dedicated IOC path.
  const room=Math.min(Math.abs(own)-desired,Math.abs(own)-1/lot);
  const qty=Math.floor(Math.min(remaining,room)*lot+1e-9)/lot;
  if(qty<=0||qty*mark+1e-8<LIVE_COPY_MIN_ORDER_NOTIONAL_USD)throw Error('FALLBACK_NO_EXECUTABLE_REMAINDER');
  return qty;
}
function makerFallbackQtyV2(input:{remaining:number;target:number;scale:number;own:number;mark:number;decimals:number;leverage:number;available:number;maxTradeQty?:number}){
  const {remaining,target,scale,own,mark,decimals,leverage,available}=input;
  if(![remaining,target,scale,own,mark,leverage,available].every(Number.isFinite)||remaining<=0||scale<=0||mark<=0||leverage<1||available<0||!Number.isInteger(decimals)||decimals<0||decimals>8||Math.abs(target)<1e-10|| (own!==0&&Math.sign(own)!==Math.sign(target)))throw Error('FALLBACK_SIZING_INVALID');
  const lot=10**decimals;
  // Allow for IOC price movement and fees in the local budget; never enlarge
  // the cancelled Maker remainder. Exchange remains the final margin authority.
  const budgetPrice=mark*1.0075;
  const targetRoom=Math.max(0,Math.abs(target)*scale-Math.abs(own));
  const coinRoom=Math.max(0,LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD/budgetPrice-Math.abs(own));
  const marginRoom=Math.max(0,available/(budgetPrice*(1/leverage+0.00045)));
  const qty=Math.floor(Math.min(remaining,targetRoom,coinRoom,marginRoom,input.maxTradeQty??Infinity)*lot+1e-9)/lot;
  if(qty<=0||qty*mark+1e-8<LIVE_COPY_MIN_ORDER_NOTIONAL_USD)throw Error(`FALLBACK_NO_EXECUTABLE_REMAINDER; remaining=${remaining}; target_room=${targetRoom}; cap_room=${coinRoom}; margin_room=${marginRoom}; exchange_qty_room=${input.maxTradeQty??"unknown"}; available=${available}; mark=${mark}`);
  return {qty,targetRoom,coinRoom,marginRoom};
}
export class LiveCopyControllerStage7 {
  private alertTickRunning=false;
  private syncLastOkAt=0;
  private syncHeartbeatPersistedAt=0;
  private guardedHLFetch(url:string,init:RequestInit,module:HLApiModule='TRADING'){
    return M_live_copy_execution_v2_3.guardedLiveCopyFetch(url,init,module,this.env);
  }
  // Intentionally volatile: a DO restart/hibernation revokes LIVE permission.
  private liveArmAt:number|null=null;
  private markCache:{at:number;mids:Record<string,string>}|null=null;
  // LIVE OVERVIEW: rate-limited read-only Hyperliquid snapshot, no extra D1 writes.
  // Shared balance semantics; standard perp and unified USDC collateral differ.
  private async overviewBalances(account:Awaited<ReturnType<typeof readLiveAccount>>,displayInfo?: (type:string)=>Promise<any>,module:HLApiModule='DASHBOARD'){
    const info=async(type:string)=>{
      const r=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type,user:account.masterAccount})},module);
      if(!r.ok)throw Error('OVERVIEW_'+type+'_HTTP_'+r.status);
      return await r.json() as any;
    };
    const [mode,spot]=displayInfo?[await displayInfo('userAbstraction'),await displayInfo('spotClearinghouseState')]:await Promise.all([info('userAbstraction'),info('spotClearinghouseState')]);
    const number=(v:any)=>{if(v===null||v===undefined||v===''||!Number.isFinite(Number(v)))throw Error('OVERVIEW_INVALID_BALANCE');return Number(v);};
    if(!Array.isArray(spot?.balances))throw Error('OVERVIEW_INVALID_SPOT_BALANCES');
    const usdc=spot.balances.find((b:any)=>b.coin==='USDC');
    const total=usdc?number(usdc.total):0;
    const hold=usdc?number(usdc.hold):0;
    const unrealized=account.positions.reduce((v,p)=>v+number(p.unrealized),0);
    if(total<0||hold<0)throw Error('OVERVIEW_INVALID_SPOT_BALANCE');
    if(mode==='unifiedAccount'){
      // Unified USDC balance and hold already represent the shared collateral.
      // Do NOT subtract perp margin or unrealized P/L again.
      return {equity:total,used:hold,free:Math.max(0,total-hold),mode,source:'UNIFIED_EXCHANGE_USDC_TOTAL',spotTotal:total,spotHold:hold,unrealized};
    }
    const used=number(account.totalMarginUsed);
    if(mode==='default'||mode==='disabled'||mode==='standard'){
      const equity=total+number(account.accountValue);
      return {equity,used,free:total-hold+number(account.withdrawable),mode,source:'STANDARD_SPOT_USDC_PLUS_PERP_EQUITY',spotTotal:total,spotHold:hold,unrealized};
    }
    throw Error('OVERVIEW_UNSUPPORTED_ACCOUNT_MODE:'+String(mode));
  }
  private async displayBalances(account:Awaited<ReturnType<typeof readLiveAccount>>,displayInfo?: (type:string)=>Promise<any>){
    return this.overviewBalances(account,displayInfo);
  }
  // Dashboard-only budgets: trading never waits for this read-only job.
  private readonly OVERVIEW_INTERVAL_MS=60_000;
  private readonly HISTORY_INTERVAL_MS=600_000;
  private readonly HISTORY_SETTLE_MS=60_000;
  private readonly HISTORY_WINDOW_MS=86_400_000;
  private readonly OVERVIEW_RETRY_KEY='live_copy_v23_overview_read_retry_after';
  private overviewInFlight=false;
  private overviewNextAttemptAt=0;
  private overviewPauseUntil=0;
  private overviewLastGood:{at:number;sessionStart:number|null;data:any}|null=null;
  private overviewModeCache:{wallet:string;at:number;mode:any}|null=null;
  private historyStoreReady=false;
  private overviewHistoryCache:{wallet:string;state:any}|null=null;
  private historyNextAttemptAt=0;
  private historyLastError='';
  private historyStreamErrors:Record<string,string>={};
  private historyRetryByStream:Record<string,number>={};
  private historyReloadRequired=false;
  private async overviewBlocked():Promise<string|null>{
    if(this.mutationRunning||this.resetRunning||this.lifetimeAccountingBusy)return 'TRADING_BUSY';
    const [trade,reconcile,dashboard]=await Promise.all([
      this.state.storage.get<number>(this.RATE_KEY),
      this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY),
      this.state.storage.get<number>(this.OVERVIEW_RETRY_KEY)]);
    if(this.mutationRunning||this.resetRunning||this.lifetimeAccountingBusy)return 'TRADING_BUSY';
    const until=Math.max(rateDeadline(),trade?trade+30_000:0,reconcile?reconcile+30_000:0,dashboard||0,this.overviewPauseUntil);
    return Date.now()<until?'RATE_BACKOFF_UNTIL:'+until:null;
  }
  private async overviewNote429(error:unknown){
    if(!/HTTP_429|(?:^|\D)429(?:\D|$)/.test(String(error)))return;
    if(Date.now()<this.overviewPauseUntil)return;
    const until=Date.now()+120_000;
    this.overviewPauseUntil=Math.max(this.overviewPauseUntil,until);
    // Dashboard cooldown is longer than the shared exchange cooldown; keep it separate.
    await this.state.storage.put(this.OVERVIEW_RETRY_KEY,this.overviewPauseUntil);
  }
  private async overviewInfo(wallet:string,type:string,extra:any={}){
    const blocked=await this.overviewBlocked();if(blocked)throw Error('OVERVIEW_DEFERRED:'+blocked);
    try{
      const r=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type,user:wallet,...extra})},'DASHBOARD');
      if(!r.ok)throw Error('OVERVIEW_'+type+'_HTTP_'+r.status);
      return await hlMeasuredJson(r);
    }catch(e){await this.overviewNote429(e);throw e;}
  }
  private async overviewDisplayInfo(wallet:string,type:string){
    if(type==='userAbstraction'&&this.overviewModeCache?.wallet===wallet&&Date.now()-this.overviewModeCache.at<600_000)return this.overviewModeCache.mode;
    const value=await this.overviewInfo(wallet,type);
    if(type==='userAbstraction'&&['unifiedAccount','default','disabled','standard'].includes(value))this.overviewModeCache={wallet,at:Date.now(),mode:value};
    return value;
  }
  private async overviewHistoryStore(wallet:string){
    const db:any=this.lifetimeDb();
    if(!this.historyStoreReady){
      await db.prepare('CREATE TABLE IF NOT EXISTS live_copy_overview_checkpoint_v1 (wallet TEXT PRIMARY KEY, updated_at INTEGER NOT NULL, state_json TEXT NOT NULL)').run();
      await db.prepare('CREATE TABLE IF NOT EXISTS live_copy_overview_close_oid_v1 (wallet TEXT NOT NULL, oid TEXT NOT NULL, PRIMARY KEY(wallet,oid))').run();
      this.historyStoreReady=true;
    }
    if(!this.historyReloadRequired&&this.overviewHistoryCache?.wallet===wallet)return {db,state:this.overviewHistoryCache.state};
    const row=await db.prepare('SELECT state_json FROM live_copy_overview_checkpoint_v1 WHERE wallet=?').bind(wallet).first();
    const stream=()=>({next:this.lifetimeFundingStartMs,span:this.HISTORY_WINDOW_MS,ready:false,due:0});
    const state=row?JSON.parse(row.state_json):{
      version:1,start:this.lifetimeFundingStartMs,fill:stream(),fund:stream(),cash:stream(),
      gross:0,fees:0,turnover:0,fillCount:0,closeCount:0,funding:0,flow:0,withdrawalFees:0,anchors:0,
      portfolioEquity:null,portfolioAt:null,portfolioDue:0
    };
    if(state.version!==1||state.start!==this.lifetimeFundingStartMs)throw Error('OVERVIEW_CHECKPOINT_BASELINE_MISMATCH');
    for(const k of ['fill','fund','cash'])if(!Number.isSafeInteger(state[k]?.next)||state[k].next<state.start||!Number.isSafeInteger(state[k]?.span)||state[k].span<1)throw Error('OVERVIEW_INVALID_CHECKPOINT');
    this.overviewHistoryCache={wallet,state};this.historyReloadRequired=false;return {db,state};
  }
  private async overviewHistory(account:Awaited<ReturnType<typeof readLiveAccount>>){
    const wallet=account.masterAccount.toLowerCase(),now=Date.now(),start=this.lifetimeFundingStartMs;
    let state:any=this.overviewHistoryCache?.wallet===wallet?this.overviewHistoryCache.state:null;
    const warnings:string[]=[];
    try{
      if(now>=this.historyNextAttemptAt){
        this.historyNextAttemptAt=now+this.OVERVIEW_INTERVAL_MS;
        const store=await this.overviewHistoryStore(wallet);state=store.state;
        const db=store.db;
        const target=Date.now()-this.HISTORY_SETTLE_MS;
        // One history/portfolio request per overview cycle (including initial backfill).
        // Pick the least advanced due stream; after catch-up each stream waits 10 minutes.
        const candidates=['fill','fund','cash'].filter(k=>state[k].next<=target&&state[k].due<=now&&(this.historyRetryByStream[k]||0)<=now)
          .sort((a,b)=>state[a].due-state[b].due||state[a].next-state[b].next);
        const key=candidates[0]||((state.fill.ready&&state.fund.ready&&state.cash.ready&&state.portfolioDue<=now&&(this.historyRetryByStream.portfolio||0)<=now)?'portfolio':null);
        if(key){
          const blocked=await this.overviewBlocked();if(blocked)throw Error('OVERVIEW_DEFERRED:'+blocked);
          const next=JSON.parse(JSON.stringify(state)),newOids:string[]=[];
          const num=(x:any)=>{if(x===null||x===undefined||x===''||!Number.isFinite(Number(x)))throw Error('INVALID_HISTORY_NUMBER');return Number(x);};
          const knownCoins=new Set(account.assetMeta.map(a=>a.coin));
          try{
            if(key==='portfolio'){
              const series=await this.overviewInfo(wallet,'portfolio');
              const day=Array.isArray(series)?series.find((x:any)=>Array.isArray(x)&&x[0]==='day')?.[1]:null;
              const points=Array.isArray(day?.accountValueHistory)?day.accountValueHistory:[];
              let at:number|null=null,value:number|null=null;
              for(const p of points){if(!Array.isArray(p)||p.length<2)continue;const t=num(p[0]),v=num(p[1]);if(t<=Date.now()&&(at===null||t>at)){at=t;value=v;}}
              if(at===null)throw Error('PORTFOLIO_SNAPSHOT_UNAVAILABLE');
              next.portfolioAt=at;next.portfolioEquity=value;next.portfolioDue=now+this.HISTORY_INTERVAL_MS;
            }else{
              const stream=next[key],from=stream.next,to=Math.min(target,from+stream.span-1);
              const type=key==='fill'?'userFillsByTime':key==='fund'?'userFunding':'userNonFundingLedgerUpdates';
              const rows=await this.overviewInfo(wallet,type,{startTime:from,endTime:to,...(key==='fill'?{aggregateByTime:false}:{})});
              if(!Array.isArray(rows)||rows.some(x=>!Number.isSafeInteger(Number(x.time))||Number(x.time)<from||Number(x.time)>to))throw Error('INVALID_'+type);
              if(rows.length>=500){
                // Never advance a potentially truncated page. Halve the window and retry
                // next cycle, rather than issuing a burst of recursive REST requests.
                if(from===to)throw Error('HISTORY_SAME_TIMESTAMP_LIMIT:'+type);
                stream.span=Math.max(1,Math.floor((to-from+1)/2));stream.due=now+this.OVERVIEW_INTERVAL_MS;
              }else{
                if(key==='fill'){
                  const unique=new Map<string,any>(),closes=new Set<string>();
                  for(const f of rows){
                    if(f.tid===undefined||f.tid===null)throw Error('FILL_ID_MISSING');
                    const id=String(f.coin)+':'+String(f.tid);
                    if(unique.has(id)&&JSON.stringify(unique.get(id))!==JSON.stringify(f))throw Error('CONFLICTING_FILL_ID');unique.set(id,f);
                  }
                  for(const f of unique.values()){
                    if(!knownCoins.has(String(f.coin)))throw Error('NON_DEFAULT_PERP_OR_SPOT_FILL:'+f.coin);
                    if(String(f.feeToken||'USDC')!=='USDC')throw Error('NON_USDC_FEE:'+f.feeToken);
                    const q=num(f.sz),px=num(f.px),before=num(f.startPosition);
                    if(q<=0||px<=0||!['A','B'].includes(f.side))throw Error('INVALID_FILL');
                    next.gross+=num(f.closedPnl);next.fees+=num(f.fee);next.turnover+=q*px;next.fillCount++;
                    if(before*(f.side==='B'?q:-q)<0&&f.oid!==undefined&&f.oid!==null)closes.add(String(f.oid));
                  }
                  // Count unique closing OIDs across windows, not just per response.
                  const ids=[...closes];
                  for(let i=0;i<ids.length;i+=40){const part=ids.slice(i,i+40);
                    const existing=await db.prepare('SELECT oid FROM live_copy_overview_close_oid_v1 WHERE wallet=? AND oid IN ('+part.map(()=>'?').join(',')+')').bind(wallet,...part).all();
                    const seen=new Set((existing.results||[]).map((r:any)=>String(r.oid)));for(const oid of part)if(!seen.has(oid))newOids.push(oid);
                  }
                  next.closeCount+=newOids.length;
                }else if(key==='fund'){
                  for(const r of rows){if(r.delta?.type!=='funding'||!knownCoins.has(String(r.delta.coin)))throw Error('UNSUPPORTED_FUNDING');next.funding+=num(r.delta.usdc);}
                }else{
                  for(const r of rows){const d=r.delta||{},type=String(d.type||'unknown');
                    if(Number(r.time)===start&&type==='send'&&String(d.destination||'').toLowerCase()===wallet&&String(d.token).toUpperCase()==='USDC'&&num(d.amount)===this.lifetimeFundingAmount){next.anchors++;continue;}
                    if(type==='deposit')next.flow+=Math.abs(num(d.usdc));
                    else if(type==='withdraw'){next.flow-=Math.abs(num(d.usdc));next.withdrawalFees+=Math.abs(num(d.fee??0));}
                    else if(type==='send'&&String(d.token).toUpperCase()==='USDC'){
                      const source=String(d.user||'').toLowerCase(),dest=String(d.destination||'').toLowerCase();
                      if(source===wallet&&dest!==wallet)next.flow-=Math.abs(num(d.usdcValue));
                      else if(dest===wallet&&source!==wallet)next.flow+=Math.abs(num(d.usdcValue));
                      else if(source!==wallet||dest!==wallet)throw Error('UNCLASSIFIED_SEND');
                      if(num(d.fee??0)!==0||num(d.nativeTokenFee??0)!==0)throw Error('SEND_FEE_REVIEW');
                    }else throw Error('UNCLASSIFIED_LEDGER_UPDATE:'+type);
                  }
                }
                stream.next=to+1;stream.span=this.HISTORY_WINDOW_MS;
                if(to>=target){if(key==='fill'&&!stream.ready)next.retentionAtBootstrap=next.fillCount>=10000;stream.ready=true;stream.due=now+this.HISTORY_INTERVAL_MS;}
                else stream.due=now+this.OVERVIEW_INTERVAL_MS;
              }
            }
            // Atomically persist checkpoint and newly counted OIDs. A failed write never
            // advances the cursor, and a restart reloads the durable aggregate.
            const statements:any[]=[];
            for(let i=0;i<newOids.length;i+=40){const part=newOids.slice(i,i+40);statements.push(db.prepare('INSERT INTO live_copy_overview_close_oid_v1(wallet,oid) VALUES '+part.map(()=>'(?,?)').join(',')).bind(...part.flatMap(oid=>[wallet,oid])));}
            statements.push(db.prepare('INSERT INTO live_copy_overview_checkpoint_v1(wallet,updated_at,state_json) VALUES(?,?,?) ON CONFLICT(wallet) DO UPDATE SET updated_at=excluded.updated_at,state_json=excluded.state_json').bind(wallet,Date.now(),JSON.stringify(next)));
            await db.batch(statements);
            state=next;this.overviewHistoryCache={wallet,state};delete this.historyStreamErrors[key];delete this.historyRetryByStream[key];this.historyLastError='';
          }catch(e){
            // The remote commit may have succeeded even if the response was lost.
            // Force a durable reread on the next attempt; never add a chunk twice.
            this.historyReloadRequired=true;
            this.historyStreamErrors[key]=String(e);this.historyLastError=String(e);
            this.historyRetryByStream[key]=Date.now()+120_000;await this.overviewNote429(e);
          }
        }
      }
    }catch(e){this.historyLastError=String(e);this.historyNextAttemptAt=Date.now()+60_000;await this.overviewNote429(e);}
    if(this.historyLastError)warnings.push('HISTORY_LAST_ERROR:'+this.historyLastError);
    for(const [k,v] of Object.entries(this.historyStreamErrors))warnings.push(k.toUpperCase()+':'+v);
    const fillReady=!!state?.fill?.ready,fundReady=!!state?.fund?.ready,cashReady=!!state?.cash?.ready&&state.anchors===1;
    if(!fillReady||!fundReady||!cashReady)warnings.push('INITIAL_HISTORY_SYNC_IN_PROGRESS_OR_INCOMPLETE');
    if(state?.cash?.ready&&state.anchors!==1)warnings.push('INITIAL_FUNDING_NOT_UNIQUE_OR_MISSING');
    if(state&&(state.retentionAtBootstrap||(!state.fill.ready&&state.fillCount>=10000)))warnings.push('FILL_RETENTION_LIMIT_POSSIBLE_AT_BOOTSTRAP');
    const through=state?Math.min(state.fill.next,state.fund.next,state.cash.next)-1:null;
    if(through!==null&&now-through>600_000)warnings.push('HISTORY_LAG');
    return {at:through!==null&&through>=start?through:null,gross:fillReady?state.gross:null,fees:fillReady?state.fees:null,turnover:fillReady?state.turnover:null,
      fillCount:fillReady?state.fillCount:null,closeCount:fillReady?state.closeCount:null,funding:fundReady?state.funding:null,flow:cashReady?state.flow:null,withdrawalFees:cashReady?state.withdrawalFees:null,
      portfolioEquity:state?.portfolioEquity??null,portfolioAt:state?.portfolioAt??null,warnings};
  }
  // Risk-increasing order checks only. Cache account MODE, never the trading balance.
  // Unified needs one fresh spot state read; mode refresh is bounded to 60s.
  private marginModeCache:{wallet:string;mode:string;at:number}|null=null;
  private async entryMarginCheck(account:Awaited<ReturnType<typeof readLiveAccount>>,notional:number,leverage:number,coin:string,side:'BUY'|'SELL'){
    const required=notional/leverage;
    if(!Number.isFinite(required)||required<=0||!Number.isFinite(leverage)||leverage<1)throw Error('INVALID_ENTRY_MARGIN');
    const wallet=account.masterAccount.toLowerCase(),now=Date.now();
    const tradeInfo=(type:string)=>M_live_copy_execution_v2_3.makerInfo({type,user:account.masterAccount},this.env);
    let cached=this.marginModeCache;
    if(!cached||cached.wallet!==wallet||now-cached.at>=60_000||now<cached.at){
      const mode=await tradeInfo('userAbstraction');
      if(!['unifiedAccount','default','disabled','standard'].includes(mode))throw Error('ENTRY_MARGIN_UNSUPPORTED_ACCOUNT_MODE:'+String(mode));
      cached={wallet,mode,at:Date.now()};this.marginModeCache=cached;
    }
    let available:number,diagnostic:string;
    if(cached.mode==='unifiedAccount'){
      const b=await this.overviewBalances(account,type=>type==='userAbstraction'?Promise.resolve(cached!.mode):tradeInfo(type),'TRADING');
      available=b.free;
      const legacyEstimate=b.spotTotal+b.unrealized-account.totalMarginUsed-b.spotHold;
      diagnostic=`mode=${b.mode}; spot_total=${b.spotTotal}; spot_hold=${b.spotHold}; perp_withdrawable=${account.withdrawable}; perp_used=${account.totalMarginUsed}; upnl=${b.unrealized}; old_estimate=${legacyEstimate}; local_available=${available}`;
    }else{
      available=Math.max(0,account.withdrawable);diagnostic=`mode=${cached.mode}; source=PERP_WITHDRAWABLE; local_available=${available}`;
    }
    if(!Number.isFinite(available))throw Error('ENTRY_MARGIN_UNAVAILABLE');
    let maxQty:number|undefined;
    // One read only on a real remaining shortage, no retries or background probes.
    // Compare the side-specific exchange limits only under the intended leverage.
    if(available+1e-9<required){
      try{
        const x:any=await M_live_copy_execution_v2_3.makerInfo({type:'activeAssetData',user:account.masterAccount,coin},this.env);
        const ix=side==='BUY'?0:1;
        const num=(v:any)=>v===null||v===undefined||v===''?NaN:Number(v);
        const cash=num(x?.availableToTrade?.[ix]),size=num(x?.maxTradeSzs?.[ix]);
        if(x?.coin!==coin||String(x?.user||'').toLowerCase()!==account.masterAccount.toLowerCase()||!Number.isFinite(cash)||cash<0||!Number.isFinite(size)||size<0)throw Error('ACTIVE_ASSET_INVALID');
        if(x.leverage?.type===LIVE_COPY_LEVERAGE_MODE&&num(x.leverage?.value)===leverage){
          // Never use this probe to increase local budget (or override cap/ownership).
          available=Math.min(available,cash);maxQty=size;
          diagnostic+=`; active_available=${cash}; active_max_qty=${size}; active_verified=true`;
        }else diagnostic+=`; active_leverage_mismatch=true; active_leverage=${num(x.leverage?.value)}`;
      }catch(e){if(/HTTP_429|API_BACKOFF/.test(String(e)))throw e;diagnostic+=`; active_check_unavailable=${String(e).slice(0,100)}`;}
    }
    return {required,available,maxQty,diagnostic};
  }
  private async affordableIncrease(account:Awaited<ReturnType<typeof readLiveAccount>>,qty:number,price:number,decimals:number,leverage:number,coin:string,side:'BUY'|'SELL'){
    const budget=qty*price*1.0075*(1+0.00045*leverage);
    const margin=await this.entryMarginCheck(account,budget,leverage,coin,side);
    const limit=Math.min(qty,margin.maxQty??qty);
    return {...margin,qty:limit>0?liveCopyAffordableQty(limit,price,decimals,leverage,margin.available):0};
  }
  // Lifetime accounting is deliberately separate from order execution, the current
  // session baseline and the copy ledger. No account keys are sent to the browser.
  private lifetimeAccountingBusy=false;
  // User-confirmed initial funding event from the previous exchange accounting report.
  // The receiving wallet, amount and event must be verified before rebuilding.
  private readonly lifetimeFundingStartMs=1796237778387;
  private readonly lifetimeFundingAmount=99.80;
  private readonly lifetimeReferenceCapital=100;
  private lifetimeDb(){const db:any=this.env.DB;if(!db)throw Error('ACCOUNTING_D1_BINDING_MISSING');return db;}
  private async lifetimeEnsure(){const db=this.lifetimeDb();await db.prepare(`CREATE TABLE IF NOT EXISTS live_copy_lifetime_accounting_v1 (wallet TEXT PRIMARY KEY, updated_at INTEGER NOT NULL, report_json TEXT NOT NULL)`).run();return db;}
  private lifetimeWallet(){const user=(this.env.HYPERLIQUID_MASTER_ACCOUNT||'').trim().toLowerCase();if(!/^0x[0-9a-f]{40}$/.test(user))throw Error('MASTER_ACCOUNT_NOT_CONFIGURED');return user;}
  private async lifetimeSaved(){const db=await this.lifetimeEnsure();const row=await db.prepare('SELECT report_json FROM live_copy_lifetime_accounting_v1 WHERE wallet=?').bind(this.lifetimeWallet()).first();return row?JSON.parse(row.report_json):null;}
  private async lifetimeSuggestion(_s:Snapshot){return this.lifetimeFundingStartMs;}
  private async lifetimeRebuild(body:any){
    const start=this.lifetimeFundingStartMs,initialUnreal=0;
    if(body.confirm!=='REBUILD_ACCOUNTING_FROM_CONFIRMED_FUNDING'||body.initial_flat!==true)throw Error('CONFIRM_FUNDING_BASELINE_FLAT');
    if(start>=Date.now())throw Error('ACCOUNTING_FUNDING_START_IN_FUTURE');
    const db=await this.lifetimeEnsure(),user=this.lifetimeWallet();
    const prior=await this.lifetimeSaved();
    if(prior&&(prior.start_ms!==start||prior.initial_unrealized_usd!==initialUnreal||prior.initial_flat!==true)&&body.replace_baseline!==true)throw Error('ACCOUNTING_BASELINE_ALREADY_SAVED_CONFIRM_CHANGE');
    const end=Date.now();let requests=0;const warnings:string[]=[];
    const info=async(type:string,extra:any={})=>{if(++requests>40)throw Error('ACCOUNTING_REQUEST_BUDGET_EXCEEDED');const r=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type,user,...extra})},'DASHBOARD');if(!r.ok)throw Error('ACCOUNTING_'+type+'_HTTP_'+r.status);return await hlMeasuredJson(r);};
    const num=(v:any,label:string)=>{if(v===null||v===undefined||v===''||!Number.isFinite(Number(v)))throw Error('INVALID_ACCOUNTING_NUMBER:'+label);return Number(v);};
    // Inclusive time ranges split into disjoint windows; no lost fills at a page boundary.
    // At 500 returned rows assume a possible cap even for endpoints allowing 2000.
    const history=async(type:string,from:number,to:number):Promise<any[]>=>{
      const a=await info(type,{startTime:from,endTime:to,...(type==='userFillsByTime'?{aggregateByTime:false}:{})});
      if(!Array.isArray(a)||a.some(x=>!Number.isSafeInteger(Number(x.time))||Number(x.time)<from||Number(x.time)>to))throw Error('INVALID_ACCOUNTING_HISTORY:'+type);
      if(a.length<500)return a;
      if(from===to)throw Error('ACCOUNTING_SAME_TIMESTAMP_LIMIT:'+type);
      const mid=Math.floor((from+to)/2);return [...await history(type,from,mid),...await history(type,mid+1,to)];
    };
    const raw=await history('userFillsByTime',start,end);
    // Check retention independently: a full 10k window cannot prove the original start.
    if(raw.length>=10000)warnings.push('FILL_RETENTION_LIMIT_POSSIBLE');
    const fundingRows=await history('userFunding',start,end);
    const cashRows=await history('userNonFundingLedgerUpdates',start,end);
    const fundingMatches=cashRows.filter(r=>Number(r.time)===start&&r.delta?.type==='send'&&String(r.delta?.token).toUpperCase()==='USDC'&&Number(r.delta?.amount)===this.lifetimeFundingAmount&&Number(r.delta?.usdcValue)===this.lifetimeFundingAmount);
    if(fundingMatches.length!==1)throw Error('ACCOUNTING_INITIAL_FUNDING_NOT_UNIQUE_OR_MISSING');
    const fundingAnchor=fundingMatches[0],fd=fundingAnchor.delta;
    if(String(fd.destination||'').toLowerCase()!==user||!/^0x[0-9a-f]{40}$/.test(String(fd.user||'').toLowerCase())||String(fd.user).toLowerCase()===user||fd.destinationDex!=='')throw Error('ACCOUNTING_INITIAL_FUNDING_NOT_CONFIRMED_INCOMING');
    if(raw.some(f=>Number(f.time)===start)||fundingRows.some(f=>Number(f.time)===start)||cashRows.some(r=>r!==fundingAnchor&&Number(r.time)===start))warnings.push('ACCOUNTING_FUNDING_TIMESTAMP_ORDER_AMBIGUOUS');
    const portfolio=await info('portfolio');
    if(!Array.isArray(portfolio))throw Error('INVALID_ACCOUNTING_PORTFOLIO');
    const account=await readLiveAccount(this.env,this.state.storage,'DASHBOARD'),balances=await this.displayBalances(account),captured=Date.now();
    const tail=await info('userFillsByTime',{startTime:end+1,endTime:captured,aggregateByTime:false});
    const fundingTail=await info('userFunding',{startTime:end+1,endTime:captured});
    const cashTail=await info('userNonFundingLedgerUpdates',{startTime:end+1,endTime:captured});
    if(!Array.isArray(tail)||!Array.isArray(fundingTail)||!Array.isArray(cashTail))throw Error('ACCOUNTING_TAIL_INVALID');
    if(tail.length||fundingTail.length||cashTail.length)warnings.push('ACCOUNT_CHANGED_DURING_SNAPSHOT_RETRY');
    const knownCoins=new Set(account.assetMeta.map((a:any)=>a.coin));
    const fills=new Map<string,any>();
    for(const f of raw){if(f.tid===undefined||f.tid===null)throw Error('ACCOUNTING_FILL_ID_MISSING');const key=String(f.coin)+':'+String(f.tid);if(fills.has(key)&&JSON.stringify(fills.get(key))!==JSON.stringify(f))warnings.push('CONFLICTING_FILL_ID');fills.set(key,f);}
    let gross=0,fees=0,turnover=0,funding=0,externalFlow=0,withdrawalFees=0;
    let wins=0,losses=0,breakeven=0;const closeOids=new Set<string>();
    const byCoin=new Map<string,{qty:number;net:number;eligible:boolean;gross:number;fees:number;turnover:number;funding:number;fills:number}>();
    const nonUsdcFees:Record<string,number>={};const unsupportedCash:Record<string,number>={};
    const sorted=[...fills.values()].sort((a,b)=>Number(a.time)-Number(b.time)||Number(a.tid)-Number(b.tid));
    for(const f of sorted){
      const coin=String(f.coin);if(!knownCoins.has(coin)){warnings.push('NON_DEFAULT_PERP_OR_SPOT_FILL:'+coin);continue;}
      const q=num(f.sz,'size'),px=num(f.px,'price'),pnl=num(f.closedPnl,'closedPnl'),fee=num(f.fee,'fee'),before=num(f.startPosition,'startPosition');
      if(q<=0||px<=0||!['A','B'].includes(f.side))throw Error('INVALID_ACCOUNTING_FILL');
      const feeToken=String(f.feeToken||'USDC');if(feeToken!=='USDC'){nonUsdcFees[feeToken]=(nonUsdcFees[feeToken]||0)+fee;warnings.push('NON_USDC_FEE:'+feeToken);}
      const usdFee=feeToken==='USDC'?fee:0;const delta=f.side==='B'?q:-q;const after=before+delta;const epsilon=1e-8;
      const pos=byCoin.get(coin)||{qty:before,net:0,eligible:Math.abs(before)<epsilon,gross:0,fees:0,turnover:0,funding:0,fills:0};
      if(!byCoin.has(coin)&&body.initial_flat&&Math.abs(before)>epsilon)warnings.push('MISSING_INITIAL_FILLS:'+coin);
      if(Math.abs(pos.qty-before)>epsilon*Math.max(1,Math.abs(before))) {warnings.push('FILL_POSITION_GAP:'+coin);pos.net=0;pos.eligible=false;}
      const reduced=before*delta<0?Math.min(Math.abs(before),q):0;const reversed=reduced>0&&Math.abs(after)>epsilon&&Math.sign(after)!==Math.sign(before);
      if(reduced>0&&f.oid!==undefined)closeOids.add(String(f.oid));
      if(Math.abs(before)<epsilon){pos.net=0;pos.eligible=true;}
      const exitFee=reversed?usdFee*reduced/q:usdFee;pos.net+=pnl-exitFee;
      if(reduced>0&&(Math.abs(after)<epsilon||reversed)){
        if(pos.eligible&&feeToken==='USDC'){if(pos.net>1e-8)wins++;else if(pos.net< -1e-8)losses++;else breakeven++;}
        pos.net=reversed?-(usdFee-exitFee):0;pos.eligible=true;
      }
      pos.qty=Math.abs(after)<epsilon?0:after;pos.gross+=pnl;pos.fees+=usdFee;pos.turnover+=px*q;pos.fills++;
      byCoin.set(coin,pos);gross+=pnl;fees+=usdFee;turnover+=px*q;
    }
    for(const r of fundingRows){const d=r.delta;if(d?.type!=='funding'||!knownCoins.has(String(d.coin))){warnings.push('UNSUPPORTED_FUNDING_RECORD');continue;}const value=num(d.usdc,'funding');funding+=value;const p=byCoin.get(d.coin)||{qty:0,net:0,eligible:false,gross:0,fees:0,turnover:0,funding:0,fills:0};p.funding+=value;byCoin.set(d.coin,p);}
    // Only classify unambiguous external USDC deposits/withdrawals. Unknown transfers,
    // vault/spot/staking activity, etc. must be reviewed rather than guessed.
    for(const r of cashRows){if(r===fundingAnchor)continue;const d=r.delta||{},type=String(d.type||'unknown');
      if(type==='deposit'){externalFlow+=Math.abs(num(d.usdc,'deposit'));}
      else if(type==='withdraw'){externalFlow-=Math.abs(num(d.usdc,'withdraw'));withdrawalFees+=Math.abs(num(d.fee??0,'withdraw_fee'));}
      else {unsupportedCash[type]=(unsupportedCash[type]||0)+1;warnings.push('UNCLASSIFIED_LEDGER_UPDATE:'+type);}
    }
    const livePositions=new Map<string,number>(account.positions.map((p:any)=>[String(p.coin),Number(p.qty)] as [string,number]));
    for(const [coin,p] of byCoin){if(Math.abs(p.qty-(livePositions.get(coin)||0))>1e-8*Math.max(1,Math.abs(p.qty)))warnings.push('CURRENT_POSITION_MISMATCH:'+coin);}
    for(const [coin,qty] of livePositions){if(!byCoin.has(coin)&&Math.abs(qty)>1e-8)warnings.push('OPEN_POSITION_WITHOUT_FILLS:'+coin);}
    // Portfolio points are only approximate reference points; never force them to match.
    const series=portfolio.find((p:any)=>Array.isArray(p)&&p[0]==='allTime')?.[1];
    const points=Array.isArray(series?.accountValueHistory)?series.accountValueHistory.filter((x:any)=>Array.isArray(x)&&Number.isFinite(Number(x[0]))&&Number.isFinite(Number(x[1]))):[];
    const nearest=points.length?points.reduce((a:any,b:any)=>Math.abs(Number(a[0])-start)<Math.abs(Number(b[0])-start)?a:b):null;
    const pnl=gross-fees+funding-withdrawalFees+balances.unrealized-initialUnreal;
    const reference=this.lifetimeReferenceCapital;
    const expected=reference+externalFlow+pnl,diff=balances.equity-expected;
    if(Math.abs(diff)>0.05)warnings.push('EQUITY_RECONCILIATION_DIFFERENCE');
    const issues=[...new Set(warnings)],verified=issues.length===0;
    const result={version:2,start_ms:start,captured_at:captured,history_end_ms:end,capital_reference_usd:reference,initial_flat:true,initial_unrealized_usd:initialUnreal,
      baseline_type:'CONFIRMED_INCOMING_INITIAL_FUNDING',initial_capital_basis:'USER_CONFIRMED_REFERENCE_100_NOT_INDEPENDENT_EXCHANGE_SNAPSHOT',initial_funding_usd:this.lifetimeFundingAmount,initial_funding_included_in_external_flow:false,initial_funding_verified:true,initial_funding:{time:start,delta:fd},
      scope:'WHOLE_ACCOUNT_DEFAULT_USDC_PERPS_NOT_COPY_ONLY',equity_usd:balances.equity,unadjusted_equity_roi_pct:(balances.equity-reference)/reference*100,realized_gross_usd:gross,fees_usd:fees,realized_net_usd:gross-fees,funding_usd:funding,withdrawal_fees_usd:withdrawalFees,external_net_flow_usd:externalFlow,unrealized_usd:balances.unrealized,turnover_usd:turnover,fill_count:fills.size,closing_orders:closeOids.size,
      open_positions:account.positions.length,expected_equity_usd:expected,equity_difference_usd:diff,calculated_pnl_usd:pnl,roi_by_fills_pct:verified?pnl/reference*100:null,roi_by_equity_pct:verified?(balances.equity-reference-externalFlow)/reference*100:null,
      complete_positions_win_rate_pct:verified&&body.initial_flat&&wins+losses+breakeven>0?wins/(wins+losses+breakeven)*100:null,closed_position_wins:wins,closed_position_losses:losses,closed_position_breakeven:breakeven,win_rate_definition:'Fully closed flat-to-flat position episodes; net trading P/L after execution fees, excluding funding; reversals split at zero.',
      verification:verified?'RECONCILED_WITHIN_0.05_USD':'REVIEW_REQUIRED',warnings:issues,history_proven_complete:false,history_note:'Exchange retention and confirmed start determine coverage; reconciliation is not independent proof of complete history.',non_usdc_fees:nonUsdcFees,unclassified_ledger_updates:unsupportedCash,
      cash_movements:cashRows.slice(0,100).map((r:any)=>({time:r.time,delta:r.delta})),cash_movement_count:cashRows.length,post_initial_funding_movement_count:cashRows.length-1,funding_record_count:fundingRows.length,portfolio_nearest_start:nearest?{time:Number(nearest[0]),equity:Number(nearest[1])}:null,
      coins:[...byCoin].map(([coin,p])=>({coin,...p,live_qty:livePositions.get(coin)||0})),requests};
    // An unsuccessful transport attempt never overwrites the last saved report.
    await db.prepare('INSERT INTO live_copy_lifetime_accounting_v1(wallet,updated_at,report_json) VALUES(?,?,?) ON CONFLICT(wallet) DO UPDATE SET updated_at=excluded.updated_at,report_json=excluded.report_json').bind(user,captured,JSON.stringify(result)).run();
    return result;
  }

  private liveOverviewCache:{at:number;sessionStart:number|null;data:any}|null=null;
  // A bad source signal is not an exchange-order failure. Drop its local copy
  // history only when no confirmed exchange exposure or unresolved order exists.
  // Never erase ledger fills or pretend an open Hyperliquid position is flat.
  private async cancelBadSignal(coin:string,fillId:string,reason:string){
    const s=await this.load();
    const ledger=await this.ledger();
    const unresolved=Object.values(ledger.intents).some(i=>i.coin===coin&&
      ['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
    if(unresolved){
      this.audit(s,'SIGNAL_CANCEL_REQUIRES_RECONCILIATION',coin,reason);
      await this.save(s);
      return false;
    }
    const ownQty=ledger.confirmedByCoin[coin]||0;
    if(Math.abs(ownQty)>1e-9){
      // A rejected *source* fill must not suspend an already live coin.
      // Keep exchange-confirmed quantity and the ledger. Re-anchor only from
      // the NEXT fresh source fill, so old queued fills cannot trigger catch-up orders.
      if(s.coins[coin]){
        s.coins[coin].needsSourceRebase=true;
        this.audit(s,'SIGNAL_CANCELLED_POSITION_CONTINUES',coin,
          `${reason}; own_qty=${ownQty}; next_fresh_fill_rebases`);
      }else{
        // A ledger position without a matching controller state is NOT safe
        // to recreate from a source fill: we lack its last execution anchor.
        this.audit(s,'SIGNAL_CANCEL_REQUIRES_RECONCILIATION',coin,
          `${reason}; own_qty=${ownQty}; missing_coin_state`);
        await this.save(s);
        return false;
      }
    }else{
      delete s.coins[coin];
      this.audit(s,'SIGNAL_CANCELLED_COIN_RESET',coin,reason);
    }
    s.seen[`${coin}:${fillId}`]=Date.now();
    await this.save(s);
    return true;
  }
  private readonly RATE_KEY='live_copy_v23_stage15_read_rate_retry_after';
  private async markMids():Promise<Record<string,string>>{
    if(this.markCache&&Date.now()-this.markCache.at<2000)return this.markCache.mids;
    const r=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'allMids'})});
    if(!r.ok)throw Error('MARK_PRICE_HTTP_'+r.status);
    const mids=await r.json() as Record<string,string>;
    this.markCache={at:Date.now(),mids};return mids;
  }
  private async restoreRateBackoff(){
    const until=Math.max(await this.state.storage.get<number>(this.RATE_KEY)||0,await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY)||0);
    restoreRateDeadline(until);
  }
  private async persistRateBackoff(){
    const until=rateDeadline();
    if(until>Date.now()&&until>(await this.state.storage.get<number>(this.RATE_KEY)||0))await this.state.storage.put(this.RATE_KEY,until);
  }
  private async deferRateLimit(coin:string,detail:string){
    // A local backoff rejection must not extend itself indefinitely.
    const existing=Math.max(rateDeadline(),await this.state.storage.get<number>(this.RATE_KEY)||0);
    const retryAfter=existing>Date.now()?existing:Date.now()+60_000;
    restoreRateDeadline(retryAfter);
    await this.state.storage.put(this.RATE_KEY,retryAfter);
    const latest=await this.load();this.audit(latest,'HYPERLIQUID_RATE_LIMIT_BACKOFF',coin,detail.slice(0,160));await this.save(latest);
    return retryAfter;
  }
  constructor(private state:State,private env:Env){}
  private async load(){
    const s=await this.state.storage.get<Snapshot>(KEY)||fresh();
    // One-time migration: show skips still present in older event history.
    if(!s.skippedCoins){
      s.skippedCoins={};
      for(const event of [...s.recent].reverse()){
        if(!event.coin||!/SKIP|EXCLUDED|SIGNAL_CANCELLED|NEW_ENTRY_REJECTED/.test(event.kind))continue;
        const old=s.skippedCoins[event.coin];
        s.skippedCoins[event.coin]={at:event.at,kind:event.kind,reason:event.detail?.trim()||event.kind,count:(old?.count||0)+1};
      }
    }
    return s;
  }
  private async save(s:Snapshot){await this.state.storage.put(KEY,s);}
  private makerTestActive(s:Snapshot){return LIVE_COPY_MAKER_TEST&&s.fastMakerStartedAt===s.startedAt&&s.makerTestStartedAt===s.startedAt&&this.liveAuthorized(s);}
  private makerFallbackActive(s:Snapshot){return this.makerTestActive(s)&&s.makerFallbackStartedAt===s.startedAt;}
  private async makerPending(){return await this.state.storage.get<MakerPending|null>(MAKER_PENDING_KEY)||null;}
  private async sourceRecoveries(){return await this.state.storage.get<Record<string,MakerPending>>(SOURCE_RECOVERY_KEY)||{};}
  private recoveryReason(reason:string){return reason==='Error: FALLBACK_SOURCE_SNAPSHOT_NOT_YET_MATCHED'||reason==='Error: FALLBACK_SOURCE_CHAIN_GAP';}
  private async parkSourceRecovery(p:MakerPending,reason:string,observedTarget:number|undefined):Promise<boolean>{
    const now=Date.now();
    if(p.policy===FAST_MAKER_POLICY||!this.recoveryReason(reason)||!Number.isFinite(observedTarget)||Math.sign(observedTarget!)!==Math.sign(p.sourceTarget)||Math.abs(observedTarget!)<Math.abs(p.sourceTarget)-1e-7||p.fallbackWaited||p.recoveryRetry||!p.terminal||now+LIVE_COPY_FALLBACK_RETRY_MS+1500>=p.createdAt+LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS||now<rateDeadline())return false;
    const snap=await this.load();const ledger=await this.ledger();const parent=ledger.intents[p.intentId];
    const cursor=await this.state.storage.get<{session:string;rowid:number}>('live_copy_v23_d1_cursor');
    if(!cursor||!cursor.session||!p.sourceCursor||p.sourceCursor.session!==cursor.session||p.sourceCursor.rowid>cursor.rowid||!this.makerFallbackActive(snap)||snap.startedAt!==p.sessionStartedAt||!parent?.makerOutcome||ledger.intents['MAKER_FALLBACK:'+p.intentId]||ledger.suspendedCoins[p.coin]||(await this.marketCloseTasks())[p.coin])return false;
    const queue=await this.sourceRecoveries();if(queue[p.coin])return false;
    p.fallbackWaited=true;
    p.recoveryAnchor={session:p.sourceCursor.session,rowid:p.sourceCursor.rowid,resumeFloor:await this.state.storage.get<number>('live_copy_v23_source_resume_floor')||0,queuedAt:now,notBefore:now+LIVE_COPY_FALLBACK_RETRY_MS,observedTarget:observedTarget!};
    // Terminal receipt/parent already durable. Queue BEFORE releasing the global
    // lane. If interrupted, the original global journal sees the same parked id.
    queue[p.coin]=p;await this.state.storage.put(SOURCE_RECOVERY_KEY,queue);
    parent.sourceRecoveryQueuedAt=now;parent.sourceRecoveryReason=reason;
    await this.state.storage.put('live_copy_v23_ledger',ledger);
    this.audit(snap,'WAIT_SOURCE_SYNC',p.coin,`intent=${p.intentId}; reason=${reason}; not_before=${p.recoveryAnchor.notBefore}; expires=${p.createdAt+LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS}; observed_target=${observedTarget}`);await this.save(snap);
    return true;
  }
  private async finishSourceRecovery(p:MakerPending,reason:string,child?:LiveLedger['intents'][string]){
    const queue=await this.sourceRecoveries();if(queue[p.coin]?.intentId!==p.intentId)return;
    const parked=queue[p.coin];const anchor=parked.recoveryAnchor!;
    const ledger=await this.ledger();const parent=ledger.intents[p.intentId];
    if(!parent)throw Error('SOURCE_RECOVERY_PARENT_MISSING');
    const storedChild=ledger.intents['MAKER_FALLBACK:'+p.intentId];
    if(storedChild&&!child&&!parent.sourceRecoveryFinishedAt)throw Error('SOURCE_RECOVERY_CHILD_WITHOUT_JOURNAL');
    child=storedChild||child;
    const first=!parent.sourceRecoveryFinishedAt;
    if(first){
      parent.sourceRecoveryQueuedAt=anchor.queuedAt;
      parent.sourceRecoveryFinishedAt=Date.now();
      parent.sourceRecoveryOutcome=child&&['UNKNOWN','SUBMITTING','PREPARED','PARTIAL'].includes(child.status)?'UNCONFIRMED':child&&child.confirmedFillQty>0?(parent.confirmedFillQty+child.confirmedFillQty+1e-9>=parent.requestedQty?'RECOVERED':'PARTIAL'):/EXPIRED|EVENT_INVALID_OR_STALE|SNAPSHOT_INVALID_OR_STALE/.test(reason)?'EXPIRED':'CANCELLED';
      parent.sourceRecoveryReason=reason;
      // A child (including an unknown write) must NEVER be called a skipped IOC.
      if(!child&&!parent.makerFallbackSkip)parent.makerFallbackSkip=reason;
      await this.state.storage.put('live_copy_v23_ledger',ledger);
    }
    // Repeat the idempotent anchor update even if a restart happened after
    // committing the parent outcome but before writing the controller snapshot.
    const snap=await this.load();const coin=snap.coins[p.coin];
    if(coin&&coin.lastFillId===parent.sourceFillId){
      coin.confirmedOwnQty=ledger.confirmedByCoin[p.coin]||0;
      if(anchor.heldThrough!==undefined||/REDUCTION_OR_REVERSAL|CHAIN_GAP|REDUCED_OR_REVERSED/.test(parent.sourceRecoveryReason||reason))coin.needsSourceRebase=true;
      if(p.freshEntry&&Math.abs(coin.confirmedOwnQty)>1e-9&&Math.abs(p.sourceTarget)>1e-10){coin.scale=Math.abs(coin.confirmedOwnQty)/Math.abs(p.sourceTarget);coin.reversalAccumulating=false;}
    }
    if(first)this.audit(snap,'SOURCE_RECOVERY_'+parent.sourceRecoveryOutcome,p.coin,`intent=${p.intentId}; reason=${reason}; wait_ms=${parent.sourceRecoveryFinishedAt!-anchor.queuedAt}`);
    await this.save(snap);
    delete queue[p.coin];await this.state.storage.put(SOURCE_RECOVERY_KEY,queue);
  }
  private async cancelSourceRecoveries(reason:string,onlyCoin?:string){
    const pending=await this.makerPending();
    for(const p of Object.values(await this.sourceRecoveries())){
      if(onlyCoin&&p.coin!==onlyCoin)continue;
      if(pending?.intentId===p.intentId)continue; // existing journal owns settlement
      const child=(await this.ledger()).intents['MAKER_FALLBACK:'+p.intentId];
      if(child&&!(await this.ledger()).intents[p.intentId]?.sourceRecoveryFinishedAt)throw Error('SOURCE_RECOVERY_CHILD_WITHOUT_JOURNAL');
      await this.finishSourceRecovery(p,reason);
    }
  }
  // Hold only genuine, fresh same-side increases for this coin. Reductions,
  // reversals and invalid/old data retire the deferred intent before normal sync.
  private holdRecoveryRow(p:MakerPending,row:MakerTailRow,e:any,sourceAt:number,resumeFloor:number){
    const a=p.recoveryAnchor;const before=e?.target_before,after=e?.target_after,price=e?.price;
    return !!a&&row.session_id===a.session&&resumeFloor===a.resumeFloor&&Date.now()<p.createdAt+LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS&&
      row.fill_id!==undefined&&!!row.fill_id&&e?.source==='HYPERLIQUID_PUBLIC_FILL'&&e?.recovered_from_verified_skipped_fill!==true&&
      !['GAP_CLOSE','RESYNC_CLOSE','RESYNC_REVERSAL','SOURCE_FAST_RESUME'].includes(row.action)&&
      [before,after,price,sourceAt].every(finite)&&price>0&&sourceAt>=Number(p.sourceTime)&&sourceAt>resumeFloor&&sourceAt>=Number(p.sessionStartedAt)&&Date.now()-sourceAt<=120_000&&sourceAt-Date.now()<=30_000&&
      Math.sign(before)===Math.sign(p.sourceTarget)&&Math.sign(after)===Math.sign(p.sourceTarget)&&Math.abs(after)>Math.abs(before)+1e-10;
  }
  // Run only from ordinary serialized /sync, after normal closes and D1 rows.
  // One deferred attempt per tick; no dedicated polling alarm or historical replay.
  private async recoverSourceOnce(cursor:{session:string;rowid:number}){
    if(await this.makerPending()||Date.now()<rateDeadline())return;
    const queue=await this.sourceRecoveries();if(!Object.keys(queue).length)return;
    const snap=await this.load();const floor=await this.state.storage.get<number>('live_copy_v23_source_resume_floor')||0;
    const tasks=await this.marketCloseTasks();
    for(const p of Object.values(queue).sort((a,b)=>a.createdAt-b.createdAt)){
      const a=p.recoveryAnchor;
      if(!a||!this.makerFallbackActive(snap)||snap.startedAt!==p.sessionStartedAt||a.session!==cursor.session||a.resumeFloor!==floor||cursor.rowid<a.rowid||tasks[p.coin]){
        await this.finishSourceRecovery(p,'SOURCE_SESSION_OR_RESUME_CHANGED');continue;
      }
      if(Date.now()>=p.createdAt+LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS){await this.finishSourceRecovery(p,'SOURCE_RECOVERY_EXPIRED');continue;}
      if(Date.now()<a.notBefore)continue;
      // Promote only for the actual verification/write; the existing global
      // write-ahead journal handles crashes and ambiguous exchange outcomes.
      p.recoveryRetry=true;p.nextAt=Date.now();
      await this.state.storage.put(MAKER_PENDING_KEY,p);
      await this.resolveMakerPending();return;
    }
  }
  private makerStats(ledger:LiveLedger){
    const empty=()=>({attempts:0,filled:0,partial:0,missed:0,other_rejected:0,pending:0,fallback_attempts:0,fallback_recovered:0,fallback_partial:0,fallback_skipped:0,actual_missed:0,incomplete:0,fallback_pending:0});
    const all=empty(),byKind={OPEN:empty(),ADD:empty(),PARTIAL_CLOSE:empty(),OTHER:empty()};
    const skipReasons:Record<string,number>={},missReasons:Record<string,number>={};
    const addReason=(map:Record<string,number>,key:string)=>{map[key]=(map[key]||0)+1;};
    const classify=(reason:string)=>{
      if(/HTTP_429|API_BACKOFF|RATE_LIMIT/i.test(reason))return 'API_429';
      if(/FALLBACK_NO_EXECUTABLE_REMAINDER/.test(reason)){
        const val=(k:string)=>{const m=reason.match(new RegExp(k+'=([-+0-9.eE]+)'));return m?Number(m[1]):NaN;};
        const px=val('mark'),m=val('margin_room'),c=val('cap_room'),t=val('target_room'),r=val('remaining'),x=val('exchange_qty_room');
        const limits=[['MARGIN',m],['CAP',c],['TARGET_REMAINDER',t],['MINIMUM_REMAINDER',r],['EXCHANGE_SIZE_LIMIT',x]] as const;
        const valid=limits.filter(v=>Number.isFinite(v[1]));
        if(px>0&&valid.length){const min=Math.min(...valid.map(v=>v[1]));const tied=valid.filter(v=>Math.abs(v[1]-min)<1e-9);if(tied.length===1)return tied[0][0];}
        return 'NO_EXECUTABLE_REMAINDER';
      }
      if(/INSUFFICIENT.*MARGIN|PERPMARGINREJECTED|INSUFFICIENT.*BALANCE|MARGIN.*CANCEL/i.test(reason))return 'MARGIN';
      if(/STALE_SOURCE_PRICE/.test(reason))return 'PRICE_DEVIATION';
      if(/SNAPSHOT_NOT_YET_MATCHED/.test(reason))return 'SOURCE_NOT_MATCHED';
      if(/REDUCTION_OR_REVERSAL|REDUCED_OR_REVERSED|OWN_DIRECTION_CHANGED|CLOSE_OBLIGATION/.test(reason))return 'SOURCE_REDUCTION_OR_REVERSAL';
      if(/EXPIRED|EVENT_INVALID_OR_STALE|SNAPSHOT_INVALID_OR_STALE|NO_LONGER_AUTHORIZED_OR_FRESH/.test(reason))return 'EXPIRED_OR_STALE';
      if(/CHAIN|BACKLOG|SESSION_OR_RESUME|SOURCE_CURSOR|SOURCE_ANCHOR/.test(reason))return 'SOURCE_CHAIN';
      if(/STOPPED|SESSION_CHANGED|SUSPENDED|ACCOUNT_CHANGED/.test(reason))return 'STOP_OR_SESSION';
      if(/CAP|MAX_POSITION/i.test(reason))return 'CAP_OR_EXCHANGE_LIMIT';
      if(/NO_REMAINDER/.test(reason))return 'NO_REMAINDER';
      if(/TERMINAL_NOT_ELIGIBLE/.test(reason))return 'MAKER_NOT_ELIGIBLE';
      if(/PENDING|OWNERSHIP|UNVERIFIED|UNKNOWN/.test(reason))return 'UNVERIFIED';
      return reason?'OTHER':'UNAVAILABLE';
    };
    let recoveryQueued=0,recoveryWaiting=0,recoveryRecovered=0,recoveryPartial=0,recoveryCancelled=0,recoveryExpired=0,recoveryUnknown=0,recoveryChanged=0,recoveryMs=0,recoveryN=0;
    let firstAt:number|null=null,legacyAttempts=0,makerMs=0,makerN=0,takerMs=0,takerN=0,e2eMs=0,e2eN=0,makerNotional=0,feeNotional=0,actualFee=0,feeN=0,makerFillN=0;
    for(const i of Object.values(ledger.intents)){
      if(!i.makerTest||i.makerPolicy!==FAST_MAKER_POLICY)continue;
      if(!i.makerFallbackEnabled){legacyAttempts++;continue;}
      const k=i.kind==='OPEN'?byKind.OPEN:i.kind==='ADD'?byKind.ADD:i.kind==='PARTIAL_CLOSE'?byKind.PARTIAL_CLOSE:byKind.OTHER;
      const inc=(field:keyof typeof all)=>{all[field]++;k[field]++;};
      inc('attempts');firstAt=firstAt===null?i.createdAt:Math.min(firstAt,i.createdAt);
      if(i.makerOutcome==='FILLED')inc('filled');else if(i.makerOutcome==='PARTIAL')inc('partial');else if(i.makerOutcome==='NO_FILL')inc('missed');else if(i.makerOutcome==='OTHER_REJECTED')inc('other_rejected');else {inc('pending');continue;}
      if(i.confirmedFillQty>0){
        makerFillN++;
        if(Number(i.makerConfirmedAt)>=i.createdAt){makerMs+=i.makerConfirmedAt!-i.createdAt;makerN++;}
        if(Number(i.makerAveragePrice)>0&&Number.isFinite(i.makerAveragePrice)){
          const n=i.confirmedFillQty*i.makerAveragePrice!;makerNotional+=n;
          if(Number.isFinite(i.makerFeeUsd)){feeNotional+=n;actualFee+=i.makerFeeUsd!;feeN++;}
        }
      }
      const child=ledger.intents['MAKER_FALLBACK:'+i.id];
      if(i.sourceRecoveryQueuedAt){
        recoveryQueued++;
        if(!i.sourceRecoveryFinishedAt)recoveryWaiting++;
        else{
          const recoveryOutcome=child&&['UNKNOWN','SUBMITTING','PREPARED','PARTIAL'].includes(child.status)?'UNCONFIRMED':child&&child.confirmedFillQty>0?(i.confirmedFillQty+child.confirmedFillQty+1e-9>=i.requestedQty?'RECOVERED':'PARTIAL'):i.sourceRecoveryOutcome==='UNCONFIRMED'&&child?'CANCELLED':i.sourceRecoveryOutcome;
          if(recoveryOutcome==='RECOVERED')recoveryRecovered++;else if(recoveryOutcome==='PARTIAL')recoveryPartial++;else if(recoveryOutcome==='EXPIRED')recoveryExpired++;else if(recoveryOutcome==='UNCONFIRMED')recoveryUnknown++;else recoveryCancelled++;
          if(/REDUCTION|REVERSAL|REDUCED_OR_REVERSED/.test(i.sourceRecoveryReason||''))recoveryChanged++;
          if((i.sourceRecoveryOutcome==='RECOVERED'||i.sourceRecoveryOutcome==='PARTIAL')&&i.sourceRecoveryFinishedAt>=i.sourceRecoveryQueuedAt){recoveryMs+=i.sourceRecoveryFinishedAt-i.sourceRecoveryQueuedAt;recoveryN++;}
        }
      }
      if(child)inc('fallback_attempts');
      if(i.makerOutcome==='FILLED')continue;
      if(child&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(child.status)){inc('fallback_pending');continue;}
      if(!child&&!i.makerFallbackSkip){inc('fallback_pending');continue;}
      if(i.makerFallbackSkip){inc('fallback_skipped');addReason(skipReasons,classify(i.makerFallbackSkip==='MAKER_TERMINAL_NOT_ELIGIBLE'&&i.lastError?i.lastError:i.makerFallbackSkip));}
      const combined=i.confirmedFillQty+(child?.confirmedFillQty||0);
      if(child&&child.confirmedFillQty>0&&Number(child.fallbackConfirmedAt)>=child.createdAt){takerMs+=child.fallbackConfirmedAt!-child.createdAt;takerN++;e2eMs+=child.fallbackConfirmedAt!-i.createdAt;e2eN++;}
      if(child&&combined+1e-9>=i.requestedQty)inc('fallback_recovered');else if(child&&child.confirmedFillQty>0)inc('fallback_partial');
      if(combined<=1e-9){inc('actual_missed');addReason(missReasons,classify(i.makerFallbackSkip==='MAKER_TERMINAL_NOT_ELIGIBLE'&&i.lastError?i.lastError:i.makerFallbackSkip||child?.fallbackRejectDetail||child?.lastError||''));}
      else if(combined+1e-9<i.requestedQty)inc('incomplete');
    }
    const resolved=all.filled+all.partial+all.missed;
    return {...all,first_at:firstAt,miss_pct:resolved?100*all.missed/resolved:null,legacy_attempts:legacyAttempts,by_kind:byKind,
      fallback_skip_reasons:skipReasons,actual_miss_reasons:missReasons,
      source_recovery:{queued:recoveryQueued,waiting:recoveryWaiting,recovered:recoveryRecovered,partial:recoveryPartial,cancelled:recoveryCancelled,expired:recoveryExpired,unconfirmed:recoveryUnknown,position_changed:recoveryChanged,avg_ms:recoveryN?recoveryMs/recoveryN:null,samples:recoveryN},
      timing:{maker_avg_ms:makerN?makerMs/makerN:null,maker_samples:makerN,taker_avg_ms:takerN?takerMs/takerN:null,taker_samples:takerN,end_to_end_avg_ms:e2eN?e2eMs/e2eN:null,end_to_end_samples:e2eN},
      fees:{maker_fill_intents:makerFillN,verified_fee_intents:feeN,confirmed_maker_notional_usd:makerNotional,verified_fee_notional_usd:feeNotional,verified_maker_fee_usd:feeN?actualFee:null,estimated_savings_verified_usd:feeN?feeNotional*0.00045-actualFee:null,estimated_savings_all_usd:makerNotional*0.00030,reference_taker_rate:0.00045,reference_maker_rate:0.00015}};
  }
  // One IOC child per ALO intent. Its distinct CLOID is never reused. If a
  // restart occurs after the durable SUBMITTING write, treat the IOC as unknown
  // rather than sending it a second time (even if it may never have reached HL).
  private async finishMakerFallback(p:MakerPending,verifiedAccount?:Awaited<ReturnType<typeof readLiveAccount>>):Promise<'PARKED'|void>{
    let ledger=await this.ledger();const parent=ledger.intents[p.intentId];
    if(!parent||!parent.makerOutcome||!parent.makerFallbackEnabled)return;
    if(parent.makerOutcome==='FILLED')return;
    const childId='MAKER_FALLBACK:'+p.intentId;
    let child=ledger.intents[childId];
    if(!child&&parent.makerFallbackSkip)return;
    const parked=(await this.sourceRecoveries())[p.coin];
    if(!child&&parked?.intentId===p.intentId&&!p.recoveryRetry){
      p.recoveryAnchor=parked.recoveryAnchor;p.fallbackWaited=true;
      if(!parent.sourceRecoveryQueuedAt){parent.sourceRecoveryQueuedAt=parked.recoveryAnchor!.queuedAt;await this.state.storage.put('live_copy_v23_ledger',ledger);}
      return 'PARKED';
    }
    const skip=async(reason:string)=>{
      const latest=await this.ledger();latest.intents[p.intentId].makerFallbackSkip=reason;
      await this.state.storage.put('live_copy_v23_ledger',latest);
      const snap=await this.load();this.audit(snap,'TAKER_FALLBACK_NOT_SENT',p.coin,reason);await this.save(snap);
    };
    if(!child){
      // Never fallback after non-price-related rejection, forced exchange cancel,
      // or unverified order outcome. Legacy pilot orders are not migrated to IOC.
      const eligible=p.terminal?.reason==='POST_ONLY_WOULD_MATCH'||p.terminal?.reason==='MAKER_LOCAL_PRICE_PRECHECK'||p.terminal?.reason==='ALO_TERMINAL_badAloPxRejected'||
        (p.terminal?.reason==='ALO_TERMINAL_canceled'&&p.cancelRequested===true);
      if(!p.fallbackEnabled||!eligible){await skip('MAKER_TERMINAL_NOT_ELIGIBLE');return;}
      if(p.policy!==FAST_MAKER_POLICY){await skip('STOPPED_OR_SESSION_CHANGED');return;}
      const remaining=round(p.qty-parent.confirmedFillQty);
      if(remaining<=0){await skip('NO_REMAINDER');return;}
      const fresh=(time=Number(p.sourceTime),price=Number(p.sourcePrice))=>Number.isFinite(time)&&Number.isFinite(price)&&price>0&&
        Date.now()-time<=120_000&&time-Date.now()<=30_000&&
        Date.now()-p.createdAt<=LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS;
      let account:Awaited<ReturnType<typeof readLiveAccount>>,mark:number,qty:number,observedTarget:number|undefined;
      try{
        const snap=await this.load();await this.restoreLiveArm(snap);
        if(!this.makerFallbackActive(snap)||snap.startedAt!==p.sessionStartedAt)throw Error('STOPPED_OR_SESSION_CHANGED');
        if(!fresh())throw Error('SOURCE_SIGNAL_EXPIRED');
        if(Date.now()<rateDeadline())throw Error('API_BACKOFF');
        const coinState=snap.coins[p.coin];
        if(!coinState||coinState.suspended||coinState.lastFillId!==parent.sourceFillId||Math.abs(coinState.lastWhaleTarget-p.sourceTarget)>1e-7)throw Error('COIN_SUSPENDED_OR_ANCHOR_CHANGED');
        if((await this.marketCloseTasks())[p.coin])throw Error('CLOSE_OBLIGATION_PENDING');
        if((await this.state.storage.get<Record<string,unknown>>('live_copy_v23_pending_exchange')||{})[p.coin])throw Error('COIN_EXCHANGE_PENDING');
        const cursor=await this.state.storage.get<{session:string;rowid:number}>('live_copy_v23_d1_cursor');
        if(!this.env.DB||!cursor)throw Error('SOURCE_CURSOR_UNAVAILABLE');
        const resumeFloor=await this.state.storage.get<number>('live_copy_v23_source_resume_floor')||0;
        const anchor=p.recoveryRetry?p.recoveryAnchor:undefined;
        if(p.recoveryRetry&&(!anchor||!Number.isFinite(anchor.observedTarget)||anchor.session!==cursor.session||anchor.resumeFloor!==resumeFloor||cursor.rowid<anchor.rowid))throw Error('FALLBACK_SOURCE_SESSION_OR_RESUME_CHANGED');
        if(ledger.suspendedCoins[p.coin]||Object.values(ledger.intents).some(i=>i.coin===p.coin&&i.id!==p.intentId&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status)))throw Error('COIN_EXCHANGE_PENDING');
        // Same single fresh source snapshot as V1; no new polling loop.
        const requested=Date.now();
        const source:any=await M_live_copy_execution_v2_3.makerInfo({type:'clearinghouseState',user:M_multi_coin_watch.MC_WALLET},this.env);
        const received=Date.now();const reported=Number(source?.time);
        if(!Array.isArray(source?.assetPositions)||received-requested>10_000||
          (Number.isFinite(reported)&&reported>0&&(reported<requested-10_000||reported>received+1_000)))throw Error('SOURCE_SNAPSHOT_INVALID_OR_STALE');
        const targets=new Map<string,number>();
        for(const e of source.assetPositions){const pos=e?.position;const q=Number(pos?.szi);
          if(typeof pos?.coin!=='string'||pos.szi===null||pos.szi===undefined||pos.szi===''||!Number.isFinite(q)||targets.has(pos.coin))throw Error('SOURCE_POSITION_INVALID');
          targets.set(pos.coin,q);
        }
        observedTarget=targets.get(p.coin)||0;
        // Inspect only the bounded tail, including target/price. A newer event is
        // allowed only if every link is genuine, fresh, same-side increasing
        // and the chain terminates at the independently observed live target.
        const tail=await this.env.DB.prepare('SELECT rowid,session_id,coin,fill_id,action,at,payload FROM mc_watch_events WHERE rowid>? ORDER BY rowid ASC LIMIT 101').bind(anchor?.rowid??cursor.rowid).all<MakerTailRow>();
        if(anchor){
          const originals=tail.results.filter(r=>r.coin===p.coin&&r.fill_id===parent.sourceFillId);
          if(originals.length!==1)throw Error('FALLBACK_SOURCE_ANCHOR_UNVERIFIED');
          const original=originals[0];let e:any;try{e=JSON.parse(original.payload);}catch{throw Error('FALLBACK_SOURCE_ANCHOR_UNVERIFIED');}
          const at=Number(original.at)<1e11?Number(original.at)*1000:Number(original.at);
          const before=e?.target_before,after=e?.target_after;
          if(original.session_id!==anchor.session||e?.source!=='HYPERLIQUID_PUBLIC_FILL'||e?.recovered_from_verified_skipped_fill===true||['GAP_CLOSE','RESYNC_CLOSE','RESYNC_REVERSAL','SOURCE_FAST_RESUME'].includes(original.action)||
            ![before,after,e?.price,at].every(finite)||Math.abs(after-p.sourceTarget)>1e-7||e.price!==p.sourcePrice||at!==p.sourceTime||at<=resumeFloor||
            (Math.abs(before)>1e-10&&Math.sign(before)!==Math.sign(after))||Math.abs(after)<=Math.abs(before)+1e-10)throw Error('FALLBACK_SOURCE_ANCHOR_UNVERIFIED');
        }
        const sourceArgs={rows:tail.results,session:cursor.session,coin:p.coin,fillId:parent.sourceFillId,target:p.sourceTarget,price:Number(p.sourcePrice),time:Number(p.sourceTime),sourceTarget:observedTarget,startedAt:snap.startedAt!,resumeFloor,now:Date.now()};
        const latestSource=parent.reduceOnly?fastMakerReductionSource(sourceArgs):makerFallbackSourceV2({...sourceArgs,repairOrder:!!anchor,observedTarget:anchor?.observedTarget});
        account=verifiedAccount||await readLiveAccount(this.env,this.state.storage);
        if(account.masterAccount.toLowerCase()!==p.wallet)throw Error('ACCOUNT_CHANGED');
        const asset=account.assetMeta.find(a=>a.coin===p.coin);
        if(!asset||asset.assetId!==p.assetId||asset.szDecimals!==p.szDecimals||!Number.isFinite(Number(asset.maxLeverage))||Number(asset.maxLeverage)<1)throw Error('ASSET_METADATA_CHANGED');
        const own=account.positions.find(x=>x.coin===p.coin)?.qty||0;
        assertPositionOwned(ledger,p.coin,own,p.szDecimals);
        if(!parent.reduceOnly&&own!==0&&Math.sign(own)!==(p.side==='BUY'?1:-1))throw Error('OWN_DIRECTION_CHANGED');
        mark=Number((await this.markMids())[p.coin]);
        if(!Number.isFinite(mark)||mark<=0||Math.abs(mark-latestSource.price)/mark>0.005)throw Error(`STALE_SOURCE_PRICE; source=${latestSource.price}; mark=${mark}; diff_pct=${mark>0?100*Math.abs(mark-latestSource.price)/mark:'INVALID'}; merged=${latestSource.merged}`);
        let marginDiagnostic='reduce-only; no margin increase',availableMargin:number|string='N/A';
        if(parent.reduceOnly){
          qty=fastMakerReductionQty({remaining,target:latestSource.target,scale:coinState.scale,own,mark,decimals:p.szDecimals,side:p.side});
        }else{
        const lev=Math.min(LIVE_COPY_PREFERRED_LEVERAGE,Number(asset.maxLeverage));
        // Existing conservative margin check, once; instead of all-or-nothing,
        // clip the IOC to remaining collateral, lot precision and coin cap.
        const margin=await this.entryMarginCheck(account,remaining*mark*1.0075*(1+0.00045*lev),lev,p.coin,p.side);
        let sized:ReturnType<typeof makerFallbackQtyV2>;
        try{sized=makerFallbackQtyV2({remaining,target:latestSource.target,scale:coinState.scale,own,mark,decimals:p.szDecimals,leverage:lev,available:margin.available,maxTradeQty:margin.maxQty});}catch(e){throw Error(String(e)+'; '+margin.diagnostic);}
        qty=sized.qty;marginDiagnostic=margin.diagnostic??"unknown";availableMargin=margin.available;
        }
        const latest=await this.load();
        if(!this.makerFallbackActive(latest)||latest.startedAt!==p.sessionStartedAt||!fresh(latestSource.time,latestSource.price)||Date.now()-received>10_000||Date.now()<rateDeadline())throw Error('FALLBACK_NO_LONGER_AUTHORIZED_OR_FRESH');
        this.audit(latest,'TAKER_FALLBACK_RECALCULATED',p.coin,`source_old=${p.sourceTarget}; source_latest=${latestSource.target}; merged=${latestSource.merged}; source_recovery=${!!anchor}; own=${own}; remaining=${remaining}; submit=${qty}; available_margin=${availableMargin}; mark=${mark}; source_price=${latestSource.price}; margin_check=${marginDiagnostic}`);
        await this.save(latest);
      }catch(e){
        const reason=String(e).slice(0,750);
        // A terminal Maker may wait locally, independently of other coins.
        // A real gap must still pass the SAME strict chain verification on retry.
        if(await this.parkSourceRecovery(p,reason,observedTarget))return 'PARKED';
        await skip(reason);return;
      }
      // Persist a SUBMITTING child before the single signed IOC. This is the
      // write-ahead fence: recovery never sends a child already in the ledger.
      ledger=M_live_copy_ledger_v2_3.prepareIntent(ledger,{id:childId,coin:p.coin,kind:parent.reduceOnly?'PARTIAL_CLOSE':parent.confirmedFillQty>0?'ADD':parent.kind,side:p.side,reduceOnly:parent.reduceOnly,requestedQty:qty,sourceFillId:parent.sourceFillId,makerFallbackOf:p.intentId},Date.now());
      ledger=M_live_copy_ledger_v2_3.markSubmitting(ledger,childId,Date.now());
      await this.state.storage.put('live_copy_v23_ledger',ledger);
      child=ledger.intents[childId];
      let result:M_live_copy_execution_v2_3.LiveResult;
      try{result=await executeLiveIoc(this.env,{intentId:childId,coin:p.coin,direction:p.side==='BUY'?'LONG':'SHORT',quantity:qty,reduceOnly:parent.reduceOnly,referencePrice:mark},account);}
      catch(e){result={ok:false,executed:false,status:'UNKNOWN_WRITE_OUTCOME',coin:p.coin,intentId:childId,raw:String(e)};}
      // Persist exact exchange receipt ahead of ledger settlement, not a planned fill.
      p.fallbackReceipt=result;p.fallbackReceiptAt=Date.now();await this.state.storage.put(MAKER_PENDING_KEY,p);
    }
    if(child.status==='SUBMITTING'){
      const r=p.fallbackReceipt;
      const validFill=r?.status==='FILLED'&&r.executed===true&&r.intentId===childId&&r.coin===p.coin&&
        Number.isFinite(r.filledQty)&&Number(r.filledQty)>0&&Number(r.filledQty)<=child.requestedQty+1e-9&&
        Number.isFinite(r.requestedQty)&&Math.abs(Number(r.requestedQty)-child.requestedQty)<=1e-9&&Number(r.averageFillPrice)>0;
      const rejected=r?.status==='REJECTED'&&r.executed===false&&r.intentId===childId&&r.coin===p.coin;
      const settled=M_live_copy_settlement_v2_3.settleExchangeReceipt(ledger,{intentId:childId,coin:p.coin,status:validFill?'FILLED':rejected?'REJECTED':'UNKNOWN_WRITE_OUTCOME',executed:!!validFill,
        filledQty:validFill?r!.filledQty:undefined,requestedQty:validFill?r!.requestedQty:undefined,oid:r?.oid},Date.now());
      ledger=settled.ledger;
      if(validFill&&Number(p.fallbackReceiptAt)>=child.createdAt)ledger.intents[childId].fallbackConfirmedAt=p.fallbackReceiptAt;
      if(rejected)ledger.intents[childId].fallbackRejectDetail=JSON.stringify(r?.raw??r?.status??'REJECTED').slice(0,350);
      await this.state.storage.put('live_copy_v23_ledger',ledger);child=ledger.intents[childId];
    }
    // Reconcile ambiguity using the existing per-coin isolation. Other coins
    // resume; no second IOC is sent for this source fill.
    if(['UNKNOWN','SUBMITTING','PREPARED','PARTIAL'].includes(child.status)){
      const isolated=await this.state.storage.get<Record<string,{intentId:string}>>('live_copy_v23_pending_exchange')||{};
      if(isolated[p.coin]?.intentId!==childId)await this.isolateExchangeCoin(p.coin,childId,child.status);
    }
  }
  // Terminal receipt is journaled BEFORE settlement. A restart can complete the
  // same ledger update, never re-submit the order or increment statistics twice.
  private async finishMaker(p:MakerPending,terminal:MakerTerminal,verifiedAccount?:Awaited<ReturnType<typeof readLiveAccount>>):Promise<boolean>{
    p.terminal=terminal;await this.state.storage.put(MAKER_PENDING_KEY,p);
    let ledger=await this.ledger();let intent=ledger.intents[p.intentId];
    if(!intent||!intent.makerTest)throw Error('MAKER_JOURNAL_INTENT_MISSING');
    let snap=await this.load();let coin=snap.coins[p.coin];
    if(!coin)throw Error('MAKER_JOURNAL_COIN_MISSING');
    if(!intent.makerOutcome){
      if(intent.status!=='SUBMITTING'||coin.pendingIntentId!==p.intentId)throw Error('MAKER_JOURNAL_STATE_MISMATCH');
      const settled=applyTrustedReceipt(coin,ledger,{intentId:p.intentId,coin:p.coin,status:terminal.status,executed:terminal.executed,
        filledQty:terminal.filledQty,requestedQty:terminal.requestedQty,oid:terminal.oid},Date.now());
      if(settled.outcome!=='FILLED'&&settled.outcome!=='REJECTED')throw Error('MAKER_TERMINAL_NOT_SETTLED');
      ledger=settled.ledger;
      ledger.intents[p.intentId]={...ledger.intents[p.intentId],makerTest:true,makerOutcome:terminal.makerOutcome,makerAveragePrice:terminal.averageFillPrice,makerConfirmedAt:terminal.executed?terminal.confirmedAt:undefined,makerFeeUsd:terminal.feeUsd,
        lastError:terminal.makerOutcome==='PARTIAL'?'MAKER_PARTIAL_REMAINDER_CANCELLED':terminal.makerOutcome==='FILLED'?undefined:terminal.reason};
      await this.state.storage.put('live_copy_v23_ledger',ledger);
      intent=ledger.intents[p.intentId];
    }
    if(intent.makerOutcome!==terminal.makerOutcome)throw Error('MAKER_TERMINAL_OUTCOME_MISMATCH');
    const parked=await this.finishMakerFallback(p,verifiedAccount)==='PARKED';
    ledger=await this.ledger();intent=ledger.intents[p.intentId];
    const child=ledger.intents['MAKER_FALLBACK:'+p.intentId];
    const unresolved=!!child&&['UNKNOWN','SUBMITTING','PREPARED','PARTIAL'].includes(child.status);
    // Reload after fallback/isolation writes; preserve the combined actual qty.
    snap=await this.load();coin=snap.coins[p.coin];
    if(!coin)throw Error('MAKER_JOURNAL_COIN_MISSING_AFTER_FALLBACK');
    coin.confirmedOwnQty=ledger.confirmedByCoin[p.coin]||0;coin.pendingIntentId=unresolved?child.id:null;
    if(unresolved)coin.needsSourceRebase=true;
    if(!parked&&p.freshEntry&&Math.abs(coin.confirmedOwnQty)>1e-9&&Math.abs(p.sourceTarget)>1e-10){
      coin.scale=Math.abs(coin.confirmedOwnQty)/Math.abs(p.sourceTarget);coin.reversalAccumulating=false;
    }
    if(!snap.seen[p.signalId]){
      this.audit(snap,'MAKER_'+terminal.makerOutcome,p.coin,`intent=${p.intentId}; requested=${p.qty}; filled=${intent.confirmedFillQty}; price=${intent.makerAveragePrice??0}; reason=${terminal.reason}`);
      if(child)this.audit(snap,'TAKER_FALLBACK_'+child.status,p.coin,`intent=${child.id}; requested=${child.requestedQty}; filled=${child.confirmedFillQty}; combined=${intent.confirmedFillQty+child.confirmedFillQty}; remaining=${Math.max(0,p.qty-intent.confirmedFillQty-child.confirmedFillQty)}`);
      snap.seen[p.signalId]=Date.now();
    }
    if(p.recoveryRetry&&child&&snap.seen[p.signalId]&&!intent.sourceRecoveryFinishedAt)this.audit(snap,'TAKER_FALLBACK_'+child.status,p.coin,`intent=${child.id}; requested=${child.requestedQty}; filled=${child.confirmedFillQty}; combined=${intent.confirmedFillQty+child.confirmedFillQty}`);
    await this.save(snap);this.liveOverviewCache=null;
    if(p.recoveryRetry)await this.finishSourceRecovery(p,intent.makerFallbackSkip||child?.fallbackRejectDetail||child?.lastError||child?.status||'SOURCE_RECOVERY_NOT_EXECUTED',child);
    else if(parked&&snap.mode!=='RUNNING')await this.finishSourceRecovery(p,'STOPPED_OR_SESSION_CHANGED');
    await this.state.storage.put(MAKER_PENDING_KEY,null);return false;
  }
  private async submitMaker(p:MakerPending,account:Awaited<ReturnType<typeof readLiveAccount>>,referencePrice:number){
    // The existing reservation and SUBMITTING ledger write precede this method.
    // Persist the exact identity, including CLOID, before the signed write.
    if(await this.makerPending())throw Error('MAKER_SINGLE_LANE_BUSY');
    const ledger=await this.ledger();const i=ledger.intents[p.intentId];
    if(!i||i.status!=='SUBMITTING'||i.reduceOnly!==!!p.reduceOnly||(i.reduceOnly&&i.kind!=='PARTIAL_CLOSE')||i.clientOid!==p.cloid||p.wallet!==account.masterAccount.toLowerCase())throw Error('MAKER_INTENT_INVALID');
    i.makerTest=true;i.makerPolicy=FAST_MAKER_POLICY;i.makerFallbackEnabled=!!p.fallbackEnabled;await this.state.storage.put('live_copy_v23_ledger',ledger);
    await this.state.storage.put(MAKER_PENDING_KEY,p);
    // Rearm before network IO, so STOP/restart cannot silently lose a resting order.
    if(this.state.storage.setAlarm)await this.state.storage.setAlarm(p.nextAt);
    let result:M_live_copy_execution_v2_3.LiveResult;
    try{result=await executeLiveIoc(this.env,{intentId:p.intentId,coin:p.coin,direction:p.side==='BUY'?'LONG':'SHORT',quantity:p.qty,
      reduceOnly:!!p.reduceOnly,referencePrice,postOnly:true},account);}
    catch(e){p.lastError=String(e);await this.state.storage.put(MAKER_PENDING_KEY,p);return true;}
    if(result.status==='REJECTED'){
      const detail=JSON.stringify(result.raw??result.status).slice(0,350);
      const localPrecheck=result.raw==='MAKER_PRICE_NOTIONAL_PRECHECK';
      const noFill=localPrecheck||/Post only order would have immediately matched|badAloPxRejected/i.test(detail);
      return await this.finishMaker(p,{status:'REJECTED',executed:false,makerOutcome:noFill?'NO_FILL':'OTHER_REJECTED',reason:localPrecheck?'MAKER_LOCAL_PRICE_PRECHECK':noFill?'POST_ONLY_WOULD_MATCH':detail});
    }
    if(result.status==='FILLED'&&result.executed&&Math.abs(Number(result.filledQty)-p.qty)<1e-9&&Number(result.averageFillPrice)>0){
      await this.finishMaker(p,{status:'FILLED',executed:true,filledQty:result.filledQty,requestedQty:p.qty,oid:result.oid,averageFillPrice:result.averageFillPrice,makerOutcome:'FILLED',reason:'ALO_FULL_FILL_RECEIPT',confirmedAt:Date.now()});
      return false;
    }
    // A resting/partial/ambiguous response is NOT a fill receipt. Keep the
    // reservation until exact terminal exchange verification, even after STOP.
    p.oid=result.oid;p.restingVerified=result.status==='MAKER_RESTING'&&result.oid!==undefined&&result.oid!==null;p.nextAt=Date.now()+(p.waitMs??LIVE_COPY_MAKER_OPEN_WAIT_MS);
    p.lastError=result.status==='MAKER_RESTING'?undefined:String(result.status);
    await this.state.storage.put(MAKER_PENDING_KEY,p);
    if(this.state.storage.setAlarm)await this.state.storage.setAlarm(p.nextAt);
    const snap=await this.load();this.audit(snap,'MAKER_WAITING',p.coin,`intent=${p.intentId}; cloid=${p.cloid}; status=${result.status}`);await this.save(snap);
    return true;
  }
  private async resolveMakerPending():Promise<boolean>{
    const p=await this.makerPending();if(!p)return false;
    if(Date.now()<p.nextAt)return true;
    if(!p.terminal&&Date.now()<rateDeadline())return true;
    const user=this.env.HYPERLIQUID_MASTER_ACCOUNT?.trim()||'';
    const exec=M_live_copy_execution_v2_3;
    try{
      if(p.terminal)return await this.finishMaker(p,p.terminal);
      if(!/^0x[0-9a-f]{40}$/i.test(user)||user.toLowerCase()!==p.wallet)throw Error('MAKER_ACCOUNT_INVALID_OR_CHANGED');
      const ledger=await this.ledger(),intent=ledger.intents[p.intentId];
      if(!intent||!intent.makerTest||intent.clientOid!==p.cloid||intent.status!=='SUBMITTING')throw Error('MAKER_JOURNAL_INTENT_UNRESOLVED');
      const lookup=()=>exec.makerInfo({type:'orderStatus',user,oid:p.cloid},this.env);
      let reply:any;
      // A trusted resting receipt already identifies this exact CLOID; cancel directly
      // at its deadline, saving one REST round trip. Status is still verified afterwards.
      if(p.policy===FAST_MAKER_POLICY&&p.restingVerified&&!p.lastCancelAt){
        p.cancelRequested=true;p.lastCancelAt=Date.now();await this.state.storage.put(MAKER_PENDING_KEY,p);
        try{await exec.cancelJournaledMaker(this.env,p.assetId,p.cloid);}catch(e){if(/429/.test(String(e)))throw e;}
      }
      reply=await lookup();
      const validate=(r:any)=>{
        const o=r?.order?.order;
        if(r?.status!=='order'||!o||o.coin!==p.coin||o.side!==(p.side==='BUY'?'B':'A')||o.reduceOnly!==intent.reduceOnly||intent.reduceOnly!==!!p.reduceOnly||
           (o.cloid!=null&&String(o.cloid).toLowerCase()!==p.cloid.toLowerCase())||
           (p.oid!=null&&String(o.oid)!==String(p.oid))||!Number.isFinite(Number(o.oid))||
           !Number.isFinite(Number(o.origSz))||Math.abs(Number(o.origSz)-p.qty)>1e-9)throw Error('MAKER_ORDER_IDENTITY_UNVERIFIED');
        return o;
      };
      if(reply?.status==='order'&&reply?.order?.status==='open'){
        const o=validate(reply);p.oid=o.oid;
        if(p.lastCancelAt&&Date.now()-p.lastCancelAt<LIVE_COPY_MAKER_CANCEL_RETRY_MS)throw Error('MAKER_CANCEL_AWAITING_CONFIRMATION');
        p.cancelRequested=true;p.lastCancelAt=Date.now();await this.state.storage.put(MAKER_PENDING_KEY,p);
        // If a fill wins the race against cancellation, subsequent orderStatus
        // determines the terminal outcome. A cancel response alone is not enough.
        try{await exec.cancelJournaledMaker(this.env,p.assetId,p.cloid);}catch(e){if(/429/.test(String(e)))throw e;}
        reply=await lookup();
      }else if(reply?.status==='unknownOid'){
        // An unknown write is not a miss. Attempt an exact cancellation, but
        // never reuse the cloid or infer zero fills from unknownOid.
        if(!p.lastCancelAt){p.lastCancelAt=Date.now();await this.state.storage.put(MAKER_PENDING_KEY,p);
          try{await exec.cancelJournaledMaker(this.env,p.assetId,p.cloid);}catch(e){if(/429/.test(String(e)))throw e;}}
        throw Error('MAKER_ORDER_STATUS_UNKNOWN');
      }
      const o=validate(reply);p.oid=o.oid;
      const status=String(reply.order.status);
      const rejected=['rejected','tickRejected','minTradeNtlRejected','perpMarginRejected','reduceOnlyRejected','badAloPxRejected','iocCancelRejected','badTriggerPxRejected','marketOrderNoLiquidityRejected','positionIncreaseAtOpenInterestCapRejected','positionFlipAtOpenInterestCapRejected','tooAggressiveAtOpenInterestCapRejected','openInterestIncreaseRejected','insufficientSpotBalanceRejected','oracleRejected','perpMaxPositionRejected'].includes(status);
      const cancelled=['canceled','marginCanceled','vaultWithdrawalCanceled','openInterestCapCanceled','selfTradeCanceled','reduceOnlyCanceled','siblingFilledCanceled','delistedCanceled','liquidatedCanceled','scheduledCancel'].includes(status);
      if(status!=='filled'&&!cancelled&&!rejected)throw Error('MAKER_NOT_TERMINAL:'+status);
      // For a rejected order no fill is possible. For a terminal resting order,
      // use the reported remaining size and exact OID fills (when nonzero).
      const remaining=Number(o.sz);
      if(!Number.isFinite(remaining)||remaining<0||remaining>p.qty+1e-9)throw Error('MAKER_REMAINING_INVALID');
      const expectedFill=rejected?0:Math.max(0,p.qty-remaining);
      if(status==='filled'&&Math.abs(expectedFill-p.qty)>1e-9)throw Error('MAKER_FILLED_SIZE_UNVERIFIED');
      let actualFill=0,avg=0,feeUsd:number|undefined;
      if(expectedFill>1e-9){
        // Narrow, order-specific time range. No historical catch-up.
        const fills=await exec.makerInfo({type:'userFillsByTime',user,startTime:Math.max(0,p.createdAt-2000),endTime:Date.now(),aggregateByTime:false},this.env);
        if(!Array.isArray(fills)||fills.length>=2000)throw Error('MAKER_FILLS_INCOMPLETE');
        const matched=fills.filter((f:any)=>String(f.oid)===String(o.oid));
        const ids=matched.map((f:any)=>String(f.tid??''));
        if(!matched.length||ids.some((v:string)=>!v)||new Set(ids).size!==ids.length||matched.some((f:any)=>f.coin!==p.coin||f.side!==o.side||f.crossed!==false||!(Number(f.sz)>0)||!(Number(f.px)>0)))throw Error('MAKER_FILLS_UNVERIFIED');
        actualFill=matched.reduce((a:number,f:any)=>a+Number(f.sz),0);
        avg=matched.reduce((a:number,f:any)=>a+Number(f.sz)*Number(f.px),0)/actualFill;
        // Reuse already requested order-specific fills; do not fetch fees separately.
        if(matched.every((f:any)=>f.feeToken==='USDC'&&f.fee!==null&&f.fee!==undefined&&f.fee!==''&&Number.isFinite(Number(f.fee))))feeUsd=matched.reduce((a:number,f:any)=>a+Number(f.fee),0);
        if(!Number.isFinite(actualFill)||!Number.isFinite(avg)||Math.abs(actualFill-expectedFill)>1e-9)throw Error('MAKER_FILL_SIZE_MISMATCH');
      }
      // A real position check prevents an apparently empty/cancelled order from
      // being retired while a late partial fill has already changed ownership.
      const account=await readLiveAccount(this.env,this.state.storage);
      const own=account.positions.find(x=>x.coin===p.coin)?.qty||0;
      const expectedOwn=(ledger.confirmedByCoin[p.coin]||0)+(p.side==='BUY'?actualFill:-actualFill);
      if(Math.abs(own-expectedOwn)>0.51*10**(-p.szDecimals))throw Error('MAKER_OWNERSHIP_UNVERIFIED');
      const noFill=status==='badAloPxRejected'||(status==='canceled'&&p.cancelRequested===true);
      const terminal:MakerTerminal=actualFill>1e-9?{status:'FILLED',executed:true,filledQty:actualFill,requestedQty:p.qty,oid:o.oid,averageFillPrice:avg,
        makerOutcome:actualFill+1e-9>=p.qty?'FILLED':'PARTIAL',reason:'ALO_TERMINAL_'+status,feeUsd,confirmedAt:Date.now()}:
        {status:'REJECTED',executed:false,oid:o.oid,makerOutcome:noFill?'NO_FILL':'OTHER_REJECTED',reason:'ALO_TERMINAL_'+status};
      return await this.finishMaker(p,terminal,account);
    }catch(e){
      p.lastError=String(e).slice(0,220);
      const normalOpen=/MAKER_NOT_TERMINAL:open|MAKER_CANCEL_AWAITING_CONFIRMATION/.test(p.lastError);
      const interval=Date.now()-p.createdAt>=LIVE_COPY_MAKER_HALT_MS?LIVE_COPY_MAKER_STOPPED_RECHECK_MS:normalOpen?LIVE_COPY_MAKER_RECHECK_MS:LIVE_COPY_MAKER_UNKNOWN_RECHECK_MS;
      p.nextAt=Math.max(Date.now()+interval,rateDeadline());
      await this.state.storage.put(MAKER_PENDING_KEY,p);
      // Never resume risk-increasing writes while one ALO outcome is unknown.
      // Stop after bounded uncertainty, but continue low-frequency exact cleanup.
      const snap=await this.load();
      if(Date.now()-p.createdAt>=LIVE_COPY_MAKER_HALT_MS&&snap.mode==='RUNNING')await this.halt('MAKER_UNRESOLVED_CHECK_EXCHANGE:'+p.lastError,p.coin);
      else{this.audit(snap,'MAKER_RECONCILE_WAIT',p.coin,p.lastError);await this.save(snap);}
      return true;
    }
  }
  private audit(s:Snapshot,kind:string,coin?:string,detail?:string){
    const at=Date.now();
    // Small durable buffer of lifecycle/rate events, independent of dashboard log churn.
    const lifecycle=/^(STOP|LIVE_HALTED|DEDUP_CAP_STOP|START_AUTO_SYNC_LIVE|START_AUTO_SYNC_DRY_RUN)$/.test(kind);
    const rate=(kind==='HYPERLIQUID_RATE_LIMIT_BACKOFF'||kind==='AUTO_SYNC_DEFERRED'&&/HTTP_429/.test(detail||'')||kind==='SOURCE_HEALTH'&&/WATCHER_RATE_BACKOFF/.test(detail||''));
    if(lifecycle||rate){
      const reason=kind==='DEDUP_CAP_STOP'?'DEDUP_CAP_STOP':kind==='LIVE_HALTED'?((detail||'').match(/^[A-Z0-9_]{3,100}/)?.[0]||'SAFETY_HALT'):rate?'HTTP_429':undefined;
      s.alertEvents=[...(s.alertEvents||[]),{id:crypto.randomUUID(),at,kind,coin:coin&&/^[A-Za-z0-9:_-]{1,32}$/.test(coin)?coin:undefined,reason}].slice(-100);
    }
    if(coin&&kind==='LIVE_ACCUMULATING'){
      const recent=s.recent.find(e=>e.coin===coin&&e.kind===kind&&at-e.at<60_000);
      if(recent){const n=Number(/; count=(\d+)$/.exec(recent.detail||'')?.[1]||1)+1;recent.detail=(detail||'')+`; count=${n}`;return;}
    }
    if(coin&&kind==='ADD_COIN_NOTIONAL_CAP'&&s.recent.some(e=>e.coin===coin&&e.kind===kind&&at-e.at<60_000))return;
    s.recent.unshift({at,kind,coin,detail});s.recent=s.recent.slice(0,100);
    // Persist skipped signals independently: frequent AUTO_SYNC_OK logs must not hide them.
    // Never mark accumulation, recovery, or a successful order as a skipped signal.
    if(coin&&(/SKIP|EXCLUDED|SIGNAL_CANCELLED|NEW_ENTRY_REJECTED/.test(kind))){
      const old=s.skippedCoins?.[coin];
      s.skippedCoins ||= {};
      s.skippedCoins[coin]={at,kind,reason:detail?.trim()||kind,count:(old?.count||0)+1};
      // Bound long-running session state, retaining the 60 most recently skipped coins.
      const entries=Object.entries(s.skippedCoins);
      if(entries.length>60){entries.sort((a,b)=>b[1].at-a[1].at);s.skippedCoins=Object.fromEntries(entries.slice(0,60));}
    }
  }
  // Per-coin uncertainty is NOT a global session failure. Do not discard the
  // durable exchange intent. We will investigate before accepting a new signal
  // for this coin. Other coins keep their five-second synchronization.
  private async isolateExchangeCoin(coin:string,intentId:string,outcome:string){
    const snap=await this.load();
    const pending=await this.state.storage.get<Record<string,{intentId:string;firstSeen:number;lastCheck:number;emptyChecks:number;flatUnknownChecks?:number;flatUnknownLastAt?:number;ownedChecks?:number;ownedLastAt?:number;ownedFingerprint?:string}>>('live_copy_v23_pending_exchange')||{};
    pending[coin]={intentId,firstSeen:Date.now(),lastCheck:0,emptyChecks:0};
    await this.state.storage.put('live_copy_v23_pending_exchange',pending);
    this.audit(snap,'COIN_EXCHANGE_PENDING',coin,`${outcome}; intent=${intentId}; other_coins_continue`);
    await this.save(snap);
  }
  // Shared, durable reconciliation throttle: 5s D1 polling does not imply 5s
  // exchange-order-history polling. HTTP 429 suspends reconciliation globally.
  private readonly RECONCILE_BACKOFF_KEY='live_copy_v23_reconcile_backoff_until';
  private readonly RECONCILE_INTERVAL_MS=20000;
  private recoveryInFlight=false;
  private async reconcileIsolatedCoins(){
    if(this.recoveryInFlight)return;
    this.recoveryInFlight=true;
    try{
      if(Date.now()<Math.max(rateDeadline(),await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY)||0))return;
      const pending=await this.state.storage.get<Record<string,{lastCheck:number}>>('live_copy_v23_pending_exchange')||{};
      const candidates=Object.entries(pending).filter(([,x])=>Date.now()-(Number(x.lastCheck)||0)>=this.RECONCILE_INTERVAL_MS).sort((a,b)=>(Number(a[1].lastCheck)||0)-(Number(b[1].lastCheck)||0)).slice(0,8);
      if(!candidates.length)return;
      const user=this.env.HYPERLIQUID_MASTER_ACCOUNT?.trim()||'';
      let shared:Promise<{account:Awaited<ReturnType<typeof readLiveAccount>>;openOrders:any[];at:number}>|undefined;
      const getShared=()=>shared ||= (async()=>{
        const account=await readLiveAccount(this.env,this.state.storage);
        const response=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'frontendOpenOrders',user})});
        if(!response.ok)throw Error('RECONCILE_HTTP_'+response.status);
        const openOrders=await response.json() as any[];
        if(!Array.isArray(openOrders)||openOrders.some(o=>typeof o?.coin!=='string'))throw Error('OPEN_ORDERS_INVALID_RESPONSE');
        return {account,openOrders,at:Date.now()};
      })();
      for(const [coin] of candidates){
        if(Date.now()<Math.max(rateDeadline(),await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY)||0))break;
        await this.reconcileOneIsolatedCoin(coin,getShared);
      }
    }finally{this.recoveryInFlight=false;}
  }
  private async reconcileOneIsolatedCoin(selectedCoin:string,getShared:()=>Promise<{account:Awaited<ReturnType<typeof readLiveAccount>>;openOrders:any[];at:number}>){
    if(Date.now()<Math.max(rateDeadline(),await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY)||0))return;
    const pending=await this.state.storage.get<Record<string,{intentId:string;firstSeen:number;lastCheck:number;emptyChecks:number;flatUnknownChecks?:number;flatUnknownLastAt?:number;ownedChecks?:number;ownedLastAt?:number;ownedFingerprint?:string}>>('live_copy_v23_pending_exchange')||{};
    const candidates=Object.entries(pending).filter(([,x])=>Date.now()-(Number(x.lastCheck)||0)>=this.RECONCILE_INTERVAL_MS).sort((a,b)=>(Number(a[1].lastCheck)||0)-(Number(b[1].lastCheck)||0)||a[0].localeCompare(b[0]));
    if(!candidates.length)return;
    const user=this.env.HYPERLIQUID_MASTER_ACCOUNT?.trim()||'';
    if(!/^0x[0-9a-fA-F]{40}$/.test(user))return;
    const postInfo=async(body:any):Promise<any>=>{
      const response=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{
        method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)});
      if(response.status===429){
        await this.state.storage.put(this.RECONCILE_BACKOFF_KEY,Date.now()+90000);
        throw Error('RECONCILE_HTTP_429');
      }
      if(!response.ok)throw Error('RECONCILE_HTTP_'+response.status);
      return await hlMeasuredJson(response);
    };
    // One candidate per synchronization tick to avoid a burst of info calls.
    const selected=candidates.find(([coin])=>coin===selectedCoin);if(!selected)return;
    const [coin,check]=selected;
    // Rotate even when a branch returns early. Never poll a single stuck coin forever.
    check.lastCheck=Date.now();
    await this.state.storage.put('live_copy_v23_pending_exchange',pending);
    const ledger=await this.ledger();
    const intent=ledger.intents[check.intentId];
    const other=Object.values(ledger.intents).find(i=>i.coin===coin&&i.id!==check.intentId&&['UNKNOWN','PARTIAL','SUBMITTING','PREPARED'].includes(i.status));
    if((!intent||!['UNKNOWN','PARTIAL','SUBMITTING','PREPARED'].includes(intent.status))&&other){
      pending[coin]={intentId:other.id,firstSeen:Date.now(),lastCheck:Date.now(),emptyChecks:0};
      await this.state.storage.put('live_copy_v23_pending_exchange',pending);return;
    }
    if(!intent||!['UNKNOWN','PARTIAL','SUBMITTING','PREPARED'].includes(intent.status)){
      // A resolved / superseded intent must not leave an orphan pending marker.
      // The skipped chain is NOT backfilled; the next fresh fill must re-anchor.
      const snap=await this.load();
      if(snap.coins[coin]){
        if(Math.abs(ledger.confirmedByCoin[coin]||0)<1e-9)delete snap.coins[coin];
        else snap.coins[coin].needsSourceRebase=true;
      }
      delete pending[coin];await this.state.storage.put('live_copy_v23_pending_exchange',pending);
      this.audit(snap,'COIN_PENDING_MARKER_CLEARED',coin,'intent already resolved; next fresh fill');
      await this.save(snap);return;
    }
    // Earlier builds left exchange-confirmed IOC partials permanently pending.
    // IOC has no resting remainder; after matching the owned exchange position
    // and ensuring there are no live orders for this coin, close the old marker
    // without undoing the actually filled quantity.
    if(other){const snap=await this.load();this.audit(snap,'COIN_RECONCILE_MULTIPLE_INTENTS',coin,`intent=${intent.id}; other=${other.id}`);await this.save(snap);return;}
    if(intent.status==='PARTIAL' && intent.confirmedFillQty>0){
      try{
        const {account,openOrders,at}=await getShared();if(Date.now()-at>10000)return;
        if(!Array.isArray(openOrders))throw Error('OPEN_ORDERS_INVALID_RESPONSE');
        const current=account.positions.find(p=>p.coin===coin)?.qty||0;
        const expected=ledger.confirmedByCoin[coin]||0;
        const precision=account.assetMeta.find(a=>a.coin===coin)?.szDecimals;
        if(precision===undefined)throw Error('RECONCILE_UNKNOWN_ASSET');
        const epsilon=0.51*10**(-precision);
        const coinOpenOrders=openOrders.filter((o:any)=>o.coin===coin);
        // A prior IOC partial may be fully closed on Hyperliquid while the
        // local ledger still holds its historical filled quantity. The old
        // mismatch branch kept that coin pending forever. Confirm a FLAT
        // exchange position twice, with no open orders or other unresolved
        // intents, before correcting the local POSITION BALANCE only.
        // Historical fills/intents are retained for audit; no new order is sent.
        const otherUnresolved=Object.values(ledger.intents).some(i=>
          i.coin===coin&&i.id!==check.intentId&&
          ['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
        if(Math.abs(current)<=epsilon && Math.abs(expected)>epsilon &&
           coinOpenOrders.length===0 && !otherUnresolved){
          check.emptyChecks=(check.emptyChecks||0)+1;
          check.lastCheck=Date.now();
          if(check.emptyChecks<2){
            await this.state.storage.put('live_copy_v23_pending_exchange',pending);
            const snap=await this.load();
            this.audit(snap,'COIN_FLAT_RECHECK',coin,
              `ledger_qty=${expected}; exchange_qty=${current}; checks=${check.emptyChecks}`);
            await this.save(snap);return;
          }
          // Re-read under this Durable Object lock before committing the
          // ledger adjustment. A newly submitted unresolved intent must win.
          const flatLedger=await this.ledger();
          const flatIntent=flatLedger.intents[check.intentId];
          const conflicting=Object.values(flatLedger.intents).some(i=>
            i.coin===coin&&i.id!==check.intentId&&
            ['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
          if(!flatIntent||flatIntent.status!=='PARTIAL'||conflicting ||
             Math.abs((flatLedger.confirmedByCoin[coin]||0)-expected)>epsilon){
            check.emptyChecks=0;await this.state.storage.put('live_copy_v23_pending_exchange',pending);return;
          }
          flatLedger.confirmedByCoin[coin]=0;
          flatLedger.intents[check.intentId]={...flatIntent,status:'FILLED',
            updatedAt:Date.now(),lastError:'IOC_PARTIAL_TERMINAL_EXCHANGE_FLAT_LEDGER_REBASED'};
          delete flatLedger.suspendedCoins[coin];
          flatLedger.lastReconciledAt=Date.now();
          await this.state.storage.put('live_copy_v23_ledger',flatLedger);
          const snap=await this.load();
          delete snap.coins[coin];
          delete pending[coin];
          await this.state.storage.put('live_copy_v23_pending_exchange',pending);
          this.audit(snap,'COIN_FLAT_LEDGER_RESET',coin,
            `old_ledger_qty=${expected}; exchange_qty=${current}; open_orders=0; history_preserved; next_fresh_signal`);
          await this.save(snap);return;
        }
        check.emptyChecks=0;
        if(Math.abs(current-expected)>epsilon||coinOpenOrders.length>0){
          const snap=await this.load();this.audit(snap,'COIN_PARTIAL_NEEDS_REVIEW',coin,
            `position_diff=${current-expected}; open_orders=${openOrders.filter((o:any)=>o.coin===coin).length}`);
          await this.save(snap);check.lastCheck=Date.now();
          await this.state.storage.put('live_copy_v23_pending_exchange',pending);return;
        }
        const fresh=await this.ledger();
        const same=fresh.intents[check.intentId];
        if(!same||same.status!=='PARTIAL'||same.confirmedFillQty!==intent.confirmedFillQty)return;
        fresh.intents[check.intentId]={...same,status:'FILLED',updatedAt:Date.now(),
          lastError:'IOC_PARTIAL_CONFIRMED_REMAINDER_CANCELLED'};
        await this.state.storage.put('live_copy_v23_ledger',fresh);
        const snap=await this.load();
        if(snap.coins[coin]){
          snap.coins[coin].confirmedOwnQty=expected;
          snap.coins[coin].suspended=false;
          snap.coins[coin].pendingIntentId=null;
          snap.coins[coin].needsSourceRebase=true;
        }
        delete pending[coin];await this.state.storage.put('live_copy_v23_pending_exchange',pending);
        this.audit(snap,'COIN_PARTIAL_IOC_RESUMED',coin,
          `filled=${same.confirmedFillQty}; next fresh fill; no replay`);
        await this.save(snap);return;
      }catch(error){
        if(/(?:HTTP_429|429)/.test(String(error)))await this.state.storage.put(this.RECONCILE_BACKOFF_KEY,Date.now()+90000);
        check.lastCheck=Date.now();await this.state.storage.put('live_copy_v23_pending_exchange',pending);
        const snap=await this.load();this.audit(snap,'COIN_RECONCILE_RETRY',coin,String(error).slice(0,130));
        await this.save(snap);return;
      }
    }
    // A genuinely UNKNOWN write with some confirmed fills is not automatically
    // terminal; keep it isolated until its remaining execution is known.
    if(intent.confirmedFillQty>0&&!intent.exchangeOid){const snap=await this.load();this.audit(snap,'COIN_RECONCILE_MISSING_OID',coin,intent.id);await this.save(snap);return;}
    try{
      // Only an exchange OID can attribute a historical order to THIS intent.
      // All historical orders on the same coin are not evidence of this write.
      let knownOid=intent.exchangeOid===undefined||intent.exchangeOid===null
        ? null:String(intent.exchangeOid);
      const {account,openOrders,at}=await getShared();if(Date.now()-at>10000)return;
      const current=account.positions.find(p=>p.coin===coin)?.qty||0;
      const expected=ledger.confirmedByCoin[coin]||0;
      const precision=account.assetMeta.find(a=>a.coin===coin)?.szDecimals;
      if(precision===undefined)throw Error('RECONCILE_UNKNOWN_ASSET');
      const epsilon=0.51*10**(-precision);
      // New intents have a deterministic client ID persisted before submission.
      // Resolve it directly; never treat an unknownOid response as proof of no execution.
      let clientOidAbsent=false;
      if(!knownOid && intent.clientOid){
        const lookup=await postInfo({type:'orderStatus',user,oid:intent.clientOid});
        const order=lookup?.order?.order;
        if(lookup?.status==='order' && order?.coin===coin && String(order?.cloid||'').toLowerCase()===intent.clientOid.toLowerCase() && order.oid!=null){
          knownOid=String(order.oid);
          const latest=await this.ledger();
          if(JSON.stringify(latest)!==JSON.stringify(ledger))return;
          latest.intents[intent.id].exchangeOid=knownOid;
          await this.state.storage.put('live_copy_v23_ledger',latest);
          const snap=await this.load();this.audit(snap,'COIN_CLIENT_OID_FOUND',coin,knownOid);await this.save(snap);
          return; // next independent cycle uses existing exact-OID reconciliation
        }
        // Only an explicit unknownOid response enables the conservative local
        // reservation recovery. It is NOT evidence that no fill occurred.
        clientOidAbsent=lookup?.status==='unknownOid';
        if(!clientOidAbsent){
          check.ownedChecks=0;check.ownedLastAt=0;check.ownedFingerprint='';
          check.flatUnknownChecks=0;check.flatUnknownLastAt=0;
          await this.state.storage.put('live_copy_v23_pending_exchange',pending);
          const snap=await this.load();this.audit(snap,'COIN_CLIENT_OID_LOOKUP_INCONCLUSIVE',coin,String(lookup?.status||'INVALID_RESPONSE'));await this.save(snap);return;
        }
      }
      // Legacy or explicitly unknown CLOID: retire only the local reservation,
      // NOT a historical fill. Preserve the client ID for audit.
      // An already-owned position must agree with the ledger and source state.
      const ownedSnap=await this.load();
      const owned=ownedSnap.coins[coin];
      const age=Math.max(Number(intent.createdAt),Number(intent.updatedAt));
      const eligibleOwned=!knownOid && (!intent.clientOid || clientOidAbsent) && intent.kind!=='MANUAL_CLOSE' &&
        ['UNKNOWN','SUBMITTING','PREPARED'].includes(intent.status) && intent.confirmedFillQty===0 &&
        Number.isFinite(age) && age>0 && Date.now()-age>=300000 &&
        Math.abs(current)>epsilon && Math.abs(current-expected)<=epsilon &&
        !!owned && Number.isFinite(owned.scale) && owned.scale>0 &&
        Math.abs(owned.confirmedOwnQty-expected)<=epsilon &&
        (!owned.pendingIntentId || owned.pendingIntentId===intent.id) && !ledger.suspendedCoins[coin] &&
        Object.values(ledger.intents).some(i=>i.coin===coin && i.id!==intent.id && i.status==='FILLED' && i.confirmedFillQty>0 && !!i.exchangeOid) &&
        !openOrders.some((o:any)=>o.coin===coin);
      if(eligibleOwned){
        const fingerprint=JSON.stringify([intent.id,intent.clientOid||null,clientOidAbsent,expected,current,owned.scale,owned.pendingIntentId]);
        if(check.ownedFingerprint!==fingerprint){check.ownedFingerprint=fingerprint;check.ownedChecks=0;check.ownedLastAt=0;}
        if(!check.ownedLastAt || at-check.ownedLastAt>=this.RECONCILE_INTERVAL_MS){check.ownedChecks=(check.ownedChecks||0)+1;check.ownedLastAt=at;}
        await this.state.storage.put('live_copy_v23_pending_exchange',pending);
        if((check.ownedChecks||0)<2){this.audit(ownedSnap,'COIN_OWNED_POSITION_RECHECK',coin,`actual=${current}; expected=${expected}; scale=${owned.scale}`);await this.save(ownedSnap);return;}
        const latest=await this.ledger();const snap=await this.load();
        const latestPending=await this.state.storage.get<Record<string,{intentId:string}>>('live_copy_v23_pending_exchange')||{};
        if(Date.now()-at>10000||latestPending[coin]?.intentId!==intent.id||JSON.stringify(latest)!==JSON.stringify(ledger)||JSON.stringify(snap.coins[coin])!==JSON.stringify(owned))return;
        latest.intents[intent.id]={...intent,status:'CANCELLED',updatedAt:Date.now(),lastError:'LOCAL_RESERVATION_RETIRED_OWNED_POSITION_MATCH_HISTORICAL_OUTCOME_UNVERIFIED'};
        latest.lastReconciledAt=Date.now();
        snap.coins[coin]={...owned,confirmedOwnQty:expected,pendingIntentId:null,suspended:false,needsSourceRebase:true};
        await this.state.storage.put('live_copy_v23_ledger',latest);
        this.audit(snap,'COIN_OWNED_POSITION_RESUMED',coin,`qty=${expected}; scale=${owned.scale}; cloid_unknown=${clientOidAbsent}; historical outcome unverified; no replay`);
        await this.save(snap);
        delete pending[coin];await this.state.storage.put('live_copy_v23_pending_exchange',pending);return;
      }
      check.ownedChecks=0;check.ownedLastAt=0;check.ownedFingerprint='';
      const ageAnchor=Math.max(Number(intent.createdAt),Number(intent.updatedAt));
      const eligibleFlatUnknown=knownOid===null && (!intent.clientOid || clientOidAbsent) && intent.kind!=='MANUAL_CLOSE' &&
        ['UNKNOWN','SUBMITTING','PREPARED'].includes(intent.status) && intent.confirmedFillQty===0 &&
        Number.isFinite(ageAnchor) && ageAnchor>0 && Date.now()-ageAnchor>=5*60_000 && expected===0 && current===0 &&
        !openOrders.some((o:any)=>o.coin===coin);
      if(eligibleFlatUnknown){
        const now=at;
        if(!check.flatUnknownLastAt||now-check.flatUnknownLastAt>=this.RECONCILE_INTERVAL_MS){
          check.flatUnknownChecks=(check.flatUnknownChecks||0)+1;check.flatUnknownLastAt=now;
        }
        if((check.flatUnknownChecks||0)<2){
          await this.state.storage.put('live_copy_v23_pending_exchange',pending);
          const snap=await this.load();this.audit(snap,'COIN_FLAT_UNKNOWN_RECHECK',coin,'shared fresh snapshot; historical outcome unverified');await this.save(snap);return;
        }
        const latest=await this.ledger();
        const latestPending=await this.state.storage.get<Record<string,{intentId:string}>>('live_copy_v23_pending_exchange')||{};
        if(JSON.stringify(latest)!==JSON.stringify(ledger)||latestPending[coin]?.intentId!==intent.id)return;
        latest.intents[intent.id]={...intent,status:'CANCELLED',updatedAt:now,lastError:'LOCAL_RESERVATION_RETIRED_EXCHANGE_FLAT_HISTORICAL_OUTCOME_UNVERIFIED'};
        latest.lastReconciledAt=now;
        await this.state.storage.put('live_copy_v23_ledger',latest);
        const snap=await this.load();delete snap.coins[coin];
        delete pending[coin];await this.state.storage.put('live_copy_v23_pending_exchange',pending);
        this.audit(snap,'COIN_FLAT_UNKNOWN_RETIRED',coin,`intent=${intent.id}; local reservation retired; outcome unverified; next fresh signal only`);
        await this.save(snap);return;
      }
      check.flatUnknownChecks=0;check.flatUnknownLastAt=0;
      const fills=await postInfo({type:'userFillsByTime',user,startTime:Math.max(0,intent.createdAt-2000),endTime:Date.now(),aggregateByTime:false});
      if(!Array.isArray(fills))throw Error('RECONCILE_INVALID_RESPONSE');
      const history=knownOid?await postInfo({type:'historicalOrders',user}):[];
      if(!Array.isArray(history))throw Error('RECONCILE_INVALID_HISTORY');
      if(Date.now()-at>10000)return;
      // A matching OID is definitive; without one, conservatively check all
      // fills for this coin since the intent (but never adopt those fills).
      const fillsCoin=fills.filter((f:any)=>f.coin===coin&&Number(f.time)>=intent.createdAt-2000);
      const ordersCoin=history.filter((h:any)=>
        h?.order?.coin===coin && String(h?.order?.oid??h?.oid??'')===knownOid);
      const openCoin=openOrders.some((o:any)=>o.coin===coin);
      const terminalNoFill=(h:any)=>{
        const status=String(h?.status||h?.order?.status||'').toLowerCase();
        return ['rejected','canceled','cancelled','expired','margin_canceled',
          'insufficientmargin','postonlycanceled'].includes(status);
      };
      const unresolvedOrders=ordersCoin.filter((h:any)=>!terminalNoFill(h));
      // Attribute a completed order ONLY by its known exchange OID, never by coin/time alone.
      const matched=fillsCoin.filter((f:any)=>knownOid!==null&&String(f.oid??'')===knownOid);
      const terminal=ordersCoin.some((h:any)=>String(h?.status||h?.order?.status||'').toLowerCase()==='filled'||terminalNoFill(h));
      const side=intent.side==='BUY'?'B':'A';
      const ids=matched.map((f:any)=>String(f.tid??''));
      const qty=matched.reduce((sum:number,f:any)=>sum+Number(f.sz),0);
      const delta=qty-intent.confirmedFillQty;
      if(knownOid&&terminal&&!openCoin&&fills.length<2000&&matched.length>0&&
         ids.every((id:string)=>id!=='')&&new Set(ids).size===ids.length&&
         matched.every((f:any)=>f.side===side&&Number.isFinite(Number(f.sz))&&Number(f.sz)>0)&&
         Number.isFinite(qty)&&delta>=-1e-10&&qty<=intent.requestedQty+1e-9&&
         Math.abs(current-(expected+(side==='B'?delta:-delta)))<=epsilon){
        const recoverySnap=await this.load();
        if(Math.abs(current)>epsilon&&!recoverySnap.coins[coin]){this.audit(recoverySnap,'COIN_RECONCILE_MISSING_SOURCE_STATE',coin,intent.id);await this.save(recoverySnap);return;}
        const latest=await this.ledger();
        if(JSON.stringify(latest)!==JSON.stringify(ledger))return;
        latest.confirmedByCoin[coin]=round(expected+(side==='B'?delta:-delta));
        latest.intents[intent.id]={...intent,status:'FILLED',confirmedFillQty:qty,updatedAt:Date.now(),lastError:'EXCHANGE_OID_TERMINAL_RECONCILED'};
        latest.lastReconciledAt=Date.now();
        await this.state.storage.put('live_copy_v23_ledger',latest);
        const snap=await this.load();
        if(Math.abs(current)<=epsilon)delete snap.coins[coin];
        else if(snap.coins[coin]){snap.coins[coin].confirmedOwnQty=latest.confirmedByCoin[coin];snap.coins[coin].pendingIntentId=null;snap.coins[coin].suspended=!!latest.suspendedCoins[coin];snap.coins[coin].needsSourceRebase=true;}
        else {this.audit(snap,'COIN_RECONCILE_MISSING_SOURCE_STATE',coin,intent.id);await this.save(snap);return;}
        delete pending[coin];await this.state.storage.put('live_copy_v23_pending_exchange',pending);
        this.audit(snap,'COIN_OID_CONFIRMED_RESUMED',coin,`oid=${knownOid}; filled=${qty}; next fresh fill; no replay`);
        await this.save(snap);return;
      }
      if(fills.length>=2000){check.emptyChecks=0;check.flatUnknownChecks=0;check.flatUnknownLastAt=0;await this.state.storage.put('live_copy_v23_pending_exchange',pending);const snap=await this.load();this.audit(snap,'COIN_RECONCILE_HISTORY_LIMIT',coin,'fill history may be incomplete');await this.save(snap);return;}

      if(Math.abs(current-expected)>epsilon||fillsCoin.length||unresolvedOrders.length||openCoin){
        check.emptyChecks=0;
        const snap=await this.load();
        this.audit(snap,'COIN_RECONCILE_NEEDS_REVIEW',coin,
          `position_diff=${current-expected}; fills=${fillsCoin.length}; unresolved_orders=${unresolvedOrders.length}; matched_oid=${knownOid||'none'}; ignored_rejected_orders=${ordersCoin.length-unresolvedOrders.length}; open=${openCoin}`);
        await this.save(snap);
        // Keep uncertainty isolated. No second write of an unknown intent.
        check.lastCheck=Date.now();await this.state.storage.put('live_copy_v23_pending_exchange',pending);
        return;
      }
      if(intent.clientOid&&!knownOid){const snap=await this.load();this.audit(snap,'COIN_CLIENT_OID_UNVERIFIED',coin,`cloid=${intent.clientOid}; unknown=${clientOidAbsent}; actual=${current}; expected=${expected}; scale=${owned?.scale}; local_qty=${owned?.confirmedOwnQty}; age_ms=${Date.now()-age}; intent_status=${intent.status}; confirmed_fill=${intent.confirmedFillQty}; suspended=${!!ledger.suspendedCoins[coin]}; open_orders=${openOrders.filter((o:any)=>o.coin===coin).length}`);await this.save(snap);return;}
      check.emptyChecks++;
      check.lastCheck=Date.now();
      // Require repeated, independent absence of position, orders and fills
      // after settlement has had time to appear on the exchange.
      if(check.emptyChecks<2||Date.now()-intent.createdAt<30000){
        await this.state.storage.put('live_copy_v23_pending_exchange',pending);return;
      }
      const freshLedger=await this.ledger();
      const same=freshLedger.intents[check.intentId];
      if(!same||!['UNKNOWN','SUBMITTING','PREPARED'].includes(same.status)||same.confirmedFillQty>0)return;
      freshLedger.intents[check.intentId]={...same,status:'CANCELLED',updatedAt:Date.now(),lastError:'EXCHANGE_NO_ORDER_NO_FILL_CONFIRMED_TWICE'};
      await this.state.storage.put('live_copy_v23_ledger',freshLedger);
      const snap=await this.load();
      if(Math.abs(expected)<epsilon){delete snap.coins[coin];}
      else if(snap.coins[coin]){
        snap.coins[coin].suspended=false;
        snap.coins[coin].pendingIntentId=null;
        snap.coins[coin].confirmedOwnQty=expected;
        snap.coins[coin].needsSourceRebase=true;
      }
      // Source events skipped during an unknown exchange outcome are final.
      // Never send a stale fill after recovery; the next fresh signal reanchors.
      await this.state.storage.put('live_copy_v23_coin_recovery_queue',{});
      delete pending[coin];
      await this.state.storage.put('live_copy_v23_pending_exchange',pending);
      this.audit(snap,'COIN_ORDER_ABSENT_RESUMED',coin,`intent=${check.intentId}; next_fresh_signal`);
      await this.save(snap);
    }catch(error){
      if(/(?:HTTP_429|429)/.test(String(error)))await this.state.storage.put(this.RECONCILE_BACKOFF_KEY,Date.now()+90000);
      check.flatUnknownChecks=0;check.flatUnknownLastAt=0;check.ownedChecks=0;check.ownedLastAt=0;check.ownedFingerprint='';
      check.lastCheck=Date.now();await this.state.storage.put('live_copy_v23_pending_exchange',pending);
      const snap=await this.load();this.audit(snap,'COIN_RECONCILE_RETRY',coin,String(error).slice(0,130));await this.save(snap);
    }
  }

  // Market-close queue is durable and independent of incoming source fills.
  // Only reduces an owned position. Never submits another order over an UNKNOWN write.
  private async marketCloseTasks(){return await this.state.storage.get<Record<string,CloseTask>>(CLOSE_TASKS_KEY)||{};}
  private async rememberMarketClose(coin:string,target:number,price:number,time:number,fillId:string){
    const snap=await this.load();if(!this.liveAuthorized(snap))return false;
    if(snap.seen[`${coin}:${fillId}`])return false;
    const tasks=await this.marketCloseTasks();const previous=tasks[coin];
    const ledger=await this.ledger();const owned=snap.coins[coin];const qty=ledger.confirmedByCoin[coin]||0;
    if(ledger.suspendedCoins[coin])return false;
    if(!previous && (!owned || !Number.isFinite(owned.scale) || owned.scale<=0 || Math.abs(qty)<1e-9 ||
      (Math.abs(target)>1e-10 && Math.sign(target)===Math.sign(qty))))return false;
    if(previous && time<previous.sourceTime)return true;
    if(!previous&&owned&&time<owned.lastEventAt)return false;
    tasks[coin]={coin,sourceTarget:target,sourcePrice:price,sourceTime:time,sourceFillId:fillId,
      scale:previous?.scale??owned!.scale,episode:previous?.episode??owned!.episode,
      lastAttempt:previous?.lastAttempt??0,attempts:previous?.attempts??0};
    await this.state.storage.put(CLOSE_TASKS_KEY,tasks);
    if(!previous){this.audit(snap,'MARKET_CLOSE_QUEUED',coin,`owned=${qty}; source_target=${target}; close_before_reverse`);await this.save(snap);}
    return true;
  }
  private async processMarketCloseTasks(onlyCoin?:string,allowReverseOpen=false,ownedOnly=false){
    if(await this.makerPending())return;
    const snap=await this.load();if(!this.liveAuthorized(snap))return;
    if(Date.now()<Math.max(rateDeadline(),await this.state.storage.get<number>(this.RATE_KEY)||0,await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY)||0))return;
    const tasks=await this.marketCloseTasks();const pending=await this.state.storage.get<Record<string,{intentId:string}>>('live_copy_v23_pending_exchange')||{};
    const ledger=await this.ledger();
    const candidates=Object.values(tasks).filter(t=>(!onlyCoin||t.coin===onlyCoin)&&!pending[t.coin]&&(!ownedOnly||Math.abs(ledger.confirmedByCoin[t.coin]||0)>1e-9)&&Date.now()-t.lastAttempt>=10000)
      .sort((a,b)=>a.lastAttempt-b.lastAttempt);
    // One close attempt per cycle, in oldest-first order; never use a stale account snapshot after a write.
    const task=candidates[0];if(!task)return;
    const coin=task.coin;
    if(ledger.suspendedCoins[coin]){delete tasks[coin];await this.state.storage.put(CLOSE_TASKS_KEY,tasks);return;}
    const unresolved=Object.values(ledger.intents).find(i=>i.coin===coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
    if(unresolved){await this.isolateExchangeCoin(coin,unresolved.id,unresolved.status);return;}
    task.lastAttempt=Date.now();task.attempts++;await this.state.storage.put(CLOSE_TASKS_KEY,tasks);
    const log=async(kind:string,detail:string)=>{const latest=await this.load();this.audit(latest,kind,coin,detail);await this.save(latest);};
    let intentId:string|undefined;
    try{
      const account=await readLiveAccount(this.env,this.state.storage);
      const asset=account.assetMeta.find(a=>a.coin===coin);
      if(!asset||!Number.isInteger(asset.szDecimals)||asset.szDecimals<0||asset.szDecimals>8)throw Error('MARKET_CLOSE_INVALID_PRECISION');
      const user=account.masterAccount;
      const orderResponse=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'frontendOpenOrders',user})});
      if(!orderResponse.ok)throw Error('MARKET_CLOSE_OPEN_ORDERS_HTTP_'+orderResponse.status);
      const orders=await orderResponse.json() as any[];
      if(!Array.isArray(orders)||orders.some(o=>typeof o?.coin!=='string'))throw Error('MARKET_CLOSE_INVALID_OPEN_ORDERS');
      if(orders.some(o=>o.coin===coin)){await log('MARKET_CLOSE_WAIT_OPEN_ORDERS','Existing order requires resolution; no duplicate close');return;}
      // Fresh exchange quantity must agree with the durable ownership ledger.
      const qty=account.positions.find(p=>p.coin===coin)?.qty||0;
      assertPositionOwned(ledger,coin,qty,asset.szDecimals);
      const expected=ledger.confirmedByCoin[coin]||0;
      if(qty===0){
        if(Math.abs(expected)>1e-9){await log('MARKET_CLOSE_POSITION_MISMATCH',`exchange=0; ledger=${expected}`);return;}
        const latest=await this.load();if(!this.liveAuthorized(latest))return;
        // A close obligation survives restart. A reverse OPEN is permitted only after
        // confirmed flat, no resting order, and processing the available source rows.
        const currentTasks=await this.marketCloseTasks();const current=currentTasks[coin];if(!current)return;
        if(Math.abs(current.sourceTarget)<=1e-10){
          delete latest.coins[coin];this.audit(latest,'MARKET_CLOSE_FLAT_CONFIRMED',coin,'exchange=0; no open orders');
          await this.save(latest);delete currentTasks[coin];await this.state.storage.put(CLOSE_TASKS_KEY,currentTasks);return;
        }
        if(!allowReverseOpen){current.lastAttempt=0;await this.state.storage.put(CLOSE_TASKS_KEY,currentTasks);return;}
        const sourceMs=current.sourceTime<1e11?current.sourceTime*1000:current.sourceTime;
        const referencePrice=Number((await this.markMids())[coin]);
        if(!Number.isFinite(referencePrice)||referencePrice<=0)throw Error('REVERSAL_INVALID_MARK_PRICE');
        const selectedLeverage=Math.min(LIVE_COPY_PREFERRED_LEVERAGE,Number(asset.maxLeverage));
        if(!Number.isFinite(selectedLeverage)||selectedLeverage<1){
          // Already independently verified flat. Retire only the completed close task;
          // never submit an opposite OPEN without valid leverage metadata.
          delete latest.coins[coin];this.audit(latest,'REVERSAL_OPEN_SKIPPED_METADATA',coin,'exchange flat; next fresh increase');await this.save(latest);
          delete currentTasks[coin];await this.state.storage.put(CLOSE_TASKS_KEY,currentTasks);return;
        }
        const initialQty=liveCopyInitialEntryQty(referencePrice,asset.szDecimals,selectedLeverage);
        const record:Coin={coin,anchorTargetQty:current.sourceTarget,scale:initialQty/Math.abs(current.sourceTarget),confirmedOwnQty:0,pendingIntentId:null,
          suspended:false,lastFillId:current.sourceFillId,lastWhaleTarget:current.sourceTarget,lastPrice:referencePrice,
          lastEventAt:current.sourceTime,episode:current.episode+1,reversalAccumulating:true};
        // Never replay an expired or already attempted reverse entry. A subsequent fresh
        // source increase can open with the same shared entry sizing.
        const reverseId=`REVERSAL_OPEN:${coin}:${current.sourceFillId}`;
        let reason='';
        if(!Number.isFinite(sourceMs)||Date.now()-sourceMs>120000||sourceMs-Date.now()>30000||sourceMs<(latest.startedAt||0))reason='STALE_SOURCE_TARGET';
        else if(Math.abs(referencePrice-current.sourcePrice)/referencePrice>0.005)reason='STALE_SOURCE_PRICE';
        else if(ledger.intents[reverseId])reason='ALREADY_ATTEMPTED';
        else {
          const margin=await this.affordableIncrease(account,initialQty,referencePrice,asset.szDecimals,selectedLeverage,coin,current.sourceTarget>0?'BUY':'SELL');
          if(!margin.qty)reason=`INSUFFICIENT_FREE_MARGIN required=${margin.required}; available=${margin.available}; minimum=${LIVE_COPY_MIN_ORDER_NOTIONAL_USD}; ${margin.diagnostic}`;
          else if(margin.qty<initialQty){
            record.scale=margin.qty/Math.abs(current.sourceTarget);
            this.audit(latest,'REVERSAL_MARGIN_CLIPPED',coin,`requested=${initialQty}; affordable=${margin.qty}; available=${margin.available}; notional=${margin.qty*referencePrice}; ${margin.diagnostic}`);
          }
        }
        if(reason){
          latest.coins[coin]=record;this.audit(latest,'REVERSAL_OPEN_SKIPPED',coin,reason+'; next fresh increase');
          await this.save(latest);delete currentTasks[coin];await this.state.storage.put(CLOSE_TASKS_KEY,currentTasks);return;
        }
        if(!this.liveAuthorized(latest))return;
        const planned=planAndReserve({state:record,ledger,whaleTargetQty:current.sourceTarget,price:referencePrice,szDecimals:asset.szDecimals,
          sourceFillId:current.sourceFillId,intentId:reverseId,now:Date.now()});
        if(!planned.intent||planned.proposal.kind!=='OPEN'||planned.proposal.reduceOnly)throw Error('REVERSAL_OPEN_PLAN_INVALID:'+planned.proposal.reason);
        // Retire close task BEFORE starting an opposite-side write. A crash here can
        // miss an entry but must never cause a duplicate entry or close the new side.
        latest.coins[coin]=record;await this.save(latest);
        delete currentTasks[coin];await this.state.storage.put(CLOSE_TASKS_KEY,currentTasks);
        intentId=reverseId;
        await this.state.storage.put('live_copy_v23_ledger',planned.ledger);
        latest.coins[coin]=planned.state as Coin;await this.save(latest);
        const submitting=beginSubmission(planned.state,planned.ledger,intentId,Date.now());
        await this.state.storage.put('live_copy_v23_ledger',submitting.ledger);
        const result=await executeLiveIoc(this.env,{intentId,coin,direction:current.sourceTarget>0?'LONG':'SHORT',quantity:planned.proposal.quantity,
          reduceOnly:false,referencePrice},account);
        const settled=applyTrustedReceipt(submitting.state,submitting.ledger,{intentId,coin,status:result.status,executed:result.executed,
          filledQty:result.filledQty,requestedQty:result.requestedQty,oid:result.oid},Date.now());
        await this.state.storage.put('live_copy_v23_ledger',settled.ledger);
        const after=await this.load();after.coins[coin]=settled.state as Coin;
        if(settled.outcome==='FILLED'){
          after.coins[coin].scale=Math.abs(settled.ledger.confirmedByCoin[coin])/Math.abs(current.sourceTarget);
          after.coins[coin].reversalAccumulating=false;
        }
        this.audit(after,'REVERSAL_OPEN_'+settled.outcome,coin,`intent=${intentId}; leverage=${selectedLeverage}; requested_qty=${planned.proposal.quantity}; filled_qty=${result.filledQty??0}; fill_price=${result.averageFillPrice??0}; threshold=${LIVE_COPY_MIN_ORDER_NOTIONAL_USD}; response=${JSON.stringify(result.raw??result.status).slice(0,300)}`);
        await this.save(after);this.liveOverviewCache=null;
        if(settled.outcome==='UNKNOWN'||settled.outcome==='PARTIAL')await this.isolateExchangeCoin(coin,intentId,settled.outcome);
        if(typeof result.raw==='string'&&/HTTP_429/.test(result.raw))await this.deferRateLimit(coin,result.raw);
        return;
      }
      if(Math.abs(expected-qty)>1e-9)throw Error('MARKET_CLOSE_POSITION_MISMATCH');
      const owned=snap.coins[coin];
      if(!owned||!Number.isFinite(task.scale)||task.scale<=0)throw Error('MARKET_CLOSE_SOURCE_STATE_MISSING');
      const referencePrice=Number((await this.markMids())[coin]);
      if(!Number.isFinite(referencePrice)||referencePrice<=0)throw Error('MARKET_CLOSE_INVALID_PRICE');
      const latest=await this.load();if(!this.liveAuthorized(latest))return;
      const record:Coin={...owned,confirmedOwnQty:qty,pendingIntentId:null,suspended:false};
      intentId=`MARKET_CLOSE:${coin}:${task.sourceFillId}:${task.attempts}:${task.lastAttempt}`;
      const planned=planAndReserve({state:record,ledger,whaleTargetQty:0,price:referencePrice,szDecimals:asset.szDecimals,
        sourceFillId:task.sourceFillId,intentId,now:Date.now()});
      if(!planned.intent||planned.proposal.kind!=='FULL_CLOSE'||!planned.proposal.reduceOnly){await log('MARKET_CLOSE_RETRY_REQUIRED',planned.proposal.reason);return;}
      await this.state.storage.put('live_copy_v23_ledger',planned.ledger);
      latest.coins[coin]=planned.state as Coin;await this.save(latest);
      const submitting=beginSubmission(planned.state,planned.ledger,intentId,Date.now());
      await this.state.storage.put('live_copy_v23_ledger',submitting.ledger);
      const result=await executeLiveIoc(this.env,{intentId,coin,direction:qty>0?'SHORT':'LONG',quantity:planned.proposal.quantity,
        reduceOnly:true,marketClose:true,referencePrice},account);
      const receipt={intentId,coin,status:result.status,executed:result.executed,filledQty:result.filledQty,requestedQty:result.requestedQty,oid:result.oid};
      const settled=applyTrustedReceipt(submitting.state,submitting.ledger,receipt,Date.now());
      await this.state.storage.put('live_copy_v23_ledger',settled.ledger);
      const after=await this.load();after.coins[coin]=settled.state as Coin;
      const remaining=settled.ledger.confirmedByCoin[coin]||0;
      this.audit(after,'MARKET_CLOSE_'+settled.outcome,coin,`qty=${qty}; ledger_remaining=${remaining}; intent=${intentId}; response=${JSON.stringify(result.raw??result.status).slice(0,500)}`);
      await this.save(after);this.liveOverviewCache=null;
      if(settled.outcome==='UNKNOWN'||settled.outcome==='PARTIAL'){
        await this.isolateExchangeCoin(coin,intentId,settled.outcome);
        if(typeof result.raw==='string'&&/HTTP_429/.test(result.raw))await this.deferRateLimit(coin,result.raw);
        return;
      }
      // Even a full fill is not a permission to open the other side: the next
      // independent cycle verifies flat from the exchange. Rejected/partial closes stay queued.
    }catch(error){
      const detail=String(error);
      if(intentId){const l=await this.ledger();const i=l.intents[intentId];
        if(i&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status))await this.isolateExchangeCoin(coin,intentId,i.status);}
      if(/(?:HTTP_429|429)/.test(detail))await this.deferRateLimit(coin,detail);
      await log('MARKET_CLOSE_RETRY_REQUIRED',detail.slice(0,300));
    }
  }

  // Alarms are serialized by the Durable Object. Never overwrite fresh state from /sync.
  private async applyLatestSourceResume(cursor:{session:string;rowid:number},observed?:{rowid:number;session_id:string;fill_id:string;at:number;payload:string}){
    const row=observed??await this.env.DB!.prepare("SELECT rowid,session_id,fill_id,at,payload FROM mc_watch_events WHERE action='SOURCE_FAST_RESUME' ORDER BY at DESC LIMIT 1").bind().first<{rowid:number;session_id:string;fill_id:string;at:number;payload:string}>();
    if(!row||row.rowid<=cursor.rowid)return cursor;
    // Never splice a different watcher session into a live ownership chain.
    if(cursor.session&&cursor.session!==row.session_id)return cursor;
    const cp=JSON.parse(row.payload);
    if(cp?.source!=='CURRENT_TARGET_SNAPSHOT_NOT_A_FILL'||cp.id!==row.fill_id||cp.at!==row.at||!cp.targets||typeof cp.targets!=='object'||Array.isArray(cp.targets)||!Number.isFinite(row.at)||row.at>Date.now()+30_000||Object.values(cp.targets).some(v=>typeof v!=='number'||!Number.isFinite(v)))throw Error('INVALID_SOURCE_FAST_RESUME_CHECKPOINT');
    await this.cancelSourceRecoveries('SOURCE_SESSION_OR_RESUME_CHANGED');
    const snap=await this.load();const ledger=await this.ledger();const tasks=await this.marketCloseTasks();
    const current=Date.now()-row.at<=LIVE_COPY_FAST_RESUME_AFTER_MS;
    const unresolvedCoins=new Set(Object.values(ledger.intents).filter(i=>['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status)).map(i=>i.coin));
    for(const [coin,owned] of Object.entries(snap.coins)){
      const qty=ledger.confirmedByCoin[coin]||0;
      // Discard the old copy target, not a position, intent or ownership record.
      owned.needsSourceRebase=true;owned.fastResumeNeedsAnchor=true;owned.reversalAccumulating=false;
      if(!current||ledger.suspendedCoins[coin]||Math.abs(qty)<1e-9)continue;
      const target=Object.prototype.hasOwnProperty.call(cp.targets,coin)?Number(cp.targets[coin]):0;
      if(Math.abs(target)>1e-10&&Math.sign(qty)===Math.sign(target)){
        if(unresolvedCoins.has(coin))continue;
        owned.scale=Math.abs(qty/target);owned.anchorTargetQty=target;owned.lastWhaleTarget=target;owned.lastEventAt=row.at;
        // Next fresh fill still revalidates the anchor; no order from a snapshot.
      }else if(this.liveAuthorized(snap)&&Number.isFinite(owned.scale)&&owned.scale>0){
        const previous=tasks[coin];
        if(!previous||previous.sourceTime<=row.at){
          tasks[coin]={coin,sourceTarget:0,sourcePrice:owned.lastPrice,sourceTime:row.at,sourceFillId:row.fill_id,scale:previous?.scale??owned.scale,episode:previous?.episode??owned.episode,lastAttempt:previous?.lastAttempt??0,attempts:previous?.attempts??0};
          this.audit(snap,'FAST_RESUME_OWNED_CLOSE_QUEUED',coin,'Source now flat or opposite; reduce-only; exchange ownership verification required');
        }
      }
    }
    // Keep all outstanding close obligations but suppress reversal entries
    // based on source events preceding the new snapshot boundary.
    for(const task of Object.values(tasks))if(task.sourceTime<=row.at)task.sourceTarget=0;
    await this.state.storage.put(CLOSE_TASKS_KEY,tasks);
    this.audit(snap,'SOURCE_FAST_RESUME_APPLIED',undefined,`skipped_rowids=${Math.max(0,row.rowid-cursor.rowid-1)}; boundary=${row.at}; snapshot_fresh=${current}; no historical order replay`);
    await this.save(snap);
    const next={session:row.session_id,rowid:row.rowid};
    await this.state.storage.put('live_copy_v23_source_resume_floor',row.at);
    await this.state.storage.put('live_copy_v23_d1_cursor',next);
    return next;
  }
  private async checkIdleSource(cursor:{session:string;rowid:number}){
    const key='live_copy_v23_source_health';
    const previous=await this.state.storage.get<any>(key);
    if(previous&&Date.now()-previous.checked_at<60_000)return previous;
    const health:any={checked_at:Date.now(),cursor:{...cursor},status:'UNKNOWN'};
    try{
      const head=await this.env.DB!.prepare('SELECT session_id AS session,rowid,at FROM mc_watch_events ORDER BY rowid DESC LIMIT 1').bind().first<{session:string;rowid:number;at:number}>();
      health.d1_head=head;health.rowid_lag=head?head.rowid-cursor.rowid:null;
      const source=(this.env as any).TRADER_WATCH;
      if(source){
        const stub=source.getByName?source.getByName('btc-trader-watch-v1'):source.get(source.idFromName('btc-trader-watch-v1'));
        const r=await stub.fetch(new Request('https://trader-watch/multi/source-health-v1',{headers:{authorization:`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`}}));
        if(r.ok)health.watcher=await r.json();else health.watcher_error='HTTP_'+r.status;
      }else health.watcher_error='TRADER_WATCH_BINDING_MISSING';
      const w=health.watcher;
      health.status=(!head&&cursor.rowid>0)|| (head&&head.rowid<cursor.rowid)?'D1_CURSOR_AHEAD':
        w?.session_id&&cursor.session&&w.session_id!==cursor.session?'WATCHER_SESSION_CHANGED':
        w?.active===false?'WATCHER_STOPPED':w?.alarm_rearmed?'WATCHER_ALARM_REARMED':
        w?.retry_after>Date.now()?'WATCHER_RATE_BACKOFF':w?.last_error?'WATCHER_POLL_ERROR':w?.active&&(!w.last_poll||Date.now()-w.last_poll>90_000)?'WATCHER_POLL_STALE':
        w?.scan_lag_ms>120_000?'WATCHER_CATCHING_UP':health.watcher_error?'WATCHER_HEALTH_UNAVAILABLE':
        head&&Date.now()-Number(head.at)*(Number(head.at)<1e11?1000:1)>120_000?'SOURCE_NO_RECENT_ROWS':'IDLE_NO_NEW_ROWS';
    }catch(e){health.status='SOURCE_HEALTH_CHECK_FAILED';health.error=String(e).slice(0,200);}
    await this.state.storage.put(key,health);
    const latest=await this.load();
    if(health.status==='IDLE_NO_NEW_ROWS'&&health.watcher?.ok===true&&health.watcher?.active===true){
      this.audit(latest,'SOURCE_HEALTH_OK',undefined,`rowid=${cursor.rowid}; d1_lag=${health.rowid_lag}; watcher_lag_ms=${health.watcher.scan_lag_ms}; rate_failures=${health.watcher.rate_failures}; fast_resume_count=${health.watcher.fast_resume_count||0}; watcher_route=${health.watcher.watcher_route||'DIRECT'}`);
    }else this.audit(latest,'SOURCE_HEALTH',undefined,JSON.stringify(health).slice(0,1200));
    await this.save(latest);
    return health;
  }
  private apiMonitorSource:{at:number;data:any;error?:string}|null=null;
  private apiMonitorInFlight:Promise<void>|null=null;
  private apiMonitorSampledPeak=0;
  private async apiMonitorReport(){
    if(!this.apiMonitorSource||Date.now()-this.apiMonitorSource.at>=10_000){
      if(!this.apiMonitorInFlight)this.apiMonitorInFlight=(async()=>{
        try{const source=(this.env as any).TRADER_WATCH;if(!source)throw Error('TRADER_WATCH_BINDING_MISSING');
          const stub=source.getByName?source.getByName('btc-trader-watch-v1'):source.get(source.idFromName('btc-trader-watch-v1'));
          const r=await stub.fetch(new Request('https://trader-watch/multi/api-monitor-v1',{headers:{authorization:`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`}}));
          if(!r.ok)throw Error('SOURCE_MONITOR_HTTP_'+r.status);const v:any=await r.json();if(!v?.ok||!Number.isFinite(v.monitor?.weight))throw Error('SOURCE_MONITOR_INVALID');
          this.apiMonitorSource={at:Date.now(),data:v.monitor};
        }catch(e){this.apiMonitorSource={at:Date.now(),data:this.apiMonitorSource?.data||null,error:String(e).slice(0,200)};}
      })().finally(()=>{this.apiMonitorInFlight=null;});
      await this.apiMonitorInFlight;
    }
    const local=hlControllerMeter.snapshot(),remote=this.apiMonitorSource?.data||null;
    const complete=!!remote&&!this.apiMonitorSource?.error&&Math.abs(local.at-remote.at)<=15_000;
    const combined=complete?local.weight+remote.weight:null;
    if(combined!==null)this.apiMonitorSampledPeak=Math.max(this.apiMonitorSampledPeak,combined);
    return {ok:true,limit:1200,at:local.at,controller:local,source:remote,source_error:this.apiMonitorSource?.error||null,combined_weight:combined,combined_sampled_peak:this.apiMonitorSampledPeak,read_route:hlReadProxyRoute(this.env),write_route:hlWriteProxyRoute(this.env),scope:'LOCAL_REST_ESTIMATE_ACROSS_ROUTES_NOT_IP_TOTAL',rounding:'CEIL_ITEMS_CONSERVATIVE',window_alignment_ms:remote?Math.abs(local.at-remote.at):null};
  }
  private resetRunning=false;
  private mutationRunning=false;
  private activeOperations=0;
  async alarm():Promise<void>{
    if(this.resetRunning)return;
    if(this.mutationRunning){if(((await this.load()).mode==='RUNNING'||await this.makerPending())&&this.state.storage.setAlarm)await this.state.storage.setAlarm(Date.now()+5000);return;}
    this.mutationRunning=true;this.activeOperations++;
    try{await this.restoreRateBackoff();await this.alarmCore();}finally{try{await this.persistRateBackoff();}finally{this.activeOperations--;this.mutationRunning=false;}}
  }
  private async alarmCore():Promise<void>{
    let requestedRetry=0;
    if(await this.state.storage.get('live_copy_v23_reset_incomplete'))return;
    // Maker cleanup survives STOP. Pending blocks all fresh exchange writes.
    if(await this.resolveMakerPending()){
      const p=await this.makerPending();
      if(p&&this.state.storage.setAlarm)await this.state.storage.setAlarm(Math.max(Date.now()+1000,p.nextAt,rateDeadline()));
      return;
    }
    const s=await this.load();
    if(s.mode!=='RUNNING')return;
    try{
      const response=await this.fetchCore(new Request('https://live-copy.internal/sync',{
        method:'POST',headers:{authorization:`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`,'content-type':'application/json'},body:'{}'
      }));
      const result:any=await response.json();
      if(result.deferred&&Number.isFinite(Number(result.retry_after)))requestedRetry=Number(result.retry_after);
      if(result.error==='MUTATION_BUSY'){
        if((await this.load()).mode==='RUNNING'&&this.state.storage.setAlarm)await this.state.storage.setAlarm(Date.now()+5000);
        return;
      }
      if(!response.ok){
        const latest=await this.load();this.audit(latest,'AUTO_SYNC_ERROR',undefined,JSON.stringify(result).slice(0,240));
        await this.save(latest);await this.halt('AUTO_SYNC_ERROR:'+String(result.error||result.failure?.error||'UNKNOWN'));return;
      }
      if(!result.deferred){
        this.syncLastOkAt=Date.now();
        // Avoid a storage write every idle 5-second cycle; preserve a durable heartbeat.
        if(this.syncLastOkAt-this.syncHeartbeatPersistedAt>=15_000){
          await this.state.storage.put('live_copy_v23_sync_heartbeat',{startedAt:s.startedAt,at:this.syncLastOkAt});
          this.syncHeartbeatPersistedAt=this.syncLastOkAt;
        }
      }
      // Quiet healthy idle cycles; preserve non-idle statuses and all errors.
      if(result.deferred||result.processed||result.ignored|| (result.source_health&&result.source_health.status!=='IDLE_NO_NEW_ROWS')){
        const latest=await this.load();
        this.audit(latest,result.deferred?'AUTO_SYNC_DEFERRED':'AUTO_SYNC_OK',undefined,
          result.deferred?`${result.reason||'RATE_LIMIT'} retry_after=${result.retry_after}`:`processed=${result.processed||0} ignored=${result.ignored||0}${result.source_health?' source='+result.source_health.status:''}`);
        await this.save(latest);
      }
    }catch(error){
      const latest=await this.load();this.audit(latest,'AUTO_SYNC_EXCEPTION',undefined,String(error).slice(0,240));
      await this.save(latest);await this.halt('AUTO_SYNC_EXCEPTION:'+String(error).slice(0,160));return;
    }
    if((await this.load()).mode==='RUNNING'&&this.state.storage.setAlarm){
      const retryAfter=Math.max(rateDeadline(),await this.state.storage.get<number>(this.RATE_KEY)||0,await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY)||0);
      const pendingMaker=await this.makerPending();
      await this.state.storage.setAlarm(pendingMaker?Math.max(Date.now()+1000,pendingMaker.nextAt,retryAfter):Math.max(Date.now()+5000,retryAfter,requestedRetry));
    }
  }
  private async ledger(){return await this.state.storage.get<LiveLedger>('live_copy_v23_ledger')||emptyLiveLedger();}
  private liveEnabled(){return this.env.LIVE_COPY_TRADING_ENABLED==='true'&&this.env.LIVE_COPY_AUTO_EXECUTION_ENABLED==='true'&&this.env.LIVE_COPY_LEVERAGE_VERIFIED==='true'&&this.env.LIVE_COPY_LEVERAGE_MODE==='cross';}
  private liveAuthorized(s:Snapshot){return s.mode==='RUNNING'&&s.sessionKind==='LIVE'&&this.liveArmAt!==null&&this.liveArmAt===s.startedAt&&this.liveEnabled();}
  // A Durable Object isolate may be recreated between 5-second alarms.
  // Restore authorization only for the exact previously confirmed LIVE session.
  private async restoreLiveArm(s:Snapshot){
    if(s.mode!=='RUNNING'||s.sessionKind!=='LIVE'||!this.liveEnabled()||!s.startedAt){this.liveArmAt=null;return;}
    if(this.liveArmAt===s.startedAt)return;
    const stored=await this.state.storage.get<{startedAt:number}>('live_copy_v23_stage15_live_arm');
    this.liveArmAt=stored?.startedAt===s.startedAt?s.startedAt:null;
  }
  private async halt(reason:string,coin?:string){this.liveArmAt=null;await this.state.storage.put('live_copy_v23_stage15_live_arm',null);const s=await this.load();s.mode='STOPPED';this.audit(s,'LIVE_HALTED',coin,reason);await this.save(s);
    await this.cancelSourceRecoveries('STOPPED_OR_SESSION_CHANGED');
    const p=await this.makerPending();if(p&&this.state.storage.setAlarm)await this.state.storage.setAlarm(Math.max(Date.now()+1000,p.nextAt,rateDeadline()));else if(this.state.storage.deleteAlarm)await this.state.storage.deleteAlarm();}
  async fetch(request:Request):Promise<Response>{
    if(!this.env.LIVE_COPY_ADMIN_TOKEN||request.headers.get('authorization')!==`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`)return json({ok:false,error:'UNAUTHORIZED'},401);
    const path=new URL(request.url).pathname;
    if(request.method==='POST'&&path==='/telegram-alert-tick'){
      if(this.alertTickRunning)return json({ok:true,busy:true});
      this.alertTickRunning=true;
      try{
      const env=this.env;
  // Probe the local proxy health endpoints only; NEVER query Hyperliquid from this monitor.
  const readProbe=async()=>{
    const mode=hlReadProxyRoute(env),watch=String(env.HL_WATCH_PROXY_MODE||'DIRECT').trim().toUpperCase();
    if(mode==='INVALID'||!['DIRECT','PROXY'].includes(watch))return 'INVALID_CONFIG';
    if(mode!=='PROXY'&&watch!=='PROXY')return 'DIRECT';
    try{const u=new URL(env.HL_WATCH_PROXY_URL||'');const token=env.HL_WATCH_PROXY_TOKEN||'';
      if(u.protocol!=='https:'||u.username||u.password||u.search||u.hash||u.port||u.pathname!=='/info'||token.length<32)return 'INVALID_CONFIG';
      u.pathname='/health';const r=await fetch(u.toString(),{headers:{authorization:'Bearer '+token},redirect:'manual',signal:AbortSignal.timeout(6000)});
      if(!r.ok)return 'HTTP_'+r.status;const d:any=await r.json();return d?.ok===true?'OK':'INVALID_RESPONSE';
    }catch{return 'NETWORK_OR_TIMEOUT';}
  };
  const writeProbe=async()=>{if(hlWriteProxyRoute(env)==='DIRECT')return 'DIRECT';
    try{await hlWriteProxyPreflight(env);return 'OK';}catch(e){const code=String(e).match(/WRITE_PROXY_[A-Z0-9_]+/);return code?.[0]||'NETWORK_OR_TIMEOUT';}
  };
      const s=await this.load();const storage=this.state.storage as any;
      const [arm,alarm,rate,reconcile,reset,heartbeat]=await Promise.all([
        storage.get('live_copy_v23_stage15_live_arm'),typeof storage.getAlarm==='function'?storage.getAlarm():Promise.resolve(null),storage.get(this.RATE_KEY),storage.get(this.RECONCILE_BACKOFF_KEY),storage.get('live_copy_v23_reset_incomplete'),storage.get('live_copy_v23_sync_heartbeat')]);
      let source:any=null;let source_error=false;
      try{const ns=(this.env as any).TRADER_WATCH;if(!ns)throw Error('SOURCE_BINDING');
        const stub=ns.getByName?ns.getByName('btc-trader-watch-v1'):ns.get(ns.idFromName('btc-trader-watch-v1'));
        const r=await stub.fetch(new Request('https://trader-watch/multi/alert-health-v1',{headers:{authorization:`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`}}));
        if(!r.ok)throw Error('SOURCE_HTTP');const d:any=await r.json();if(d?.ok!==true)throw Error('SOURCE_INVALID');source=d;
      }catch{source_error=true;}
      const data={ok:true,schema:1,at:Date.now(),mode:s.mode,session_kind:s.sessionKind||null,started_at:s.startedAt,
        live_armed:s.mode==='RUNNING'&&s.sessionKind==='LIVE'&&this.liveEnabled()&&!!s.startedAt&&arm?.startedAt===s.startedAt,
        alarm_known:typeof storage.getAlarm==='function',alarm_at:alarm,reset_incomplete:!!reset,
        sync_last_ok_at:Math.max(Number(s.startedAt)||0,heartbeat?.startedAt===s.startedAt?Number(heartbeat.at)||0:0,this.syncLastOkAt),
        rate_backoff_until:Math.max(Number(rate)||0,Number(reconcile)||0,rateDeadline()),
        controller_last429:hlControllerMeter.snapshot().last429,source,source_error,events:s.alertEvents||[]};
      const [proxy_read,proxy_write]=await Promise.all([readProbe(),writeProbe()]);
      return json(await processLiveCopyAlerts(this.state.storage,this.env,{...data,proxy_read,proxy_write}));
      }catch{console.warn('LIVE_COPY_TELEGRAM_ALERT_TICK_FAILED');return json({ok:false,error:'ALERT_TICK_FAILED'},503);}
      finally{this.alertTickRunning=false;}
    }
    if(request.method==='GET'&&path==='/api-monitor')return json(await this.apiMonitorReport());
    if(this.resetRunning)return json({ok:false,error:'FULL_RESET_BUSY'},409);
    if(path==='/full-reset'&&request.method==='POST'){
      if(this.activeOperations)return json({ok:false,error:'OPERATIONS_IN_FLIGHT_RETRY'},409);
      this.resetRunning=true;
      try{return await this.fullReset(request);}finally{this.resetRunning=false;}
    }
    const mutation=request.method==='POST'&&path!=='/accounting-rebuild';
    if(mutation&&this.mutationRunning)return json({ok:false,error:'MUTATION_BUSY'},409);
    if(mutation)this.mutationRunning=true;
    this.activeOperations++;
    try{
      if(request.method==='POST'&&await this.state.storage.get('live_copy_v23_reset_incomplete'))
        return json({ok:false,error:'FULL_RESET_INCOMPLETE_RETRY_RESET'},409);
      const usesExchange=path!=='/status'&&path!=='/accounting-history';
      if(usesExchange)await this.restoreRateBackoff();
      return await this.fetchCore(request);
    }finally{try{if(path!=='/status'&&path!=='/accounting-history')await this.persistRateBackoff();}finally{this.activeOperations--;if(mutation)this.mutationRunning=false;}}
  }
  private async fullReset(request:Request):Promise<Response>{
    const storage=this.state.storage;
    let body:any;try{body=await request.json();}catch{return json({ok:false,error:'INVALID_JSON'},400);}
    if(body?.confirm!=='DELETE_LIVE_COPY_AND_MULTICOIN_HISTORY')return json({ok:false,error:'EXPLICIT_RESET_CONFIRMATION_REQUIRED'},400);
    if(await this.makerPending())return json({ok:false,error:'MAKER_PENDING_CANCEL_BEFORE_RESET'},409);
    // FULL RESET is also a STOP command; no manual stop is required.
    await this.halt('FULL_RESET_AUTO_STOP');
    if(!storage.list||!storage.delete||!storage.deleteAlarm)return json({ok:false,error:'RESET_STORAGE_METHODS_UNAVAILABLE'},503);
    const source=(this.env as any).TRADER_WATCH;
    if(!source)return json({ok:false,error:'TRADER_WATCH_BINDING_MISSING'},503);
    let marked=false;
    try{
      const ledger=await this.ledger();
      const unresolved=Object.values(ledger.intents).filter(i=>['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
      // Old local intents may outlive a closed exchange position. Reset is abandonment
      // of local history, not a claim that the orders were never executed.
      const resetQuietMs=5*60_000;
      const unresolvedDetails=unresolved.map(i=>({id:i.id,coin:i.coin,status:i.status,oid:i.exchangeOid||null,updatedAt:i.updatedAt||i.createdAt||null}));
      const recentUnresolved=unresolved.filter(i=>{
        const last=Math.max(Number(i.createdAt)||0,Number(i.updatedAt)||0);
        return !Number.isFinite(last)||last<=0||Date.now()-last<resetQuietMs;
      });
      // Fresh exchange verification; do not close/cancel anything automatically.
      for(let pass=0;pass<2;pass++){
        if(pass===1&&unresolved.length)await new Promise<void>(resolve=>setTimeout(resolve,2000));
        const user=this.env.HYPERLIQUID_MASTER_ACCOUNT?.trim()||'';
        if(!/^0x[0-9a-fA-F]{40}$/.test(user))throw Error('MASTER_ACCOUNT_NOT_CONFIGURED');
        const stateResponse=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'clearinghouseState',user})});
        if(!stateResponse.ok)throw Error('RESET_ACCOUNT_HTTP_'+stateResponse.status);
        const state:any=await stateResponse.json();
        if(!Array.isArray(state?.assetPositions)||state.assetPositions.some((e:any)=>e?.position?.szi===null||e?.position?.szi===undefined||!Number.isFinite(Number(e.position.szi))))throw Error('RESET_ACCOUNT_RESPONSE_INVALID');
        const positions=state.assetPositions.filter((e:any)=>Number(e.position.szi)!==0);
        if(positions.length)return json({ok:false,error:'RESET_EXCHANGE_POSITIONS_PRESENT',count:positions.length},409);
        const r=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'frontendOpenOrders',user})});
        if(!r.ok)throw Error('RESET_OPEN_ORDERS_HTTP_'+r.status);
        const orders=await r.json();if(!Array.isArray(orders))throw Error('RESET_OPEN_ORDERS_INVALID');
        if(orders.length)return json({ok:false,error:'RESET_EXCHANGE_ORDERS_PRESENT',count:orders.length},409);
      }
      if(recentUnresolved.length)return json({ok:false,error:'RESET_RECENT_OR_UNDATED_INTENTS',count:recentUnresolved.length,detail:JSON.stringify(unresolvedDetails)},409);
      if(unresolved.length&&body.abandon_old_intents!==true)return json({ok:false,error:'RESET_UNRESOLVED_EXCHANGE_INTENTS',count:unresolved.length,detail:JSON.stringify(unresolvedDetails)},409);
      const stub=source.getByName?source.getByName('btc-trader-watch-v1'):source.get(source.idFromName('btc-trader-watch-v1'));
      await storage.put('live_copy_v23_reset_incomplete',true);marked=true;
      this.liveArmAt=null;this.markCache=null;this.liveOverviewCache=null;this.overviewLastGood=null;this.overviewModeCache=null;
      await storage.deleteAlarm();
      const upstream=await stub.fetch(new Request('https://trader-watch/multi/full-reset-direct-v2',{method:'POST',headers:{authorization:`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`,'content-type':'application/json'},body:JSON.stringify({confirm:body.confirm})}));
      const sourceResult:any=await upstream.json();
      if(!upstream.ok||!sourceResult.ok)throw Error((upstream.status===404?'SOURCE_RUNTIME_VERSION_MISMATCH: expected full-reset-direct-v2; check TRADER_WATCH binding/deployment. ':'SOURCE_RESET_FAILED: ')+JSON.stringify(sourceResult));
      // Delete all controller-owned keys, including historical archive objects.
      // Keep the failure marker until the very last operation; unrelated keys survive.
      let deleted=0;
      for(;;){
        const page=await storage.list({prefix:'live_copy_v23_',limit:128});
        const keys=[...page.keys()].filter(k=>k!=='live_copy_v23_reset_incomplete');
        if(!keys.length)break;
        await storage.delete(keys);deleted+=keys.length;
      }
      await this.save(fresh());
      await storage.delete('live_copy_v23_reset_incomplete');
      return json({ok:true,reset:true,mode:'STOPPED',controller_keys_deleted:deleted,abandoned_old_intents:unresolved.length,source:sourceResult,positions_untouched:true,next_step:'START MULTI WATCH, then START LIVE COPY'});
    }catch(e){return json({ok:false,error:marked?'FULL_RESET_INCOMPLETE_RETRY_RESET':'FULL_RESET_PREFLIGHT_FAILED',detail:String(e)},503);}
  }
  private async fetchCore(request:Request):Promise<Response>{
    if(!this.env.LIVE_COPY_ADMIN_TOKEN||request.headers.get('authorization')!==`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`)return json({ok:false,error:'UNAUTHORIZED'},401);
    const path=new URL(request.url).pathname;
    const s=await this.load();
    await this.restoreLiveArm(s);
    if(request.method==='GET'&&path==='/accounting-history'){
      try{return json({ok:true,report:await this.lifetimeSaved(),suggested_start_ms:await this.lifetimeSuggestion(s)});}catch(e){return json({ok:false,error:'ACCOUNTING_READ_FAILED',detail:String(e)},503);}
    }
    if(request.method==='POST'&&path==='/accounting-rebuild'){
      if(s.mode==='RUNNING'||this.overviewInFlight||this.mutationRunning)return json({ok:false,error:'ACCOUNTING_REBUILD_DISABLED_WHILE_TRADING_OR_OVERVIEW_BUSY'},409);
      if(await this.overviewBlocked())return json({ok:false,error:'ACCOUNTING_RATE_BACKOFF'},429);
      if(this.lifetimeAccountingBusy)return json({ok:false,error:'ACCOUNTING_BUSY'},409);
      this.lifetimeAccountingBusy=true;
      try{return json({ok:true,report:await this.lifetimeRebuild(await request.json())});}catch(e){return json({ok:false,error:'ACCOUNTING_REBUILD_FAILED',detail:String(e)},503);}finally{this.lifetimeAccountingBusy=false;}
    }
    if(request.method==='GET'&&path==='/overview'){
      // Read-only dashboard; order execution does not use this cache.
      const now=Date.now(),sessionStart=s.startedAt||null;
      const cached=this.overviewLastGood?.sessionStart===sessionStart?this.overviewLastGood:null;
      const fallback=(reason:string)=>cached?json({...cached.data,overview_stale:true,overview_deferred_reason:reason}):json({ok:false,error:'LIVE_OVERVIEW_DEFERRED',detail:reason},503);
      if(cached&&now-cached.at<this.OVERVIEW_INTERVAL_MS)return json(cached.data);
      if(this.overviewInFlight||now<this.overviewNextAttemptAt)return fallback('OVERVIEW_COOLDOWN_OR_IN_FLIGHT');
      this.overviewInFlight=true;this.overviewNextAttemptAt=now+this.OVERVIEW_INTERVAL_MS;
      try {
        const blocked=await this.overviewBlocked();if(blocked)return fallback(blocked);
        const account=await readLiveAccount(this.env,this.state.storage,'DASHBOARD');
        const balances=await this.displayBalances(account,type=>this.overviewDisplayInfo(account.masterAccount.toLowerCase(),type));
        const captured=Date.now();
        const ledger=await this.ledger();
        const h=await this.overviewHistory(account);
        const base=this.lifetimeReferenceCapital,equity=balances.equity;
        const rawPnl=equity-base;
        // Never invent a trading result to force the fills to reconcile. The residual
        // is balance-derived (includes funding/other changes unless explicitly removed).
        const pnl=h.flow!==null?rawPnl-h.flow:null;
        const balanceNet=pnl!==null?pnl-balances.unrealized:null;
        const balanceTradeNet=balanceNet!==null&&h.funding!==null&&h.withdrawalFees!==null?balanceNet-h.funding+h.withdrawalFees:null;
        const fillNet=h.gross!==null&&h.fees!==null?h.gross-h.fees:null;
        const expectedEquity=fillNet!==null&&h.funding!==null&&h.flow!==null&&h.withdrawalFees!==null?base+fillNet+h.funding+h.flow-h.withdrawalFees+balances.unrealized:null;
        const data={ok:true,mode:'LIVE_HYPERLIQUID_READ_ONLY',session_started_at:sessionStart,
          captured_at:captured,history_captured_at:h.at,capital_reference_usd:base,session_start_account_value_usd:base,
          equity_usd:equity,roi_pct:rawPnl/base*100,account_pnl_usd:rawPnl,flow_adjusted_roi_pct:pnl!==null?pnl/base*100:null,
          roi_note:'Капитал $100 от първоначалното зареждане; ROI е промяна на реалния USDC баланс спрямо него, без корекция за последващи трансфери.',
          capital_source:'FIXED_INITIAL_CAPITAL_100',accounting_start_ms:this.lifetimeFundingStartMs,
          expected_equity_usd:expectedEquity,equity_difference_usd:expectedEquity!==null?equity-expectedEquity:null,
          portfolio_account_value_usd:h.portfolioEquity,portfolio_snapshot_at:h.portfolioAt,
          perp_unrealized_usd:balances.unrealized,perp_withdrawable_usd:account.withdrawable,
          free_margin_usd:balances.free,used_margin_usd:balances.used,account_mode:balances.mode,equity_source:balances.source,spot_usdc_total:balances.spotTotal,spot_usdc_hold:balances.spotHold,perp_account_value:account.accountValue,
          open_positions:account.positions.length,
          real_position_rows:account.positions.map(p=>({coin:p.coin,qty:p.qty,entry:p.entry,
            unrealized_usd:Number.isFinite(p.unrealized)?p.unrealized:null,
            margin_usd:Number.isFinite(p.marginUsed)?p.marginUsed:null,
            ledger_qty:ledger.confirmedByCoin[p.coin]||0})),
          unrealized_usd:balances.unrealized,closed_confirmed_orders:h.closeCount,
          realized_gross_usd:h.gross,fees_usd:h.fees,realized_net_usd:balanceNet,
          balance_trade_net_usd:balanceTradeNet,fill_net_usd:fillNet,funding_usd:h.funding,external_net_flow_usd:h.flow,withdrawal_fees_usd:h.withdrawalFees,
          turnover_usd:h.turnover,matched_exchange_fills:h.fillCount,win_rate_pct:null,
          processed_events:Object.keys(s.seen).length,
          skipped_signals:Object.values(s.skippedCoins||{}).reduce((v,p)=>v+(p.count||0),0),
          maker_skipped_signals:this.makerStats(ledger).actual_missed,
          accuracy_pct:null,session_fill_data_complete:false,
          accounting_note:'Сделки и такси: целият USDC perp акаунт от зареждането (без OID филтър); историята не е доказано пълна. Нетото по баланс включва funding и други неразпределени разлики. Историята се допълва постепенно в D1; възможни са закъснели или недостъпни записи. Portfolio е отделна периодична снимка, не текущ баланс. '+(h.warnings.length?'История: '+h.warnings.join(' | '):''),
          exchange_fill_error:h.warnings.length?h.warnings.join(' | '):null};
        this.liveOverviewCache={at:Date.now(),sessionStart,data};
        this.overviewLastGood=this.liveOverviewCache;
        return json(data);
      }catch(e){await this.overviewNote429(e);return fallback(String(e));}
      finally{this.overviewInFlight=false;}
    }
    if(request.method==='GET'&&path==='/status'){const statusLedger=await this.ledger();return json({ok:true,version:'V2.3_STAGE18_V3_6_FAST_MAKER_FULL_API_PROXY',write_route:hlWriteProxyRoute(this.env),maker_test_active:this.makerTestActive(s),maker_fallback_active:this.makerFallbackActive(s),maker_stats:this.makerStats(statusLedger),source_recovery_waiting:Object.values(await this.sourceRecoveries()).map(p=>({coin:p.coin,intentId:p.intentId,not_before:p.recoveryAnchor?.notBefore,expires_at:p.createdAt+LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS})),maker_pending:await this.makerPending().then(p=>p?{coin:p.coin,intentId:p.intentId,created_at:p.createdAt,next_at:p.nextAt,fallback_wait_source:!!p.fallbackWaited&&!!p.terminal,last_error:p.lastError||null}:null),source_health:await this.state.storage.get('live_copy_v23_source_health')||null,d1_cursor:await this.state.storage.get('live_copy_v23_d1_cursor')||null,market_close_tasks:Object.values(await this.marketCloseTasks()),reset_incomplete:!!(await this.state.storage.get('live_copy_v23_reset_incomplete')),mode:s.mode,auto_sync_enabled:s.mode==='RUNNING',poll_interval_seconds:5,live_execution_wired:true,manual_close_wired:true,session_kind:s.sessionKind||'DRY_RUN',live_session_authorized:this.liveAuthorized(s),manual_close_enabled:this.env.LIVE_COPY_TRADING_ENABLED==='true'&&(this.env as any).LIVE_COPY_MANUAL_CLOSE_ENABLED==='true',trading_enabled:this.liveAuthorized(s),auto_execution_configured:this.liveEnabled(),started_at:s.startedAt,coins:Object.values(s.coins),recent:s.recent,skipped_coins:Object.entries(s.skippedCoins||{}).map(([coin,item])=>({coin,...item})).sort((a,b)=>b.at-a.at),processed_event_ids:Object.keys(s.seen).length,ledger_intents:Object.keys(statusLedger.intents).length,pending_exchange_coins:Object.keys((await this.state.storage.get<Record<string,unknown>>('live_copy_v23_pending_exchange'))||{}),pending_exchange_reason:'ONLY_UNRESOLVED_EXCHANGE_WRITES',rate_backoff_until:Math.max(rateDeadline(),await this.state.storage.get<number>(this.RATE_KEY)||0),reconcile_backoff_until:(await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY))||0,reconcile_interval_seconds:this.RECONCILE_INTERVAL_MS/1000,pending_exchange_details:Object.entries((await this.state.storage.get<Record<string,{intentId:string;firstSeen:number;lastCheck:number;emptyChecks:number;flatUnknownChecks?:number;flatUnknownLastAt?:number;ownedChecks?:number;ownedLastAt?:number;ownedFingerprint?:string}>>('live_copy_v23_pending_exchange'))||{}).map(([coin,p])=>({coin,...p})),source_rebase_coins:Object.values(s.coins).filter(c=>c.needsSourceRebase).map(c=>c.coin),direction_mismatch_coins:Object.values(s.coins).filter(c=>Math.abs(c.confirmedOwnQty)>1e-9&&Math.abs(c.lastWhaleTarget)>1e-9&&Math.sign(c.confirmedOwnQty)!==Math.sign(c.lastWhaleTarget)).map(c=>c.coin)});}
    if(request.method==='GET'&&path==='/archive-summary'){
      const history=await this.state.storage.get<Array<{at:number;key:string;intents:number;unresolved:number}>>('live_copy_v23_archive_index')||[];
      return json({ok:true,archives:history.slice(-50),total_archives:history.length,read_only:true});
    }
    if(request.method!=='POST')return json({ok:false,error:'NOT_FOUND'},404);
    let body:any={};try{body=await request.json();}catch{return json({ok:false,error:'INVALID_JSON'},400);}
    if(path==='/capital-100'){
      if(body.confirm!=='SET_CURRENT_SESSION_CAPITAL_100')return json({ok:false,error:'CONFIRM_CAPITAL_100_REQUIRED'},400);
      if(!s.startedAt||s.sessionKind!=='LIVE')return json({ok:false,error:'NO_LIVE_SESSION'},409);
      await this.state.storage.put('live_copy_v23_overview_baseline',{startedAt:s.startedAt,accountValue:100,source:'MANUAL_USER_100',at:Date.now()});
      this.liveOverviewCache=null;
      return json({ok:true,capital_reference_usd:100,session_started_at:s.startedAt,source:'MANUAL_USER_100'});
    }
    if(path==='/stop'){this.liveArmAt=null;await this.state.storage.put('live_copy_v23_stage15_live_arm',null);s.mode='STOPPED';this.audit(s,'STOP');await this.save(s);
      await this.cancelSourceRecoveries('STOPPED_OR_SESSION_CHANGED');
      const p=await this.makerPending();if(p&&this.state.storage.setAlarm){p.nextAt=Date.now();await this.state.storage.put(MAKER_PENDING_KEY,p);await this.state.storage.setAlarm(Math.max(Date.now()+1000,rateDeadline()));}else if(this.state.storage.deleteAlarm)await this.state.storage.deleteAlarm();
      return json({ok:true,mode:s.mode,positions_untouched:true,maker_cleanup_pending:!!p});}
    if(path==='/start'){if(await this.makerPending())return json({ok:false,error:'MAKER_PENDING_CANCEL_BEFORE_START'},409);await this.cancelSourceRecoveries('STOPPED_OR_SESSION_CHANGED');this.liveArmAt=null;if(this.liveEnabled()&&body.confirm!=='START_REAL_HYPERLIQUID_COPY')return json({ok:false,error:'EXPLICIT_LIVE_CONFIRMATION_REQUIRED'},409);if(this.liveEnabled()){try{await hlWriteProxyPreflight(this.env);const account=await readLiveAccount(this.env,this.state.storage);
          let ledger=await this.ledger();
          let report=reconcileCopyLedger(ledger,account.positions,account.assetMeta);
          // External manual close: never let a stale confirmed quantity prevent START
          // when exchange twice verifies FLAT, there are no resting orders, and no
          // unresolved writes for that coin. Historical fills/intents remain untouched.
          // A fresh whale ADD / REVERSAL can re-arm the manually closed coin later.
          const blockers=report.rows.filter(r=>r.status!=='MATCH'&&r.status!=='UNRESOLVED_INTENT');
          const unresolvedStatuses=new Set(['PREPARED','SUBMITTING','UNKNOWN','PARTIAL']);
          const candidateRows=blockers.filter(r=>{
            const d=account.assetMeta.find(a=>a.coin===r.coin)?.szDecimals;
            const epsilon=d===undefined?0:0.51*10**(-d);
            return r.status==='MISMATCH' && d!==undefined &&
              Math.abs(r.exchangeQty)<=epsilon && Math.abs(r.expectedQty)>epsilon &&
              !Object.values(ledger.intents).some(i=>i.coin===r.coin&&unresolvedStatuses.has(i.status));
          });
          if(candidateRows.length===blockers.length && candidateRows.length>0){
            const response=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{
              method:'POST',headers:{'content-type':'application/json'},
              body:JSON.stringify({type:'frontendOpenOrders',user:account.masterAccount})});
            if(!response.ok)throw Error('MANUAL_CLOSE_OPEN_ORDERS_HTTP_'+response.status);
            const openOrders=await response.json() as any[];
            if(!Array.isArray(openOrders))throw Error('MANUAL_CLOSE_OPEN_ORDERS_INVALID');
            // A second fresh account snapshot is required before altering local accounting.
            const verified=await readLiveAccount(this.env,this.state.storage);
            const allFlat=candidateRows.every(r=>{
              const d=verified.assetMeta.find(a=>a.coin===r.coin)?.szDecimals;
              const epsilon=d===undefined?0:0.51*10**(-d);
              return d!==undefined &&
                Math.abs(verified.positions.find(p=>p.coin===r.coin)?.qty||0)<=epsilon &&
                !openOrders.some(o=>o.coin===r.coin);
            });
            if(allFlat){
              const latest=await this.ledger();
              const stillSafe=candidateRows.every(r=>
                Math.abs((latest.confirmedByCoin[r.coin]||0)-r.expectedQty)<1e-9 &&
                !Object.values(latest.intents).some(i=>i.coin===r.coin&&unresolvedStatuses.has(i.status)));
              if(stillSafe){
                for(const r of candidateRows){
                  latest.confirmedByCoin[r.coin]=0;
                  latest.suspendedCoins[r.coin]=true;
                  delete s.coins[r.coin];
                  this.audit(s,'EXTERNAL_MANUAL_CLOSE_RECONCILED',r.coin,
                    `old_ledger_qty=${r.expectedQty}; exchange_qty=0; open_orders=0; history_preserved; next_fresh_entry`);
                }
                latest.lastReconciledAt=Date.now();
                await this.state.storage.put('live_copy_v23_ledger',latest);
                await this.save(s);
                ledger=latest;
                report=reconcileCopyLedger(ledger,verified.positions,verified.assetMeta);
              }
            }
          }
          const unresolved=Object.values(ledger.intents).filter(i=>unresolvedStatuses.has(i.status));
          if(report.rows.some(r=>r.status!=='MATCH'&&r.status!=='UNRESOLVED_INTENT') && account.positions.some(p=>Math.abs(p.qty)>1e-10))return json({ok:false,error:'PRE_START_RECONCILIATION_BLOCKED',report},409);
          const pending=await this.state.storage.get<Record<string,{intentId:string;firstSeen:number;lastCheck:number;emptyChecks:number;flatUnknownChecks?:number;flatUnknownLastAt?:number;ownedChecks?:number;ownedLastAt?:number;ownedFingerprint?:string}>>('live_copy_v23_pending_exchange')||{};
          for(const i of unresolved){
            if(!pending[i.coin])pending[i.coin]={intentId:i.id,firstSeen:Date.now(),lastCheck:0,emptyChecks:0};
          }
          await this.state.storage.put('live_copy_v23_pending_exchange',pending);
          if(unresolved.length)this.audit(s,'LIVE_RESUME_ISOLATED_ORDERS',undefined,unresolved.map(i=>i.coin).join(','));}catch(e){return json({ok:false,error:'PRE_START_ACCOUNT_CHECK_FAILED',detail:String(e)},409);}}if(!this.state.storage.setAlarm)return json({ok:false,error:'ALARM_STORAGE_UNAVAILABLE'},503);
      // Fail closed on restart: never silently backfill a stopped interval.
      // Existing owned positions require explicit reconciliation/handling, not a fresh anchor.
      if(this.liveEnabled()){
        let ledger=await this.ledger();
        let openCoins=Object.entries(ledger.confirmedByCoin)
          .filter(([,q])=>Math.abs(q)>1e-9).map(([coin])=>coin);
        // FRESH START AFTER STOP/CLOSE ALL:
        // Historical intents are immutable and archived under a session-specific DO key.
        // The active ledger becomes empty ONLY if the exchange is confirmed flat,
        // no resting orders remain, and uncertain writes are older than a quiet period.
        // Never replay prior source fills or retry an old unknown intent.
        const historicalIntents=Object.values(ledger.intents);
        const outstandingStatuses=new Set(['PREPARED','SUBMITTING','UNKNOWN','PARTIAL']);
        const olderPending=await this.state.storage.get<Record<string,unknown>>('live_copy_v23_pending_exchange')||{};
        if(historicalIntents.length||openCoins.length||Object.keys(olderPending).length){
          const first=await readLiveAccount(this.env,this.state.storage);
          const exchangeFlat=(account:any)=>!account.positions.some((p:any)=>Math.abs(p.qty)>1e-10);
          if(exchangeFlat(first)){
            // Never consider a just-submitted UNKNOWN/SUBMITTING write abandoned.
            const uncertain=historicalIntents.filter(i=>outstandingStatuses.has(i.status));
            const newestUncertain=Math.max(0,...uncertain.map(i=>i.updatedAt||i.createdAt||0));
            const quietMs=120000;
            if(uncertain.length && (!newestUncertain||Date.now()-newestUncertain<quietMs))
              return json({ok:false,error:'FRESH_START_RECENT_UNRESOLVED_INTENTS',
                detail:'Recent or undated exchange intents require reconciliation before a fresh start.',
                unresolved_count:uncertain.length,quiet_period_ms:quietMs},409);
            const orders=async(user:string)=>{
              const response=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{
                method:'POST',headers:{'content-type':'application/json'},
                body:JSON.stringify({type:'frontendOpenOrders',user})});
              if(!response.ok)throw Error('FRESH_START_OPEN_ORDERS_HTTP_'+response.status);
              const rows=await response.json() as any[];
              if(!Array.isArray(rows))throw Error('FRESH_START_OPEN_ORDERS_INVALID');
              return rows;
            };
            const firstOrders=await orders(first.masterAccount);
            if(firstOrders.length)return json({ok:false,error:'FRESH_START_OPEN_ORDERS_PRESENT',count:firstOrders.length},409);
            const second=await readLiveAccount(this.env,this.state.storage);
            if(second.masterAccount!==first.masterAccount||!exchangeFlat(second))
              return json({ok:false,error:'FRESH_START_EXCHANGE_NOT_FLAT_ON_RECHECK'},409);
            const secondOrders=await orders(second.masterAccount);
            if(secondOrders.length)return json({ok:false,error:'FRESH_START_OPEN_ORDERS_PRESENT_ON_RECHECK',count:secondOrders.length},409);
            // Revalidate ledger under the DO event lock immediately before mutation.
            const latest=await this.ledger();
            const ledgerFingerprint=(v:LiveLedger)=>JSON.stringify(v);
            if(ledgerFingerprint(latest)!==ledgerFingerprint(ledger))
              return json({ok:false,error:'FRESH_START_LEDGER_CHANGED_DURING_CHECK'},409);
            const archiveAt=Date.now();
            const archiveKey='live_copy_v23_archive_'+archiveAt;
            const priorArchives=await this.state.storage.get<Array<{at:number;key:string;intents:number;unresolved:number}>>('live_copy_v23_archive_index')||[];
            const archiveIndex=[...priorArchives,{at:archiveAt,key:archiveKey,intents:historicalIntents.length,unresolved:uncertain.length}];
            // Archive first; then replace the active ledger. START remains STOPPED
            // throughout this transition. In case of a storage failure, the next
            // START rechecks exchange state before making any live order.
            await this.state.storage.put(archiveKey,
              {archivedAt:archiveAt,previousStartedAt:s.startedAt,reason:'NEW_SESSION_EXCHANGE_VERIFIED_FLAT',ledger:latest});
            await this.state.storage.put('live_copy_v23_archive_index',archiveIndex);
            await this.state.storage.put('live_copy_v23_ledger',emptyLiveLedger());
            await this.state.storage.put('live_copy_v23_pending_exchange',{});
            await this.state.storage.put('live_copy_v23_coin_recovery_queue',{});
            this.audit(s,'FRESH_START_OLD_LEDGER_ARCHIVED',undefined,
              `prior_intents=${historicalIntents.length}; unresolved_archived=${uncertain.length}; archive=${archiveKey}`);
            ledger=emptyLiveLedger();
            openCoins=[];
          } else if(openCoins.length && openCoins.some(coin=>!s.coins[coin]||ledger.suspendedCoins[coin])){
            return json({ok:false,error:'OWNED_POSITION_STATE_RECONCILIATION_REQUIRED',
              detail:'Exchange positions remain. Cannot start a fresh session or abandon owned exposure.'},409);
          }
        }
        if(openCoins.length){
          // A LIVE session stopped by a cancelled source fill may be restarted
          // without abandoning real positions or resetting their execution history.
          // The existing pre-start exchange reconciliation has already passed.
          if(openCoins.some(coin=>!s.coins[coin]||ledger.suspendedCoins[coin]))
            return json({ok:false,error:'OWNED_POSITION_STATE_RECONCILIATION_REQUIRED'},409);
          if(!await this.state.storage.get('live_copy_v23_d1_cursor'))
            return json({ok:false,error:'MISSING_D1_CURSOR_FOR_LIVE_RESUME'},409);
          for(const coin of openCoins)s.coins[coin].needsSourceRebase=true;
          this.audit(s,'LIVE_RESUME_WITH_OWNED_POSITIONS',undefined,openCoins.join(','));
        }else{
          if(!this.env.DB)return json({ok:false,error:'DB_BINDING_MISSING'},503);
          const latest=await this.env.DB.prepare('SELECT session_id AS session, rowid FROM mc_watch_events ORDER BY rowid DESC LIMIT 1').bind().first<{session:string;rowid:number}>();
          await this.state.storage.put('live_copy_v23_d1_cursor',{session:latest?.session||'',rowid:latest?.rowid||0});
          s.coins={};s.seen={};await this.state.storage.put(CLOSE_TASKS_KEY,{});
          // Record a NEW session equity baseline before any new fill can execute.
          // Never fabricate a historical start balance on a running session.
        }
        try {
          const baseAccount=await readLiveAccount(this.env,this.state.storage);
          const balance=await this.overviewBalances(baseAccount);
          await this.state.storage.put('live_copy_v23_overview_pending_baseline',{
            accountValue:balance.equity,source:balance.source,at:Date.now()
          });
        } catch (e) {
          await this.state.storage.put('live_copy_v23_overview_pending_baseline',null);
          this.audit(s,'OVERVIEW_BASELINE_UNAVAILABLE',undefined,String(e).slice(0,100));
        }
      }
      s.mode='RUNNING';s.startedAt=Date.now();s.sessionKind=this.liveEnabled()?'LIVE':'DRY_RUN';s.makerTestStartedAt=LIVE_COPY_MAKER_TEST&&s.sessionKind==='LIVE'?s.startedAt:undefined;s.makerFallbackStartedAt=s.makerTestStartedAt;s.fastMakerStartedAt=s.makerTestStartedAt;this.syncLastOkAt=s.startedAt;this.syncHeartbeatPersistedAt=0;this.audit(s,s.sessionKind==='LIVE'?'START_AUTO_SYNC_LIVE':'START_AUTO_SYNC_DRY_RUN');await this.save(s);if(s.sessionKind==='LIVE'){await this.state.storage.put('live_copy_v23_stage15_live_arm',{startedAt:s.startedAt});this.liveArmAt=s.startedAt;}else{await this.state.storage.put('live_copy_v23_stage15_live_arm',null);this.liveArmAt=null;}const pendingOverviewBaseline=await this.state.storage.get<{accountValue:number;at:number;source?:string}>('live_copy_v23_overview_pending_baseline');
      if(pendingOverviewBaseline){
        await this.state.storage.put('live_copy_v23_overview_baseline',{
          startedAt:s.startedAt,accountValue:pendingOverviewBaseline.accountValue,source:pendingOverviewBaseline.source,at:pendingOverviewBaseline.at
        });
        await this.state.storage.put('live_copy_v23_overview_pending_baseline',null);
      }
      this.liveOverviewCache=null;
      await this.state.storage.setAlarm(Date.now()+1000);return json({ok:true,mode:s.mode,trading_enabled:this.liveAuthorized(s)});}
    if(path==='/sync'){
      const maker=await this.makerPending();if(maker)return json({ok:true,deferred:true,reason:'MAKER_PENDING',retry_after:Math.max(maker.nextAt,rateDeadline()),processed:0,ignored:0});
      if(s.mode==='RUNNING'&&((s.sessionKind==='LIVE'&&!this.liveAuthorized(s))||(s.sessionKind!=='LIVE'&&this.liveEnabled()))){await this.halt('LIVE_SESSION_NOT_AUTHORIZED_OR_CONFIGURATION_CHANGED');return json({ok:false,error:'LIVE_SESSION_NOT_AUTHORIZED_OR_CONFIGURATION_CHANGED',stopped:true},409);}
      if(s.mode!=='RUNNING')return json({ok:false,error:'STOPPED'},409);
      if(!this.env.DB){await this.halt('DB_BINDING_MISSING');return json({ok:false,error:'DB_BINDING_MISSING',stopped:true},503);}
      const rateRetryAfter=Math.max(rateDeadline(),await this.state.storage.get<number>(this.RATE_KEY)||0,await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY)||0);
      if(Date.now()<rateRetryAfter)return json({ok:true,deferred:true,reason:'HYPERLIQUID_HTTP_429',retry_after:rateRetryAfter,processed:0,ignored:0});
      type Cursor={session:string;rowid:number};
      let cursor=await this.state.storage.get<Cursor>('live_copy_v23_d1_cursor');
      // The first sync is intentionally anchored to the most recent row.
      // Never retroactively trade fills from before LIVE START.
      if(!cursor){
        const last=await this.env.DB.prepare('SELECT session_id AS session, rowid FROM mc_watch_events ORDER BY rowid DESC LIMIT 1').bind().first<Cursor>();
        cursor={session:last?.session||'',rowid:last?.rowid||0};
        await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
        return json({ok:true,bootstrapped:true,session:cursor.session,rowid:cursor.rowid,processed:0,trading_enabled:this.liveEnabled()});
      }
      cursor=await this.applyLatestSourceResume(cursor);
      let recoveryQueue=await this.sourceRecoveries();
      const pendingTasks=Object.keys(recoveryQueue).length?await this.marketCloseTasks():{};
      for(const p of Object.values(recoveryQueue)){
        if(p.recoveryAnchor?.session!==cursor.session||p.sessionStartedAt!==s.startedAt||pendingTasks[p.coin]||Date.now()>=p.createdAt+LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS){
          await this.finishSourceRecovery(p,Date.now()>=p.createdAt+LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS?'SOURCE_RECOVERY_EXPIRED':pendingTasks[p.coin]?'CLOSE_OBLIGATION_PENDING':'SOURCE_SESSION_OR_RESUME_CHANGED');delete recoveryQueue[p.coin];
        }
      }
      await this.reconcileIsolatedCoins();
      const closeRetryAfter=Math.max(rateDeadline(),await this.state.storage.get<number>(this.RATE_KEY)||0,await this.state.storage.get<number>(this.RECONCILE_BACKOFF_KEY)||0);
      if(Date.now()<closeRetryAfter)return json({ok:true,deferred:true,reason:'HYPERLIQUID_HTTP_429',retry_after:closeRetryAfter,processed:0,ignored:0,cursor});
      await this.processMarketCloseTasks(undefined,false,true);
      if(Date.now()<rateDeadline()){
        await this.persistRateBackoff();
        return json({ok:true,deferred:true,reason:'HYPERLIQUID_HTTP_429',retry_after:rateDeadline(),processed:0,ignored:0,cursor});
      }
      // SKIP -> RECORD -> NEXT: never replay an earlier public fill as a delayed order.
      // The next fresh fill must become the new source anchor after isolation clears.
      await this.state.storage.put('live_copy_v23_coin_recovery_queue',{});
      const rows=await this.env.DB.prepare('SELECT rowid,session_id,fill_id,at,coin,action,payload FROM mc_watch_events WHERE rowid>? ORDER BY rowid ASC LIMIT 100').bind(cursor.rowid).all<{rowid:number;session_id:string;fill_id:string;at:number;coin:string;action:string;payload:string}>();
      // Fetch metadata ONLY when source fills are waiting. A dashboard REFRESH
      // is read-only and must never trigger a /meta request or stop LIVE.
      if(!(rows.results||[]).length){await this.processMarketCloseTasks(undefined,true);await this.recoverSourceOnce(cursor);const sourceHealth=await this.checkIdleSource(cursor);return json({ok:true,trading_enabled:this.liveAuthorized(await this.load()),processed:0,ignored:0,cursor,has_more:false,source_health:sourceHealth});}
      const META_RETRY_KEY='live_copy_v23_stage15_meta_retry_after';
      const now=Date.now();
      const metaRetry=await this.state.storage.get<number>(META_RETRY_KEY)||0;
      if(now<metaRetry)return json({ok:true,deferred:true,reason:'METADATA_BACKOFF',retry_after:metaRetry,processed:0,ignored:0,cursor});
      let universe:Array<{name:string;szDecimals:number;maxLeverage?:number}>;
      try{universe=(await sharedMeta(this.state.storage,'TRADING',this.env)).universe;}
      catch(error){
        const detail=String(error);
        const retry=/HTTP_429/.test(detail)?await this.deferRateLimit('META',detail):Date.now()+90_000;
        await this.state.storage.put(META_RETRY_KEY,retry);
        const latest=await this.load();this.audit(latest,'METADATA_RETRY',undefined,detail.slice(0,160));await this.save(latest);
        return json({ok:true,deferred:true,reason:'METADATA_TEMPORARILY_UNAVAILABLE',retry_after:retry,processed:0,ignored:0,cursor});
      }
      const precisions=new Map<string,number>(universe.map(a=>[a.name,a.szDecimals]));
      let processed=0,ignored=0;let failure:any=null;
      const resumeFloor=await this.state.storage.get<number>('live_copy_v23_source_resume_floor')||0;
      for(const row of rows.results||[]){
        if(Date.now()<rateDeadline()){
          await this.persistRateBackoff();
          return json({ok:true,deferred:true,reason:'HYPERLIQUID_HTTP_429',retry_after:rateDeadline(),processed,ignored,cursor,has_more:true});
        }
        // The watcher may publish a checkpoint between our head lookup and this
        // row query. Handle it before freshness filtering; never skip its rebase.
        if(row.action==='SOURCE_FAST_RESUME'&&(!cursor.session||cursor.session===row.session_id)){
          cursor=await this.applyLatestSourceResume(cursor,row);ignored++;
          return json({ok:true,trading_enabled:this.liveAuthorized(await this.load()),processed,ignored,cursor,has_more:true});
        }
        // A delayed D1 insert may have a NEW rowid but an OLD source timestamp.
        // Fresh sessions must never execute a fill that happened before START.
        const sourceAt=Number(row.at)<1e11?Number(row.at)*1000:Number(row.at);
        if(!Number.isFinite(sourceAt)||sourceAt<=resumeFloor||(s.startedAt&&sourceAt<s.startedAt)){
          if(recoveryQueue[row.coin]){await this.finishSourceRecovery(recoveryQueue[row.coin],'SOURCE_EVENT_INVALID_OR_STALE');delete recoveryQueue[row.coin];}
          ignored++;cursor={session:row.session_id,rowid:row.rowid};
          await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
          continue;
        }
        // A changed watcher session must not be spliced into the old target chain.
        if(cursor.session && row.session_id!==cursor.session){failure={error:'WATCHER_SESSION_CHANGED_REQUIRES_REARM',rowid:row.rowid};break;}
        let e:any;try{e=JSON.parse(row.payload);}catch{failure={error:'BAD_SOURCE_PAYLOAD',rowid:row.rowid};break;}
        // D1 includes virtual bookkeeping and recovery events. Only a genuine
        // public Hyperliquid fill can be forwarded to the copy controller.
        // SKIPPED is deliberately NOT excluded: it may mean the *virtual*
        // simulation lacked margin, even though the whale fill is genuine.
        const nonFillActions=new Set(['GAP_CLOSE','RESYNC_CLOSE','RESYNC_REVERSAL','SOURCE_FAST_RESUME']);
        if(!row.fill_id || typeof row.fill_id!=='string' || !row.session_id) {failure={error:'INVALID_D1_FILL_ID',rowid:row.rowid};break;}
        if(nonFillActions.has(row.action)||e?.source!=='HYPERLIQUID_PUBLIC_FILL'||e?.recovered_from_verified_skipped_fill===true){
          if(recoveryQueue[row.coin]){await this.finishSourceRecovery(recoveryQueue[row.coin],'FALLBACK_SOURCE_CHAIN_UNVERIFIED');delete recoveryQueue[row.coin];}
          ignored++;cursor={session:row.session_id,rowid:row.rowid};
          await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
          continue;
        }
        if(!Number.isFinite(Number(e.target_before))||!Number.isFinite(Number(e.target_after))||!Number.isFinite(Number(e.price))){
          failure={error:'INVALID_SOURCE_FILL',rowid:row.rowid};break;
        }
        const recovery=recoveryQueue[row.coin];
        if(recovery){
          if(`${row.coin}:${row.fill_id}`===recovery.signalId&&(await this.load()).seen[recovery.signalId]){
            ignored++;cursor={session:row.session_id,rowid:row.rowid};await this.state.storage.put('live_copy_v23_d1_cursor',cursor);continue;
          }
          if(this.holdRecoveryRow(recovery,row,e,sourceAt,resumeFloor)){
            // Store only the observed row boundary; immutable original D1 anchor
            // remains available for full independent continuity verification.
            const q=await this.sourceRecoveries();
            if(q[row.coin]?.intentId!==recovery.intentId)throw Error('SOURCE_RECOVERY_QUEUE_CHANGED');
            q[row.coin].recoveryAnchor!.heldThrough=Math.max(q[row.coin].recoveryAnchor!.heldThrough||0,row.rowid);
            await this.state.storage.put(SOURCE_RECOVERY_KEY,q);recoveryQueue=q;
            const snap=await this.load();snap.seen[`${row.coin}:${row.fill_id}`]=Date.now();await this.save(snap);
            processed++;cursor={session:row.session_id,rowid:row.rowid};await this.state.storage.put('live_copy_v23_d1_cursor',cursor);continue;
          }
          const before=Number(e.target_before),after=Number(e.target_after);
          const changed=Math.sign(before)!==Math.sign(recovery.sourceTarget)||Math.sign(after)!==Math.sign(recovery.sourceTarget)||Math.abs(after)<Math.abs(before)-1e-10;
          await this.finishSourceRecovery(recovery,Date.now()>=recovery.createdAt+LIVE_COPY_MAKER_FALLBACK_MAX_AGE_MS?'SOURCE_RECOVERY_EXPIRED':changed?'FALLBACK_SOURCE_REDUCTION_OR_REVERSAL':'FALLBACK_SOURCE_EVENT_INVALID_OR_STALE');
          delete recoveryQueue[row.coin];
        }
        const decimals=precisions.get(row.coin);
        if(decimals===undefined){
          // No safe order can be sized. Preserve an owned close obligation, if any.
          if(Date.now()-sourceAt<=120000&&sourceAt-Date.now()<=30000)
            await this.rememberMarketClose(row.coin,Number(e.target_after),Number(e.price),Number(row.at),row.fill_id);
          const snap=await this.load();
          if(snap.coins[row.coin])snap.coins[row.coin].needsSourceRebase=true;
          snap.seen[`${row.coin}:${row.fill_id}`]=Date.now();
          this.audit(snap,'COIN_SIGNAL_SKIPPED_METADATA',row.coin,`UNKNOWN_ASSET_PRECISION; rowid=${row.rowid}; no replay`);await this.save(snap);
          ignored++;cursor={session:row.session_id,rowid:row.rowid};await this.state.storage.put('live_copy_v23_d1_cursor',cursor);continue;
        }
        const isolated=await this.state.storage.get<Record<string,{intentId:string}>>('live_copy_v23_pending_exchange')||{};
        if(isolated[row.coin]){
          // Recovery ran once at the beginning of this tick. No extra API burst.
          const refreshedPending=await this.state.storage.get<Record<string,unknown>>('live_copy_v23_pending_exchange')||{};
          if(!refreshedPending[row.coin]){
            // Reprocess THIS source row in this sync tick, not 15+ min later.
            // It will still pass /event's ordinary freshness and ownership checks.
          } else {
          // Record and discard this fill, do not queue it for later execution.
          // A genuinely unknown exchange write is tracked separately in the
          // immutable ledger; its pending marker must not be cleared blindly.
          if(Number.isFinite(sourceAt)&&Date.now()-sourceAt<=120000&&sourceAt-Date.now()<=30000){
            await this.rememberMarketClose(row.coin,Number(e.target_after),Number(e.price),Number(row.at),row.fill_id);
          }
          const snap=await this.load();
          const signalId=`${row.coin}:${row.fill_id}`;
          if(!snap.seen[signalId]){snap.seen[signalId]=Date.now();
            this.audit(snap,'COIN_SIGNAL_SKIPPED_PENDING_EXCHANGE',row.coin,`rowid=${row.rowid}; recorded; not replayed`);}
          await this.save(snap);
          ignored++;cursor={session:row.session_id,rowid:row.rowid};
          await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
          continue;
          }
        }
        const event={coin:row.coin,fill_id:row.fill_id,whale_before_qty:e.target_before,whale_target_qty:e.target_after,price:e.price,sz_decimals:decimals,time:row.at};
        const response=await this.fetchCore(new Request('https://live-copy.internal/event',{method:'POST',headers:{authorization:`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`,'content-type':'application/json'},body:JSON.stringify(event)}));
        const result:any=await response.json();
        if(!response.ok){
          if(result.error==='COIN_LEVERAGE_METADATA_UNAVAILABLE'){
            const detail=String(result.detail||'');
            if(/HTTP_429/.test(detail)||Date.now()<rateDeadline()){
              const retry=await this.deferRateLimit(row.coin,detail);
              return json({ok:true,deferred:true,reason:'HYPERLIQUID_HTTP_429',retry_after:retry,processed,ignored,cursor,pending_rowid:row.rowid,has_more:true});
            }
            // These are pre-reservation entry errors. Never guess leverage or send a delayed OPEN.
            if(await this.cancelBadSignal(row.coin,row.fill_id,'COIN_LEVERAGE_METADATA_UNAVAILABLE:'+detail)){
              const latest=await this.load();this.audit(latest,'COIN_SIGNAL_SKIPPED_METADATA',row.coin,`rowid=${row.rowid}; next fresh signal; ${detail}`);await this.save(latest);
              ignored++;cursor={session:row.session_id,rowid:row.rowid};await this.state.storage.put('live_copy_v23_d1_cursor',cursor);continue;
            }
          }
          if(result.error==='READ_RATE_LIMIT_RETRY'){
            // Do not acknowledge the failing fill. It is retried from this same D1 row.
            return json({ok:true,deferred:true,reason:'HYPERLIQUID_HTTP_429',retry_after:result.retry_after,
              processed,ignored,cursor,pending_rowid:row.rowid,has_more:true});
          }
          // Source-signal rejection is local to one coin, not a reason to stop LIVE.
          // Order-submission/settlement errors still use the original halt path.
          const cancelable=new Set(['STALE_OR_FUTURE_WHALE_FILL','OUT_OF_ORDER_EVENT',
            'TARGET_CHAIN_GAP','INVALID_SCALE','STALE_SOURCE_PRICE']);
          if(cancelable.has(result.error)){
            if(await this.cancelBadSignal(row.coin,row.fill_id,result.error==='STALE_SOURCE_PRICE'?String(result.detail||result.error).slice(0,220):result.error)){
              ignored++;cursor={session:row.session_id,rowid:row.rowid};
              await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
              continue;
            }
            // An unresolved exchange intent cannot be erased as a source signal.
          }
          if(result.error==='MANUALLY_CLOSED_COIN_REQUIRES_REARM'||
             result.error==='MANUAL_CLOSE_SUSPENSION_REQUIRES_REARM'){
            ignored++;cursor={session:row.session_id,rowid:row.rowid};
            await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
            continue;
          }
          if(result.error==='EXCHANGE_RECONCILIATION_REQUIRED' && result.intentId){
            await this.isolateExchangeCoin(row.coin,result.intentId,result.outcome||'UNKNOWN');
            ignored++;cursor={session:row.session_id,rowid:row.rowid};
            await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
            continue;
          }
          failure={error:'EVENT_REJECTED',rowid:row.rowid,coin:row.coin,detail:result};break;
        }
        if(result.ignored)ignored++;else processed++;
        cursor={session:row.session_id,rowid:row.rowid};
        // Commit after each processed event to avoid skipping events on crash.
        await this.state.storage.put('live_copy_v23_d1_cursor',cursor);
        if(result.maker_pending)return json({ok:true,processed,ignored,cursor,has_more:true,maker_pending:true});
        if(result.source_recovery_parked)recoveryQueue=await this.sourceRecoveries();
      }
      if(failure)await this.halt('SYNC_FAILED:'+String(failure.error));
      else {await this.processMarketCloseTasks(undefined,(rows.results||[]).length<100);await this.recoverSourceOnce(cursor);}
      return json({ok:!failure,trading_enabled:this.liveAuthorized(await this.load()),processed,ignored,cursor,failure,has_more:(rows.results||[]).length===100},failure?409:200);
    }
    if(path==='/reconcile'){
      try{const account=await readLiveAccount(this.env,this.state.storage);const report=reconcileCopyLedger(await this.ledger(),account.positions,account.assetMeta);this.audit(s,report.safeToTrade?'RECONCILE_OK':'RECONCILE_BLOCKED');await this.save(s);return json({ok:true,read_only:true,...report});}
      catch(e){return json({ok:false,error:'ACCOUNT_READ_FAILED',detail:String(e)},503);}
    }
    if(path==='/account'){
      try { const account=await readLiveAccount(this.env,this.state.storage);return json({ok:true,account}); }
      catch(e){return json({ok:false,error:'ACCOUNT_READ_FAILED',detail:String(e)},503);}
    }
    if(path==='/close'||path==='/close-all'){
      if(await this.makerPending())return json({ok:false,error:'MAKER_PENDING_CANCEL_BEFORE_MANUAL_CLOSE'},409);
      // Close commands are independent of auto-sync, but require STOP persisted first.
      // This explicit second flag prevents accidental live writes on deployment.
      if(s.mode!=='STOPPED')return json({ok:false,error:'STOP_REQUIRED_BEFORE_MANUAL_CLOSE'},409);
      if(this.env.LIVE_COPY_TRADING_ENABLED!=='true'||(this.env as any).LIVE_COPY_MANUAL_CLOSE_ENABLED!=='true')
        return json({ok:false,error:'LIVE_MANUAL_CLOSE_DISABLED',positions_untouched:true},409);
      if(body.confirm!=='CLOSE_REAL_HYPERLIQUID_POSITION')return json({ok:false,error:'EXPLICIT_CONFIRMATION_REQUIRED'},400);
      const commandId=body.command_id;
      if(typeof commandId!=='string'||!/^[-A-Za-z0-9_:]{8,150}$/.test(commandId))return json({ok:false,error:'INVALID_COMMAND_ID'},400);
      const store={load:()=>this.ledger(),save:(v:LiveLedger)=>this.state.storage.put('live_copy_v23_ledger',v)};
      const exchange:CloseAdapter={
        positions:async()=>[],
        execute:async(i)=>{
          const r=await executeLiveIoc(this.env,i);
          return {status:r.status,executed:r.executed,filledQty:r.filledQty,requestedQty:r.requestedQty,oid:r.oid};
        }
      };
      // Fetch fresh mark prices from exchange; entry price is NOT a current reference.
      exchange.positions=async()=>{
        const a=await readLiveAccount(this.env,this.state.storage);
        const r=await this.guardedHLFetch('https://api.hyperliquid.xyz/info',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'allMids'})});
        if(!r.ok)throw Error('MID_PRICES_UNAVAILABLE');
        const mids=await r.json() as Record<string,string>;
        return a.positions.map((p:any)=>{
          const m=a.assetMeta.find((x:any)=>x.coin===p.coin);
          return {coin:p.coin,qty:p.qty,szDecimals:m?.szDecimals??-1,markPrice:Number(mids[p.coin])};
        });
      };
      try{
        const result=path==='/close'
          ? await closeOwnedPosition({coin:body.coin,commandId,store,exchange})
          : await closeAllOwned({commandId,store,exchange});
        this.audit(s,'MANUAL_CLOSE_COMMAND',body.coin,JSON.stringify(result).slice(0,240));await this.save(s);
        return json({ok:true,result,live_write_attempted:true});
      }catch(e){return json({ok:false,error:'MANUAL_CLOSE_FAILED',detail:String(e)},409);}
    }
    if(path!=='/event')return json({ok:false,error:'NOT_FOUND'},404);
    if(await this.makerPending())return json({ok:false,error:'MAKER_PENDING'},409);
    if(s.mode!=='RUNNING')return json({ok:false,error:'STOPPED'},409);
    const {coin,fill_id,whale_target_qty,whale_before_qty,price,sz_decimals,time}=body;
    if(typeof coin!=='string'||!/^[A-Za-z0-9]{2,20}$/.test(coin)||typeof fill_id!=='string'||!fill_id||fill_id.length>180||!finite(whale_target_qty)||!finite(whale_before_qty)||!finite(price)||price<=0||!Number.isInteger(sz_decimals)||sz_decimals<0||sz_decimals>8||!finite(time)||time<=0)return json({ok:false,error:'INVALID_EVENT'},400);
    if(s.sessionKind==='LIVE'&&!this.liveAuthorized(s)){await this.halt('LIVE_EVENT_NOT_AUTHORIZED');return json({ok:false,error:'LIVE_EVENT_NOT_AUTHORIZED',stopped:true},409);}
    if(s.sessionKind!=='LIVE'&&this.liveEnabled()){await this.halt('DRY_RUN_CONFIG_CHANGED');return json({ok:false,error:'DRY_RUN_CONFIG_CHANGED',stopped:true},409);}
    if(this.liveAuthorized(s)&&Date.now()<rateDeadline())return json({ok:false,error:'READ_RATE_LIMIT_RETRY',retry_after:rateDeadline(),detail:'LOCAL_BACKOFF'},503);
    const normalizedEventMs=time<1e11?time*1000:time;
    if(s.startedAt!==null&&normalizedEventMs<s.startedAt)return json({ok:true,ignored:true,reason:'BEFORE_SESSION_START',exchange_order_sent:false});
    if(this.liveAuthorized(s)){
      const eventMs=normalizedEventMs;
      if(Date.now()-eventMs>120000||eventMs-Date.now()>30000)
        return json({ok:false,error:'STALE_OR_FUTURE_WHALE_FILL',eventMs},409);
    }
    if((await this.sourceRecoveries())[coin])return json({ok:false,error:'WAIT_SOURCE_SYNC_USE_NORMAL_D1_SYNC'},409);
    const pendingExchange=await this.state.storage.get<Record<string,{intentId:string}>>('live_copy_v23_pending_exchange')||{};
    if(pendingExchange[coin])return json({ok:true,isolated:true,ignored:true,reason:'COIN_PENDING_EXCHANGE_RECONCILIATION',exchange_order_sent:false});
    const id=`${coin}:${fill_id}`;
    if(s.seen[id])return json({ok:true,duplicate:true,exchange_order_sent:false});
    if(this.liveAuthorized(s) && await this.rememberMarketClose(coin,whale_target_qty,price,time,fill_id)){
      const latest=await this.load();latest.seen[id]=Date.now();await this.save(latest);
      await this.processMarketCloseTasks(coin);
      return json({ok:true,reason:'MARKET_CLOSE_MANAGED',market_close_queued:true});
    }
    // A previously manually-closed coin must not halt the global sync.
    // If a new source entry arrives and OUR exchange position is confirmed flat,
    // clear only its manual-close suspension and start a fresh copy episode.
    const manualLedger=await this.ledger();
    if(manualLedger.suspendedCoins[coin]){
      const hasUnresolved=Object.values(manualLedger.intents).some(i=>i.coin===coin&&
        ['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
      const isNewIncrease=Math.abs(whale_target_qty)>Math.abs(whale_before_qty)+1e-10 &&
        (Math.abs(whale_before_qty)<1e-10||Math.sign(whale_before_qty)===Math.sign(whale_target_qty));
      const isReversal=whale_before_qty*whale_target_qty<0;
      if(!hasUnresolved && (isNewIncrease||isReversal) && Math.abs(manualLedger.confirmedByCoin[coin]||0)<1e-9){
        let actualQty:number;
        try{
          const live=await readLiveAccount(this.env,this.state.storage);
          actualQty=live.positions.find(p=>p.coin===coin)?.qty||0;
        }catch(err){
          const detail=String(err);
          if(/(?:HTTP_429|429)/.test(detail)){
            const retryAfter=await this.deferRateLimit(coin,detail);
            return json({ok:false,error:'READ_RATE_LIMIT_RETRY',retry_after:retryAfter,detail},503);
          }
          // Leave this D1 fill unacknowledged until account state can be checked.
          return json({ok:false,error:'READ_RATE_LIMIT_RETRY',retry_after:Date.now()+5000,detail},503);
        }
        if(Math.abs(actualQty)<1e-9){
          delete manualLedger.suspendedCoins[coin];
          await this.state.storage.put('live_copy_v23_ledger',manualLedger);
          delete s.coins[coin];
          this.audit(s,'MANUAL_CLOSE_FLAT_REARMED',coin,'new source entry; exchange flat');
          await this.save(s);
        }
      }
      if(manualLedger.suspendedCoins[coin]){
        s.seen[id]=Date.now();
        this.audit(s,'MANUAL_CLOSE_COIN_SKIPPED',coin,'awaiting confirmed flat/new entry');
        await this.save(s);
        return json({ok:true,ignored:true,reason:'MANUAL_CLOSE_COIN_NOT_REARMED',exchange_order_sent:false});
      }
    }
    const old=s.coins[coin];
    // Upgrade sessions suspended by the previous source-cancel patch: a
    // confirmed, active position is still trackable unless the ledger itself
    // has a suspension or unresolved exchange intent.
    if(old?.suspended){
      const l=await this.ledger();
      const unresolved=Object.values(l.intents).some(i=>i.coin===coin&&
        ['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
      if(!l.suspendedCoins[coin]&&!unresolved&&Math.abs(l.confirmedByCoin[coin]||0)>1e-9){
        old.suspended=false;
        old.needsSourceRebase=true;
        this.audit(s,'PREVIOUS_SIGNAL_SUSPENSION_RECOVERED',coin);
      }
    }
    // When one bad source fill was cancelled, the next FRESH fill resumes the
    // existing real position. Rebase the source target instead of suspending
    // the coin or executing the delayed backlog as an accumulated catch-up.
    if(old?.needsSourceRebase){
      const liveLedger=await this.ledger();
      const unresolved=Object.values(liveLedger.intents).some(i=>i.coin===coin&&
        ['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status));
      if(unresolved)return json({ok:false,error:'EXCHANGE_RECONCILIATION_REQUIRED'},409);
      const actual=liveLedger.confirmedByCoin[coin]||0;
      if(Math.abs(actual)>1e-9){
        // Keep the ORIGINAL entry scaling for exchange-owned positions.
        // Replacing scale with |actual|/|source_before| silently discards every
        // missed PARTIAL_CLOSE and ADD while a coin was isolated. The upcoming
        // fresh fill is planned against the CURRENT source target instead.
        // Opposite-side source changes are handled as a close/reversal below.
        old.anchorTargetQty=whale_before_qty;
        if(old.fastResumeNeedsAnchor&&Math.abs(whale_before_qty)>1e-10&&Math.sign(actual)===Math.sign(whale_before_qty)){
          old.scale=Math.abs(actual/whale_before_qty);
          this.audit(s,'FAST_RESUME_FRESH_ANCHOR',coin,`owned=${actual}; source_before=${whale_before_qty}; scale=${old.scale}`);
        }
        this.audit(s,'COIN_TARGET_CATCHUP',coin,
          `confirmed_qty=${actual}; preserved_scale=${old.scale}; source_before=${whale_before_qty}`);
      }else if(Math.abs(whale_before_qty)>1e-10&&!old.reversalAccumulating&&
        (whale_before_qty*whale_target_qty<0||Math.abs(whale_target_qty)>Math.abs(whale_before_qty)+1e-10)){
        // No open exchange position: a fresh ADD may act as a new entry.
        // Base entry is $2 margin multiplied by this coin's selected leverage.
        let entryLeverage;
        try{entryLeverage=await resolveCoinLeverage(coin,this.state.storage,this.env);}
        catch(e){return json({ok:false,error:'COIN_LEVERAGE_METADATA_UNAVAILABLE',detail:String(e)},503);}
        old.scale=liveCopyInitialEntryQty(price,sz_decimals,entryLeverage.selectedLeverage)
          /Math.abs(whale_target_qty||whale_before_qty);
        old.anchorTargetQty=whale_before_qty;
      }
      old.confirmedOwnQty=actual;
      old.lastWhaleTarget=whale_before_qty;
      old.lastEventAt=time;
      old.needsSourceRebase=false;old.fastResumeNeedsAnchor=false;
      this.audit(s,'COIN_SOURCE_REBASED',coin,`confirmed_qty=${actual}; source_before=${whale_before_qty}`);
    }
    if(old&&time<old.lastEventAt)return json({ok:false,error:'OUT_OF_ORDER_EVENT'},409);
    if(old&&Math.abs(whale_before_qty-old.lastWhaleTarget)>1e-7)return json({ok:false,error:'TARGET_CHAIN_GAP'},409);
    if(old?.suspended)return json({ok:true,ignored:true,reason:'COIN_SUSPENDED',exchange_order_sent:false});
    // Stage18 entry correction: start a new copy on an inherited ADD or
    // a genuine whale REVERSAL. Existing inherited reductions remain ignored.
    const whaleReversal=whale_before_qty*whale_target_qty<0;
    // An opposite live position must be closed and then reopened in the new
    // direction even when the source's actual sign-crossing fill was skipped.
    const ownedDirectionReversal=!!old && Math.abs(old.confirmedOwnQty)>1e-9 &&
      Math.abs(whale_target_qty)>1e-10 &&
      Math.sign(old.confirmedOwnQty)!==Math.sign(whale_target_qty);
    if(this.liveAuthorized(s)&&ownedDirectionReversal){
      this.audit(s,'MARKET_CLOSE_REQUIRES_REVIEW',coin,'Unable to establish durable owned close task');await this.save(s);
      return json({ok:true,ignored:true,reason:'MARKET_CLOSE_REQUIRES_REVIEW',exchange_order_sent:false});
    }
    const inheritedAdd=Math.abs(whale_before_qty)>1e-10 &&
      Math.sign(whale_before_qty)===Math.sign(whale_target_qty) &&
      Math.abs(whale_target_qty)>Math.abs(whale_before_qty)+1e-10;
    if(!old && Math.abs(whale_before_qty)>1e-10 && !inheritedAdd && !whaleReversal){
      s.seen[id]=Date.now();this.audit(s,'SKIP_INHERITED',coin);await this.save(s);
      return json({ok:true,ignored:true,reason:'INHERITED_REDUCTION_OR_CLOSE',exchange_order_sent:false});
    }
    if(!old && Math.abs(whale_target_qty)<1e-10){
      s.seen[id]=Date.now();this.audit(s,'SKIP_INHERITED',coin);await this.save(s);
      return json({ok:true,ignored:true,reason:'WAIT_NEW_NONZERO_TARGET',exchange_order_sent:false});
    }
    if(!old && inheritedAdd)this.audit(s,'INHERITED_ADD_ENTRY',coin);
    if(!old && whaleReversal)this.audit(s,'INHERITED_REVERSAL_ENTRY',coin);
    // A new episode after a confirmed flat target gets a fresh scaling anchor.
    // Refuse to rearm when the previous position is still open or unresolved.
    const newEpisode=!!old&&((Math.abs(old.lastWhaleTarget)<1e-10&&Math.abs(whale_target_qty)>1e-10)||
      (whaleReversal&&Math.abs(old.confirmedOwnQty)<1e-9));
    if(newEpisode){
      const prior=await this.ledger();
      if(prior.suspendedCoins[coin])return json({ok:false,error:'MANUAL_CLOSE_SUSPENSION_REQUIRES_REARM'},409);
      if(Math.abs(prior.confirmedByCoin[coin]||0)>1e-9 || Object.values(prior.intents).some(i=>i.coin===coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status)))
        return json({ok:false,error:'PRIOR_EPISODE_NOT_CLOSED'},409);
    }
    const sourceReduction = Math.abs(whale_before_qty)>1e-10 &&
      (Math.abs(whale_target_qty)<1e-10 ||
        (Math.sign(whale_before_qty)===Math.sign(whale_target_qty) &&
         Math.abs(whale_target_qty)<Math.abs(whale_before_qty)-1e-10));
    const freshEntry=(!old||newEpisode||Math.abs(old.confirmedOwnQty)<1e-10)&&!sourceReduction&&Math.abs(whale_target_qty)>1e-10;
    let initialQty=0;
    if(freshEntry){
      let entryLeverage;
      try{entryLeverage=await resolveCoinLeverage(coin,this.state.storage,this.env);}
      catch(e){return json({ok:false,error:'COIN_LEVERAGE_METADATA_UNAVAILABLE',detail:String(e)},503);}
      try{initialQty=liveCopyInitialEntryQty(price,sz_decimals,entryLeverage.selectedLeverage);}
      catch(e){return json({ok:false,error:'INVALID_SCALE',detail:String(e)},409);}
    }
    const scale=freshEntry?initialQty/Math.abs(whale_target_qty):
      liveCopyReductionScale(old!.scale,old!.confirmedOwnQty,whale_before_qty,whale_target_qty);
    if(!Number.isFinite(scale)||scale<=0)return json({ok:false,error:'INVALID_SCALE'},400);
    const record:Coin=(old&&!newEpisode)?{...old,scale,lastWhaleTarget:whale_target_qty,lastPrice:price,lastEventAt:time,lastFillId:fill_id}:{coin,anchorTargetQty:whale_target_qty,scale,confirmedOwnQty:0,pendingIntentId:null,suspended:false,lastFillId:fill_id,lastWhaleTarget:whale_target_qty,lastPrice:price,lastEventAt:time,episode:(old?.episode||0)+1};
    const ledger=await this.ledger();
    if(ledger.suspendedCoins[coin])return json({ok:false,error:'MANUALLY_CLOSED_COIN_REQUIRES_REARM'},409);
    if(old&&sourceReduction&&scale<old.scale){
      this.audit(s,'SOURCE_REDUCTION_PROPORTIONAL_REBASE',coin,`source_before=${whale_before_qty}; source_after=${whale_target_qty}; own=${old.confirmedOwnQty}; old_scale=${old.scale}; new_scale=${scale}; desired=${whale_target_qty*scale}`);
    }
    if(!this.liveAuthorized(s)){
      const proposal=planCopyAction({state:record,whaleTargetQty:whale_target_qty,price,szDecimals:sz_decimals,nearFlatFullClose:false});
      s.coins[coin]=record;s.seen[id]=Date.now();this.audit(s,'DRY_RUN_PROPOSAL',coin,`${proposal.kind}:${proposal.reason}`);
      if(Object.keys(s.seen).length>=25000){s.mode='STOPPED';this.audit(s,'DEDUP_CAP_STOP');}
      await this.save(s);
      return json({ok:true,mode:s.mode,proposal,exchange_order_sent:false,trading_enabled:false});
    }
    // Most incoming fills only move a few cents in copied notional. Decide
    // whether an order is executable BEFORE asking Hyperliquid for any live data.
    // This preserves the original accumulator and avoids API bursts per micro-fill.
    const preview=planCopyAction({state:record,whaleTargetQty:whale_target_qty,price,szDecimals:sz_decimals,nearFlatFullClose:false});
    // A source-side reduction can expose an older positive accumulator gap.
    // Do not send an ADD/OPEN for that gap while the trader is reducing exposure.
    // Only an actual new source increase is allowed to trigger new exposure.
    if(sourceReduction && (preview.kind==='ADD'||preview.kind==='OPEN'||
        (preview.kind==='PARTIAL_CLOSE'&&!preview.reduceOnly))){
      s.coins[coin]=record;s.seen[id]=Date.now();
      this.audit(s,'SOURCE_REDUCTION_ADD_BLOCKED',coin,
        `fill=${fill_id}; source_before=${whale_before_qty}; source_after=${whale_target_qty}; planned=${preview.kind}; desired=${preview.desiredOwnQty}; own=${record.confirmedOwnQty}; next_signal_allowed`);
      await this.save(s);
      return json({ok:true,ignored:true,reason:'SOURCE_REDUCTION_ADD_BLOCKED',
        proposal:preview,exchange_order_sent:false,trading_enabled:true});
    }
    const capOwn=ledger.confirmedByCoin[coin]||0;
    if(!sourceReduction&&!whaleReversal&&!freshEntry&&preview.kind==='ADD'&&
       Math.sign(capOwn)===Math.sign(whale_target_qty)&&Math.abs(capOwn-record.confirmedOwnQty)<1e-9&&
       !record.pendingIntentId&&!Object.values(ledger.intents).some(i=>i.coin===coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status))&&
       liveCopyCapNoRoom(capOwn,price,sz_decimals)){
      if(!record.capLocked)this.audit(s,'CAP_LOCK',coin,`own=${capOwn}; source_price=${price}; cap=${LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD}; no REST precheck`);
      record.capLocked=true;s.coins[coin]=record;s.seen[id]=Date.now();await this.save(s);
      return json({ok:true,ignored:true,reason:'COIN_NOTIONAL_CAP_REMAINDER_BELOW_MINIMUM',exchange_order_sent:false,trading_enabled:true});
    }
    if(record.capLocked&&(sourceReduction||whaleReversal||!liveCopyCapNoRoom(capOwn,price,sz_decimals))){
      record.capLocked=false;this.audit(s,'CAP_LOCK_RELEASED',coin,'reduction or potentially executable room; normal guards retained');
    }
    if(preview.kind==='NONE'&&!freshEntry){
      s.coins[coin]=record;s.seen[id]=Date.now();
      this.audit(s,'LIVE_ACCUMULATING',coin,`${preview.reason}; own=${record.confirmedOwnQty}; desired=${preview.desiredOwnQty}; pending_notional=${preview.pendingNotional}`);await this.save(s);
      return json({ok:true,proposal:preview,exchange_order_sent:false,trading_enabled:true});
    }
    // Preserve the original fresh account ownership and mark-price checks
    // whenever there really IS an exchange order to submit.
    let account:Awaited<ReturnType<typeof readLiveAccount>>;
    let markPrice:number;
    try{
      account=await readLiveAccount(this.env,this.state.storage);
      const mids=await this.markMids();
      markPrice=Number(mids[coin]);
      if(!Number.isFinite(markPrice)||markPrice<=0||Math.abs(markPrice-price)/markPrice>0.005)throw Error(`STALE_SOURCE_PRICE; source=${price}; mark=${markPrice}; diff_pct=${markPrice>0?100*Math.abs(markPrice-price)/markPrice:'INVALID'}`);
      assertPositionOwned(ledger,coin,account.positions.find(p=>p.coin===coin)?.qty||0,sz_decimals);
    }catch(e){
      const detail=String(e);
      if(/(?:HTTP_429|429)/.test(detail)){
        const retryAfter=await this.deferRateLimit(coin,detail);
        return json({ok:false,error:'READ_RATE_LIMIT_RETRY',retry_after:retryAfter,detail},503);
      }
      if(detail.includes('STALE_SOURCE_PRICE'))
        return json({ok:false,error:'STALE_SOURCE_PRICE',detail},409);
      await this.halt('PRE_TRADE_CHECK_FAILED:'+detail.slice(0,120),coin);
      return json({ok:false,error:'PRE_TRADE_CHECK_FAILED',detail},409);
    }
    if(Object.values(ledger.intents).some(i=>i.coin===coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status))){
      const pendingIntent=Object.values(ledger.intents).find(i=>i.coin===coin&&['PREPARED','SUBMITTING','UNKNOWN','PARTIAL'].includes(i.status))!;
      await this.isolateExchangeCoin(coin,pendingIntent.id,pendingIntent.status);
      return json({ok:true,isolated:true,ignored:true,reason:'UNRESOLVED_COIN_INTENT',exchange_order_sent:false});
    }
    if(!preview.reduceOnly){
      const asset=account.assetMeta.find(a=>a.coin===coin);
      if(!asset||!Number.isFinite(Number(asset.maxLeverage))||Number(asset.maxLeverage)<1)
        return json({ok:false,error:'COIN_LEVERAGE_METADATA_UNAVAILABLE',detail:'COIN_MAX_LEVERAGE_UNAVAILABLE:'+coin},503);
    }
    if(freshEntry){
      try{
        const asset=account.assetMeta.find(a=>a.coin===coin);
        if(!asset||asset.szDecimals!==sz_decimals)throw Error('ENTRY_ASSET_PRECISION_MISMATCH');
        if((account.positions.find(p=>p.coin===coin)?.qty||0)!==0||(ledger.confirmedByCoin[coin]||0)!==0)throw Error('ENTRY_POSITION_NOT_FLAT');
        const leverage=Math.min(LIVE_COPY_PREFERRED_LEVERAGE,Number(asset.maxLeverage));
        const requested=liveCopyInitialEntryQty(markPrice,sz_decimals,leverage);
        const margin=await this.affordableIncrease(account,requested,markPrice,sz_decimals,leverage,coin,whale_target_qty>0?'BUY':'SELL');
        const qty=margin.qty;
        if(!qty)throw Error(`INSUFFICIENT_FREE_MARGIN required=${margin.required}; available=${margin.available}; minimum=${LIVE_COPY_MIN_ORDER_NOTIONAL_USD}; ${margin.diagnostic}`);
        record.scale=qty/Math.abs(whale_target_qty);
        if(qty<requested)this.audit(s,'OPEN_MARGIN_CLIPPED',coin,`requested=${requested}; affordable=${qty}; available=${margin.available}; ${margin.diagnostic}`);
        this.audit(s,'OPEN_SIZING',coin,`leverage=${leverage}; qty=${qty}; notional=${qty*markPrice}; required_margin=${margin.required}; available_margin=${margin.available}; minimum=${LIVE_COPY_MIN_ORDER_NOTIONAL_USD}`);
      }catch(e){
        const detail=String(e);
        if(/(?:HTTP_429|429)/.test(detail)){
          const retryAfter=await this.deferRateLimit(coin,detail);
          return json({ok:false,error:'READ_RATE_LIMIT_RETRY',retry_after:retryAfter,detail},503);
        }
        s.coins[coin]=record;s.seen[id]=Date.now();this.audit(s,'NEW_ENTRY_REJECTED',coin,detail);await this.save(s);
        return json({ok:true,ignored:true,reason:detail,exchange_order_sent:false});
      }
    }
    const intentId=`AUTO:${coin}:${fill_id}`;
    let planned;
    try{planned=planAndReserve({state:record,ledger,whaleTargetQty:whale_target_qty,price:markPrice,szDecimals:sz_decimals,nearFlatFullClose:false,sourceFillId:fill_id,intentId,now:Date.now()});}
    catch(e){await this.halt('INTENT_PLANNING_FAILED:'+String(e).slice(0,120),coin);return json({ok:false,error:'INTENT_PLANNING_FAILED',detail:String(e)},409);}
    if(!planned.intent){s.coins[coin]=record;s.seen[id]=Date.now();this.audit(s,'LIVE_ACCUMULATING',coin,planned.proposal.reason);await this.save(s);return json({ok:true,proposal:planned.proposal,exchange_order_sent:false,trading_enabled:true});}
    // Final guard before ANY intent is committed to storage or sent to Hyperliquid.
    if(sourceReduction && (!planned.proposal.reduceOnly ||
        (planned.proposal.kind!=='PARTIAL_CLOSE'&&planned.proposal.kind!=='FULL_CLOSE'))){
      s.coins[coin]=record;s.seen[id]=Date.now();
      this.audit(s,'SOURCE_REDUCTION_ADD_BLOCKED',coin,
        `fill=${fill_id}; final_plan=${planned.proposal.kind}; signed_delta=${planned.proposal.signedDelta}; next_signal_allowed`);
      await this.save(s);
      return json({ok:true,ignored:true,reason:'SOURCE_REDUCTION_ADD_BLOCKED',
        proposal:planned.proposal,exchange_order_sent:false,trading_enabled:true});
    }
    // LIVE COPY per-coin exposure ceiling. Clip OPEN/ADD to the remaining room
    // instead of rejecting the whole source increase. Reductions are handled above
    // and are never limited by this cap.
    if(planned.intent && !planned.proposal.reduceOnly &&
        (planned.proposal.kind==='OPEN'||planned.proposal.kind==='ADD')){
      const confirmedQty=ledger.confirmedByCoin[coin]||0;
      const requestedQty=Math.abs(planned.proposal.signedDelta);
      const direction=Math.sign(planned.proposal.signedDelta);
      const currentNotional=Math.abs(confirmedQty)*markPrice;
      const sameDirection=confirmedQty===0||Math.sign(confirmedQty)===direction;
      const remainingNotional=LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD-currentNotional;
      const lot=10**sz_decimals;
      let allowedQty=sameDirection&&remainingNotional>0
        ? Math.floor((Math.min(requestedQty,remainingNotional/markPrice)+1e-12)*lot)/lot
        : 0;
      const allowedNotional=allowedQty*markPrice;
      const nextNotional=Math.abs(confirmedQty+direction*allowedQty)*markPrice;
      if(!Number.isFinite(nextNotional)||!sameDirection||allowedQty<=0||
          allowedNotional+1e-8<LIVE_COPY_MIN_ORDER_NOTIONAL_USD){
        s.coins[coin]=record;s.seen[id]=Date.now();
        this.audit(s,'ADD_COIN_NOTIONAL_CAP',coin,
          `kind=${planned.proposal.kind}; confirmed_notional=${currentNotional.toFixed(4)}; requested_add=${(requestedQty*markPrice).toFixed(4)}; remaining_cap=${Math.max(0,remainingNotional).toFixed(4)}; executable_add=${allowedNotional.toFixed(4)}; limit=${LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD}; source_fill=${fill_id}`);
        await this.save(s);
        return json({ok:true,ignored:true,reason:'COIN_NOTIONAL_CAP_REMAINDER_BELOW_MINIMUM',
          max_notional_usd:LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD,
          remaining_notional_usd:Math.max(0,remainingNotional),
          executable_add_notional_usd:allowedNotional,exchange_order_sent:false,trading_enabled:true});
      }
      if(planned.proposal.kind==='ADD'){
        try{
          const asset=account.assetMeta.find(a=>a.coin===coin)!;
          const leverage=Math.min(LIVE_COPY_PREFERRED_LEVERAGE,Number(asset.maxLeverage));
          const margin=await this.affordableIncrease(account,allowedQty,markPrice,sz_decimals,leverage,coin,direction>0?'BUY':'SELL');
          if(!margin.qty){
            s.coins[coin]=record;s.seen[id]=Date.now();this.audit(s,'ADD_SKIPPED_MARGIN',coin,`required=${margin.required}; available=${margin.available}; minimum=${LIVE_COPY_MIN_ORDER_NOTIONAL_USD}; ${margin.diagnostic}`);await this.save(s);
            return json({ok:true,ignored:true,reason:'INSUFFICIENT_FREE_MARGIN',exchange_order_sent:false});
          }
          if(margin.qty<allowedQty){this.audit(s,'ADD_MARGIN_CLIPPED',coin,`requested=${allowedQty}; affordable=${margin.qty}; available=${margin.available}; ${margin.diagnostic}`);allowedQty=margin.qty;}
        }catch(e){
          const detail=String(e);
          if(/(?:HTTP_429|429)/.test(detail)){const retryAfter=await this.deferRateLimit(coin,detail);return json({ok:false,error:'READ_RATE_LIMIT_RETRY',retry_after:retryAfter,detail},503);}
          s.coins[coin]=record;s.seen[id]=Date.now();this.audit(s,'ADD_SKIPPED_MARGIN',coin,detail);await this.save(s);return json({ok:true,ignored:true,reason:'MARGIN_CHECK_FAILED',exchange_order_sent:false});
        }
      }
      if(allowedQty+1e-12<requestedQty){
        // Keep the source target/scale unchanged, but reserve only the clipped,
        // exchange-valid quantity. Settlement still records only the real fill.
        planned.proposal={...planned.proposal,
          signedDelta:direction*allowedQty,quantity:allowedQty,
          pendingNotional:allowedQty*markPrice,reason:'CLIPPED_TO_CAP_OR_MARGIN'};
        planned.intent={...planned.intent,requestedQty:allowedQty};
        const oldIntent=planned.ledger.intents[intentId];
        planned.ledger={...planned.ledger,intents:{
          ...planned.ledger.intents,[intentId]:{...oldIntent,requestedQty:allowedQty}
        }};
        this.audit(s,'ADD_COIN_NOTIONAL_CAPPED',coin,
          `kind=${planned.proposal.kind}; confirmed_notional=${currentNotional.toFixed(4)}; requested_add=${(requestedQty*markPrice).toFixed(4)}; submitted_add=${(allowedQty*markPrice).toFixed(4)}; resulting_notional=${(Math.abs(confirmedQty+direction*allowedQty)*markPrice).toFixed(4)}; limit=${LIVE_COPY_PER_COIN_MAX_NOTIONAL_USD}; source_fill=${fill_id}`);
      }
    }

    // Persist the reservation and in-flight state BEFORE the exchange request.
    await this.state.storage.put('live_copy_v23_ledger',planned.ledger);
    s.coins[coin]=planned.state as Coin;await this.save(s);
    const submitting=beginSubmission(planned.state,planned.ledger,intentId,Date.now());
    await this.state.storage.put('live_copy_v23_ledger',submitting.ledger);
    if(this.makerTestActive(s)&&!whaleReversal&&((!planned.proposal.reduceOnly&&['OPEN','ADD'].includes(planned.proposal.kind))||(sourceReduction&&planned.proposal.reduceOnly&&planned.proposal.kind==='PARTIAL_CLOSE'))){
      const asset=account.assetMeta.find(a=>a.coin===coin)!;
      const i=submitting.ledger.intents[intentId];
      const p:MakerPending={intentId,coin,wallet:account.masterAccount.toLowerCase(),signalId:id,sourceTarget:whale_target_qty,freshEntry,qty:planned.proposal.quantity,
        assetId:asset.assetId,szDecimals:asset.szDecimals,side:i.side,cloid:i.clientOid!,createdAt:i.createdAt,nextAt:Date.now()+fastMakerWaitMs(i.kind),policy:FAST_MAKER_POLICY,reduceOnly:i.reduceOnly,waitMs:fastMakerWaitMs(i.kind),
        fallbackEnabled:this.makerFallbackActive(s),sourceTime:normalizedEventMs,sourcePrice:price,sessionStartedAt:s.startedAt,sourceCursor:await this.state.storage.get<{session:string;rowid:number}>('live_copy_v23_d1_cursor')};
      const pending=await this.submitMaker(p,account,markPrice);
      return json({ok:true,proposal:planned.proposal,intentId,maker_pending:pending,source_recovery_parked:!!p.recoveryAnchor&&!p.recoveryRetry,exchange_order_sent:true,trading_enabled:true});
    }
    let receipt;
    try{
      const result=await executeLiveIoc(this.env,{intentId,coin,direction:planned.proposal.signedDelta>0?'LONG':'SHORT',quantity:planned.proposal.quantity,reduceOnly:planned.proposal.reduceOnly,referencePrice:markPrice},account);
      receipt={intentId,coin,status:result.status,executed:result.executed,filledQty:result.filledQty,requestedQty:result.requestedQty,oid:result.oid,averageFillPrice:result.averageFillPrice};
      if(result.status!=='FILLED')this.audit(s,'LIVE_ORDER_RESPONSE',coin,JSON.stringify(result.raw??result.status).slice(0,500));
    }catch(e){receipt={intentId,coin,status:'UNKNOWN_WRITE_OUTCOME',executed:false};}
    let settled;
    try{settled=applyTrustedReceipt(submitting.state,submitting.ledger,receipt,Date.now());}
    catch(e){await this.halt('SETTLEMENT_FAILED:'+String(e).slice(0,120),coin);return json({ok:false,error:'SETTLEMENT_FAILED_RECONCILE',detail:String(e)},409);}
    await this.state.storage.put('live_copy_v23_ledger',settled.ledger);
    s.coins[coin]=settled.state as Coin;
    this.audit(s,'LIVE_ORDER_'+settled.outcome,coin,`kind=${planned.proposal.kind}; intent=${intentId}; requested_qty=${planned.proposal.quantity}; filled_qty=${receipt.filledQty??0}; fill_price=${receipt.averageFillPrice??0}; remaining_qty=${settled.ledger.confirmedByCoin[coin]||0}; reduce_only=${planned.proposal.reduceOnly}`);
    this.liveOverviewCache=null;
    if(settled.outcome==='REJECTED'){
      this.audit(s,'COIN_SIGNAL_SKIPPED_ORDER_REJECTED',coin,`fill=${fill_id}; intent=${intentId}; next signal allowed`);
    }
    if(settled.outcome==='UNKNOWN'||settled.outcome==='PARTIAL'){
      s.seen[id]=Date.now();await this.save(s);
      await this.isolateExchangeCoin(coin,intentId,settled.outcome);
      return json({ok:true,isolated:true,reason:'EXCHANGE_RECONCILIATION_REQUIRED',outcome:settled.outcome,intentId,exchange_order_sent:true},200);
    }
    if(freshEntry && planned.proposal.kind==='OPEN'){
      if(settled.outcome==='FILLED'){
        const actual=Math.abs(settled.ledger.confirmedByCoin[coin]||0);
        if(actual>0&&Math.abs(whale_target_qty)>1e-10){
          s.coins[coin].scale=actual/Math.abs(whale_target_qty);s.coins[coin].reversalAccumulating=false;
          this.audit(s,'OPEN_SCALE_CONFIRMED',coin,`source_target=${whale_target_qty}; own_qty=${actual}; scale=${s.coins[coin].scale}`);
        }
      }else if(settled.outcome==='REJECTED')this.audit(s,'OPEN_WAITING_FRESH_SIGNAL',coin,'definitive rejection; next fresh increase');
    }
    s.seen[id]=Date.now();await this.save(s);
    return json({ok:true,proposal:planned.proposal,outcome:settled.outcome,intentId,exchange_order_sent:true,trading_enabled:true});
  }
}

}

// ===== SOURCE: live-copy-dashboard-v2.3-stage14.ts =====
namespace M_live_copy_dashboard_v2_3_stage14 {

/** V2.3 Stage 10 UI, SAFE CONTROL PANEL.
 * Mount via serveLiveCopyDashboard(request, env) from your existing Worker's fetch.
 * Requires LIVE_COPY_CONTROLLER Durable Object namespace and LIVE_COPY_ADMIN_TOKEN.
 * START/STOP affect Stage7 DRY RUN ONLY. CLOSE/CLOSE ALL deliberately unavailable.
 */
export interface LiveDashboardEnv {
  LIVE_COPY_ADMIN_TOKEN?: string;
  LIVE_COPY_CONTROLLER?: { idFromName(name: string): unknown; get(id: unknown): {fetch(request: Request): Promise<Response>} };
}
const PAGE = `<!doctype html><html lang="bg"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Hyperliquid LIVE COPY · Stage 10</title><style>
:root{color-scheme:dark}body{font:14px system-ui;background:#0e1624;color:#e6edf7;max-width:1250px;margin:auto;padding:18px}section{background:#172539;border:1px solid #31445d;border-radius:13px;padding:16px;margin:14px 0}h1{font-size:24px}small,.muted{color:#a8b7cb}.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px}.card{padding:14px;background:#21334b;border-radius:10px}.card b{font-size:23px;display:block;margin-top:7px}button,input{border-radius:9px;padding:11px;border:1px solid #4a5f7a;color:white;background:#254b80}button{cursor:pointer}button:disabled{opacity:.4;cursor:not-allowed}.danger{background:#842e3c}.bar{display:flex;gap:9px;flex-wrap:wrap;align-items:center}table{width:100%;border-collapse:collapse}td,th{padding:10px;text-align:left;border-bottom:1px solid #34465e}th{color:#a8b7cb}#message{white-space:pre-wrap}pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:250px;overflow:auto}</style></head><body>
<h1>HYPERLIQUID · LIVE COPY <small>V2.3 · STAGE 14</small></h1><p class="muted">Контролен панел за Stage 7. START включва автоматично D1 синхронизиране през 5 секунди. Реални поръчки се разрешават САМО с два server-side флага и изрично потвърждение. STOP спира новите поръчки, не затваря позиции.</p>
<section><div class="bar"><input id="token" type="password" autocomplete="off" placeholder="LIVE_COPY_ADMIN_TOKEN"><button id="refresh">↻ REFRESH</button><button id="sync">↻ SYNC NEW FILLS</button><button id="start">▶ START · AUTO SYNC</button><button id="stop">■ STOP</button><button id="all" class="danger" disabled title="Изисква STOP и разрешение за реално затваряне">CLOSE ALL · НЕАКТИВНО</button></div><p id="message" role="status">Въведи администраторския токен и натисни REFRESH.</p></section>
<section><h2>Състояние</h2><div class="cards"><div class="card">MODE<b id="mode">—</b></div><div class="card">REAL EXECUTION<b id="real">—</b></div><div class="card">TRACKED COINS<b id="coins">—</b></div><div class="card">LEDGER INTENTS<b id="intents">—</b></div><div class="card">PROCESSED FILLS<b id="fills">—</b></div></div></section>
<section><h2>Проследявани монети · не са потвърдени реални позиции</h2><div style="overflow:auto"><table><thead><tr><th>Монета</th><th>Цел трейдър</th><th>Наше потвърдено количество</th><th>Чакащ intent</th><th>Статус</th><th>Действие</th></tr></thead><tbody id="positions"><tr><td colspan="6">Няма данни</td></tr></tbody></table></div><p class="muted">CLOSE на отделна позиция ще се активира едва след реално потвърдено изпълнение и защитена синхронизация с борсата.</p></section>
<section><h2>Последни събития</h2><pre id="recent">—</pre></section>
<script>
const $=x=>document.getElementById(x);const esc=x=>String(x??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function call(action,method='GET',payload={}){const token=$('token').value.trim();if(!token)throw Error('Въведи LIVE_COPY_ADMIN_TOKEN');const r=await fetch('/live-copy/api/'+action,{method,headers:{authorization:'Bearer '+token,...(method==='POST'?{'content-type':'application/json'}:{})},...(method==='POST'?{body:JSON.stringify(payload)}:{})});const d=await r.json();if(!r.ok)throw Error((d.error||'HTTP '+r.status)+' '+(d.detail||''));return d;}
async function refresh(){try{const d=await call('status');$('mode').textContent=d.mode||'—';$('real').textContent=d.trading_enabled?'LIVE ACTIVE':(d.auto_execution_configured?'LIVE ARMED':'DRY RUN');$('coins').textContent=(d.coins||[]).length;$('intents').textContent=d.ledger_intents??'—';$('fills').textContent=d.processed_event_ids??'—';$('all').disabled=!(d.manual_close_enabled&&d.mode==='STOPPED');$('positions').innerHTML=(d.coins||[]).map(p=>'<tr><td>'+esc(p.coin)+'</td><td>'+esc(p.lastWhaleTarget)+'</td><td>'+esc(p.confirmedOwnQty)+'</td><td>'+esc(p.pendingIntentId||'—')+'</td><td>'+esc(p.suspended?'SUSPENDED':'TRACKING')+'</td><td><button class=\"danger\" data-close=\"'+esc(p.coin)+'\" '+(d.manual_close_enabled&&d.mode==='STOPPED'?'':'disabled')+'>CLOSE</button></td></tr>').join('')||'<tr><td colspan="6">Няма проследявани монети</td></tr>';$('recent').textContent=JSON.stringify(d.recent||[],null,2);$('message').textContent='Данните са обновени. LIVE изпълнението е '+(d.trading_enabled?'включено':'изключено')+'.';}catch(e){$('message').textContent='Грешка: '+String(e);}}
async function control(action){try{const status=await call('status');const live=action==='start'&&status.auto_execution_configured;if(!confirm(live?'ВНИМАНИЕ: START ще изпраща РЕАЛНИ поръчки в Hyperliquid. Продължи?':action==='start'?'Стартирай DRY RUN синхронизацията?':'STOP спира новите ордери, но НЕ затваря позиции. Продължи?'))return;if(live&&!confirm('ПОТВЪРДИ ОТНОВО: реална търговия с 10x ливъридж.'))return;await call(action,'POST',live?{confirm:'START_REAL_HYPERLIQUID_COPY'}:{});await refresh();}catch(e){$('message').textContent='Грешка: '+String(e);}}
$('sync').onclick=async()=>{try{const d=await call('sync','POST');$('message').textContent=JSON.stringify(d,null,2);await refresh();}catch(e){$('message').textContent=String(e);}};$('refresh').onclick=refresh;$('start').onclick=()=>control('start');$('stop').onclick=()=>control('stop');
async function closeCommand(action,coin){
 if(!confirm('РЕАЛНА ПОРЪЧКА: '+action+' '+(coin||'ALL')+'. Копирането трябва да е спряно. Продължи?'))return;
 if(!confirm('ПОТВЪРДИ ОТНОВО: затваряне на реални позиции в Hyperliquid.'))return;
 try{const command_id='manual-'+crypto.randomUUID();const d=await call(action,'POST',{coin,command_id,confirm:'CLOSE_REAL_HYPERLIQUID_POSITION'});$('message').textContent=JSON.stringify(d,null,2);await refresh();}catch(e){$('message').textContent=String(e);}
}
$('all').onclick=()=>closeCommand('close-all');
$('positions').addEventListener('click',e=>{const b=e.target.closest('[data-close]');if(b)closeCommand('close',b.getAttribute('data-close'));});
</script></body></html>`;
const json=(value:unknown,status:number)=>new Response(JSON.stringify(value),{status,headers:{'content-type':'application/json','cache-control':'no-store'}});
export async function serveLiveCopyDashboard(request:Request,env:LiveDashboardEnv):Promise<Response|null>{
 const url=new URL(request.url);
 if(url.pathname==='/live-copy' && request.method==='GET')return new Response(PAGE,{headers:{'content-type':'text/html; charset=utf-8','cache-control':'no-store','content-security-policy':"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'"}});
 if(!url.pathname.startsWith('/live-copy/api/'))return null;
 if(!env.LIVE_COPY_ADMIN_TOKEN || request.headers.get('authorization')!==`Bearer ${env.LIVE_COPY_ADMIN_TOKEN}`)return json({ok:false,error:'UNAUTHORIZED'},401);
 const action=url.pathname.slice('/live-copy/api/'.length);
 if(!['status','start','stop','sync','account','close','close-all'].includes(action))return json({ok:false,error:'NOT_CONNECTED',detail:'Manual close requires STOP, both server-side flags and explicit confirmation.'},501);
 if((action==='status'&&request.method!=='GET')||(action!=='status'&&request.method!=='POST'))return json({ok:false,error:'METHOD_NOT_ALLOWED'},405);
 if(!env.LIVE_COPY_CONTROLLER)return json({ok:false,error:'CONTROLLER_BINDING_MISSING'},503);
 try{const id=env.LIVE_COPY_CONTROLLER.idFromName('live-copy-v23');const stub=env.LIVE_COPY_CONTROLLER.get(id);const upstream=await stub.fetch(new Request('https://live-copy.internal/'+action,{method:request.method,headers:{authorization:`Bearer ${env.LIVE_COPY_ADMIN_TOKEN}`,...(request.method==='POST'?{'content-type':'application/json'}:{})},...(request.method==='POST'?{body:await request.text()}:{})}));return new Response(upstream.body,{status:upstream.status,headers:{'content-type':'application/json','cache-control':'no-store'}});}catch(e){return json({ok:false,error:'CONTROLLER_UNAVAILABLE',detail:String(e)},503);}
}

}

// ===== SOURCE: live-copy-dashboard-v2.3-stage15.ts =====
namespace M_live_copy_dashboard_v2_3_stage15 {

/** V2.3 Stage 10 UI, SAFE CONTROL PANEL.
 * Mount via serveLiveCopyDashboard(request, env) from your existing Worker's fetch.
 * Requires LIVE_COPY_CONTROLLER Durable Object namespace and LIVE_COPY_ADMIN_TOKEN.
 * START/STOP affect Stage7 DRY RUN ONLY. CLOSE/CLOSE ALL deliberately unavailable.
 */
export interface LiveDashboardEnv extends HLReadProxyEnv {
  LIVE_COPY_ADMIN_TOKEN?: string;
  LIVE_COPY_CONTROLLER?: { idFromName(name: string): unknown; get(id: unknown): {fetch(request: Request): Promise<Response>} };
}
const PAGE = `<!doctype html><html lang="bg"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Hyperliquid LIVE COPY · Stage 18 · Full Reset</title><style>
:root{color-scheme:dark}body{font:14px system-ui;background:#0e1624;color:#e6edf7;max-width:1250px;margin:auto;padding:18px}section{background:#172539;border:1px solid #31445d;border-radius:13px;padding:16px;margin:14px 0}h1{font-size:24px}small,.muted{color:#a8b7cb}.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px}.card{padding:14px;background:#21334b;border-radius:10px}.card b{font-size:23px;display:block;margin-top:7px}button,input{border-radius:9px;padding:11px;border:1px solid #4a5f7a;color:white;background:#254b80}button{cursor:pointer}button:disabled{opacity:.4;cursor:not-allowed}.danger{background:#842e3c}.bar{display:flex;gap:9px;flex-wrap:wrap;align-items:center}table{width:100%;border-collapse:collapse}td,th{padding:10px;text-align:left;border-bottom:1px solid #34465e}th{color:#a8b7cb}#message{white-space:pre-wrap}pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:250px;overflow:auto}</style></head><body>
<h1>HYPERLIQUID · LIVE COPY <small>V2.3 · STAGE 18 · V3.6 · FAST MAKER · FULL API PROXY</small></h1><p class="muted">Stage 18 · Реална сесия · Cross до 10x · $2 целеви маржин (динамично намаляване) · $10.40 минимум · $60 максимум на монета. REVERSAL затваря старата позиция с MARKET CLOSE и изчаква потвърдено нулево количество преди ново натрупване. START активира D1 синхронизация през 5 сек (с изчакване при API лимит). LIVE изисква server-side разрешения и изрично потвърждение. STOP спира копирането, без да затваря позиции. FULL RESET изтрива LIVE COPY и MultiCoin историята от D1 и Durable Objects само при спрени модули, без отворени позиции и ордери. Стари непотвърдени записи (над 5 минути) се изчистват само след изрично потвърждение и две актуални проверки на борсата.</p>
<section><div class="bar"><input id="token" type="password" autocomplete="off" placeholder="LIVE_COPY_ADMIN_TOKEN"><button id="connect">🔗 СВЪРЖИ</button><button id="logout">ИЗХОД</button> <small>Входът се запазва за 30 дни на това устройство.</small><button id="refresh">↻ REFRESH</button><button id="sync">↻ SYNC NEW FILLS</button><button id="start">▶ START · AUTO SYNC</button><button id="stop">■ STOP</button><button id="full-reset" class="danger" disabled>FULL RESET</button><button id="all" class="danger" disabled title="Изисква STOP и разрешение за реално затваряне">CLOSE ALL · НЕАКТИВНО</button></div><p id="connection" role="status" class="muted">Връзка: НЕСВЪРЗАН</p><p class="muted">Екранът се обновява автоматично през 5 сек, когато е отворен.</p><p id="message" role="status">Въведи администраторския токен и натисни СВЪРЖИ.</p></section>
<section><h2>LIVE COPY · OVERVIEW <small>Реален USDC акаунт · капитал $100</small></h2>
<div class="cards">
<div class="card">Фиксиран капитал<b id="ov-capital">—</b></div>
<div class="card">EQUITY · Hyperliquid<b id="ov-equity">—</b></div>
<div class="card">ROI спрямо капитала<b id="ov-roi">—</b></div>
<div class="card">Общ P/L по баланс<b id="ov-pnl">—</b></div>
<div class="card">Свободен маржин (ориент.)<b id="ov-free">—</b></div>
<div class="card">Резервиран маржин / hold<b id="ov-used">—</b></div>
<div class="card">Closed P/L по fills<b id="ov-gross">—</b></div>
<div class="card">Такси<b id="ov-fees">—</b></div>
<div class="card">Реализиран нето по баланс (вкл. funding и др.)<b id="ov-net">—</b></div>
<div class="card">Funding<b id="ov-funding">—</b></div>
<div class="card">Нереализиран P/L<b id="ov-unreal">—</b></div>
<div class="card">Оборот<b id="ov-turnover">—</b></div>
<div class="card">OPEN POSITIONS · акаунт<b id="ov-open">—</b></div>
<div class="card">CLOSE ордери · акаунт<b id="ov-closed">—</b></div>
<div class="card">WIN RATE<b id="ov-win">—</b></div>
<div class="card">Обработени сигнали<b id="ov-processed">—</b></div>
<div class="card">Пропуснати сигнали<b id="ov-skipped">—</b></div>
<div class="card">FAST MAKER V3.6 · OPEN / ADD / PARTIAL CLOSE<b id="maker-mode">—</b></div>
<div class="card">MAKER без fill (преди fallback)<b id="maker-missed">—</b></div>
<div class="card">MAKER опити<b id="maker-attempts">—</b></div>
<div class="card">MAKER частични<b id="maker-partial">—</b></div>
<div class="card">MAKER изпълнени изцяло<b id="maker-filled">—</b></div>
<div class="card">MAKER пропуски %<b id="maker-miss-pct">—</b></div>
<div class="card">MAKER чакащи / други откази<b id="maker-other">—</b></div>
<div class="card">TAKER FALLBACK опити<b id="fallback-attempts">—</b></div>
<div class="card">TAKER FALLBACK възстановени изцяло<b id="fallback-recovered">—</b></div>
<div class="card">TAKER FALLBACK частични<b id="fallback-partial">—</b></div>
<div class="card">Реално пропуснати след MAKER<b id="fallback-missed">—</b></div>
<div class="card">Неизпълнен остатък (частични сигнали)<b id="fallback-incomplete">—</b></div>
<div class="card">FALLBACK пропуснат / непотвърден<b id="fallback-other">—</b></div>
<div class="card">COPY ACCURACY<b id="ov-accuracy">—</b></div>
<div class="card">Maker време до потвърждение<b id="maker-time">—</b></div>
<div class="card">Taker време до потвърждение<b id="fallback-time">—</b></div>
<div class="card">Общо време Maker → Taker<b id="fallback-total-time">—</b></div>
<div class="card">Maker изпълнен номинал<b id="maker-notional">—</b></div>
<div class="card">Потвърдени Maker такси (USDC)<b id="maker-fee-real">—</b></div>
<div class="card">Ориент. спестени такси (потвърдени fees)<b id="maker-fee-saved-real">—</b></div>
<div class="card">Ориент. спестени такси (всички с цена)<b id="maker-fee-saved-est">—</b></div>
</div><details open><summary>FAST MAKER / FALLBACK · по вид операция</summary><div style="overflow-x:auto"><table><thead><tr><th>Вид</th><th>Maker опити</th><th>Maker пълни</th><th>Maker частични</th><th>Maker без fill</th><th>Други откази</th><th>Fallback опити</th><th>Fallback неподадени</th><th>Fallback пълни</th><th>Fallback частични</th><th>Реално пропуснати</th><th>Остатък</th><th>Чакащи</th></tr></thead><tbody id="maker-kind-stats"></tbody></table></div></details>
<details open><summary>Причини за пропуснати FALLBACK</summary><table><thead><tr><th>Причина</th><th>Неподадени</th><th>Реално пропуснати (0 fill)</th></tr></thead><tbody id="maker-reason-stats"></tbody></table></details>
<details open><summary>SOURCE SYNC RECOVERY · legacy (неактивен за V3.6)</summary><div class="cards">
<div class="card">Чакащи монети<b id="sr-waiting">—</b></div><div class="card">Общо отложени<b id="sr-queued">—</b></div>
<div class="card">Възстановени изцяло / частично<b id="sr-recovered">—</b></div><div class="card">Отменени / изтекли<b id="sr-cancelled">—</b></div>
<div class="card">Промяна на позицията<b id="sr-changed">—</b></div><div class="card">Непотвърдени<b id="sr-unknown">—</b></div>
<div class="card">Средно време възстановяване<b id="sr-time">—</b></div></div><p class="muted" id="sr-coins"></p><p class="muted">FAST MAKER V3.6 не отлага нови fallback опити за SOURCE RECOVERY. Старите чакащи записи се уреждат по съществуващите защити. Неизвестен ордер запазва блокировката.</p></details><p id="maker-metric-note" class="muted"></p><p class="muted">FAST MAKER V3.6: OPEN → ALO 2 сек.; ADD и PARTIAL CLOSE → ALO 1 сек. (от потвърденото resting състояние). След потвърден terminal статус: един IOC за неизпълнения и все още валиден остатък. PARTIAL CLOSE е винаги reduce-only; пълно затваряне и REVERSAL остават IOC. При неизвестен статус няма IOC. При нормален open статус повторна проверка след 1 сек., при неизвестен статус след 5 сек. (или API backoff). Времето за отменяне и потвърждение не е гарантирано. Един защитен execution lane; докато ALO е неизяснен, други exchange writes изчакват. Статистика само за intents маркирани FAST_MAKER_V3_6; старите данни остават в ledger. START активира режима.</p><details><summary>Диагностика на EQUITY</summary><div class="cards">
<div class="card">Spot USDC total<b id="diag-spot">—</b></div>
<div class="card">Spot USDC hold<b id="diag-hold">—</b></div>
<div class="card">Perp account value<b id="diag-perp">—</b></div>
<div class="card">Perp withdrawable<b id="diag-withdrawable">—</b></div>
<div class="card">Perp нереализиран P/L<b id="diag-unreal">—</b></div>
<div class="card">Portfolio Account Value (периодична снимка)<b id="diag-portfolio">—</b></div>
<div class="card">Нето по fills (closedPnl − fee)<b id="diag-fillnet">—</b></div>
<div class="card">Нетни движения след зареждането<b id="diag-flow">—</b></div>
<div class="card">Нето по баланс без funding (ориент.)<b id="diag-tradenet">—</b></div>
<div class="card">Очакван EQUITY от P/L<b id="diag-expected">—</b></div>
<div class="card">Разлика (EQUITY − очакван)<b id="diag-diff">—</b></div>
</div><p id="diag-mode" class="muted"></p><p class="muted">Разликата е диагностична: може да включва funding, други сделки, депозити/тегления или особености на баланса. Не е доказателство за грешка.</p></details><p id="overview-note" class="muted">Балансът се обновява до веднъж на 60 секунди; синхронизираната финансова история — на 10 минути за поток. Начално наваксване: максимум една страница на 60 сек. Не включва виртуални сделки.</p></section>
<section><h2>Състояние</h2><div class="cards"><div class="card">MODE<b id="mode">—</b></div><div class="card">REAL EXECUTION<b id="real">—</b></div><div class="card">TRACKED COINS<b id="coins">—</b></div><div class="card">LEDGER INTENTS<b id="intents">—</b></div><div class="card">PROCESSED FILLS<b id="fills">—</b></div></div></section>
<section><h2>API MONITOR · Hyperliquid REST</h2><p id="api-note" class="muted">Изчаква се локална диагностика.</p><div class="cards">
<div class="card">WEIGHT · 60 SEC (локално)<b id="api-weight">—</b></div><div class="card">% от 1200 (ориент.)<b id="api-pct">—</b></div><div class="card">PEAK · общ измерен<b id="api-peak">—</b></div><div class="card">WATCHER<b id="api-watch">—</b></div><div class="card">TRADING<b id="api-trade">—</b></div><div class="card">DASHBOARD (вкл. target)<b id="api-dash">—</b></div><div class="card">REST REQUESTS · 60 SEC<b id="api-requests">—</b></div><div class="card">HTTP 429 · 60 SEC<b id="api-429">—</b></div><div class="card">HTTP 429 · от зареждане<b id="api-429-all">—</b></div></div>
<p id="api-last429" class="muted"></p><details><summary>Заявки по endpoint · последни 60 сек.</summary><div style="overflow:auto"><table><thead><tr><th>Модул</th><th>Endpoint</th><th>Заявки</th><th>Weight</th><th>Items</th><th>429</th><th>HTTP / network errors</th></tr></thead><tbody id="api-endpoints"></tbody></table></div></details><p class="muted">Измерва изпратени REST заявки само от този код, не общия IP бюджет. Допълнителното тегло по върнати items е консервативна оценка. Броячите са в RAM и се нулират при рестарт на съответния isolate. PEAK е максимумът на наблюдаваните общи снимки, не непрекъснат IP peak. Няма допълнителни заявки към Hyperliquid за монитора.</p></section>
<section><h2>Реални отворени позиции · проследявани монети</h2><p id="positions-note" class="muted">Очаква се борсов snapshot.</p><div style="overflow:auto"><table><thead><tr><th>Монета</th><th>Посока</th><th>Цел трейдър</th><th>Наше потвърдено количество</th><th>Реално количество</th><th>P/L USD</th><th>Чакащ intent</th><th>Статус</th><th>Действие</th></tr></thead><tbody id="positions"><tr><td colspan="9">Няма данни</td></tr></tbody></table></div><p class="muted">Отворените позиции са първи, подредени по P/L от най-голяма загуба. P/L е нереализиран от Hyperliquid. CLOSE остава със съществуващите проверки.</p></section>
<section><h2>Пропуснати сигнали · SKIPPED COINS</h2><p class="muted">Само монети с пропуснат сигнал, последна причина и общ брой пропуски. Данните се пазят отделно от „Последни събития“.</p><div style="overflow:auto"><table><thead><tr><th>Монета</th><th>Последна причина</th><th>Тип</th><th>Час</th><th>Брой</th></tr></thead><tbody id="skipped-coins"><tr><td colspan="5">Няма пропуснати сигнали</td></tr></tbody></table></div></section>
<section><h2>Последни събития</h2><button id="copy-recent" type="button">Копирай всички събития</button> <span id="copy-recent-status" class="muted" role="status" aria-live="polite"></span><pre id="recent">—</pre></section>
<script>
const $=x=>document.getElementById(x);const esc=x=>String(x??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function call(action,method='GET',payload={}){const token=$('token').value.trim();const r=await fetch('/live-copy/api/'+action,{method,headers:{...(token?{authorization:'Bearer '+token}:{}),...(method==='POST'?{'content-type':'application/json'}:{})},...(method==='POST'?{body:JSON.stringify(payload)}:{})});const d=await r.json();if(r.status===401){loggedIn=false;}if(!r.ok)throw Error((d.error||'HTTP '+r.status)+' '+(d.detail||''));return d;}
$('copy-recent').onclick=async()=>{
 const value=$('recent').textContent||'';const status=$('copy-recent-status');
 if(!value||value==='—'){status.textContent='Няма заредени събития';return;}
 let copied=false;
 try{if(navigator.clipboard&&navigator.clipboard.writeText){await navigator.clipboard.writeText(value);copied=true;}}catch(e){}
 if(!copied){const el=document.createElement('textarea');el.value=value;el.setAttribute('readonly','');el.style.position='fixed';el.style.left='-9999px';document.body.appendChild(el);el.select();el.setSelectionRange(0,el.value.length);try{copied=document.execCommand('copy');}catch(e){}finally{el.remove();}}
 status.textContent=copied?'Копирано!':'Копирането е блокирано от браузъра';
};
const ovMoney=v=>typeof v==='number'&&Number.isFinite(v)?'$'+v.toFixed(2):'—';
const ovNumber=v=>typeof v==='number'&&Number.isFinite(v)?String(v):'—';
const ovPercent=v=>typeof v==='number'&&Number.isFinite(v)?v.toFixed(2)+'%':'—';
let overviewLastFetch=0,overviewBusy=false;
let positionStatus=null,positionSnapshot=null,positionSnapshotError=false;
function renderPositions(){
 const d=positionStatus||{};
 const tracked=new Map((d.coins||[]).map(p=>[p.coin,p]));
 const snap=positionSnapshot&&positionSnapshot.session_started_at===(d.started_at||null)?positionSnapshot:null;
 const real=new Map((snap?.real_position_rows||[]).map(p=>[p.coin,p]));
 const pending=new Set(d.pending_exchange_coins||[]);
 const closingTasks=new Map((d.market_close_tasks||[]).map(t=>[t.coin,t]));
 const rows=[...new Set([...tracked.keys(),...real.keys(),...closingTasks.keys()])].map(coin=>({coin,p:tracked.get(coin),r:real.get(coin)}));
 rows.sort((a,b)=>Number(!!b.r)-Number(!!a.r)||(a.r&&b.r?((a.r.unrealized_usd??Infinity)-(b.r.unrealized_usd??Infinity)||a.coin.localeCompare(b.coin)):a.coin.localeCompare(b.coin)));
 $('positions-note').textContent=snap?'Реални позиции: '+real.size+' · snapshot: '+new Date(snap.captured_at).toLocaleString('bg-BG',{timeZone:'Europe/Sofia'})+(positionSnapshotError||Date.now()-snap.captured_at>75000?' · ОСТАРЕЛИ ДАННИ':''):'Борсовите позиции все още не са потвърдени.';
 $('positions').innerHTML=rows.map(({coin,p,r})=>{
  const pnl=r?.unrealized_usd;
  const pnlText=typeof pnl==='number'&&Number.isFinite(pnl)?(pnl>0?'+':pnl<0?'-':'')+'$'+Math.abs(pnl).toFixed(2):'—';
  const status=(r?'OPEN':snap?'FLAT':'UNVERIFIED')+(closingTasks.has(coin)?' · MARKET CLOSE PENDING':p?.reversalAccumulating?' · REVERSAL ACCUMULATING':'')+(pending.has(coin)?' · PENDING EXCHANGE':p?.suspended?' · SUSPENDED':'')+(r&&!p?' · NOT TRACKED':'');
  return '<tr><td><b>'+esc(coin)+'</b></td><td>'+esc(r?(r.qty>0?'LONG':'SHORT'):'—')+'</td><td>'+esc(closingTasks.get(coin)?.sourceTarget??p?.lastWhaleTarget??'—')+'</td><td>'+esc(p?.confirmedOwnQty??'—')+'</td><td>'+esc(r?.qty??(snap?0:'—'))+'</td><td style="color:'+(pnl>0?'#64d99b':pnl<0?'#ff808c':'inherit')+'">'+esc(pnlText)+'</td><td>'+esc(p?.pendingIntentId||'—')+'</td><td>'+esc(status)+'</td><td><button class="danger" data-close="'+esc(coin)+'" '+(p&&d.manual_close_enabled&&d.mode==='STOPPED'?'':'disabled')+'>CLOSE</button></td></tr>';
 }).join('')||'<tr><td colspan="9">Няма позиции или проследявани монети</td></tr>';
}

async function refreshOverview(force=false){
 if(overviewBusy||(!force&&Date.now()-overviewLastFetch<60000))return;
 overviewBusy=true;overviewLastFetch=Date.now();
 try{
  const o=await call('overview');
  positionSnapshot=o;positionSnapshotError=!!o.overview_stale;renderPositions();
  const v={capital:ovMoney(o.capital_reference_usd),equity:ovMoney(o.equity_usd),roi:ovPercent(o.roi_pct),pnl:ovMoney(o.account_pnl_usd),funding:ovMoney(o.funding_usd),
   free:ovMoney(o.free_margin_usd),used:ovMoney(o.used_margin_usd),gross:ovMoney(o.realized_gross_usd),
   fees:ovMoney(o.fees_usd),net:ovMoney(o.realized_net_usd),unreal:ovMoney(o.unrealized_usd),
   turnover:ovMoney(o.turnover_usd),open:ovNumber(o.open_positions),closed:ovNumber(o.closed_confirmed_orders),
   win:ovPercent(o.win_rate_pct),processed:ovNumber(o.processed_events),skipped:ovNumber(o.skipped_signals),
   accuracy:ovPercent(o.accuracy_pct)};
  for(const [k,value] of Object.entries(v))$('ov-'+k).textContent=value;
  const diagnostic={spot:o.spot_usdc_total,hold:o.spot_usdc_hold,perp:o.perp_account_value,withdrawable:o.perp_withdrawable_usd,unreal:o.perp_unrealized_usd,expected:o.expected_equity_usd,diff:o.equity_difference_usd,portfolio:o.portfolio_account_value_usd,fillnet:o.fill_net_usd,flow:o.external_net_flow_usd,tradenet:o.balance_trade_net_usd};
  for(const [k,value] of Object.entries(diagnostic))$('diag-'+k).textContent=ovMoney(value);
  $('diag-mode').textContent='Режим: '+(o.account_mode||'—')+' · Формула: '+(o.equity_source||'—')+' · Капитал: '+(o.capital_source||'—')+(o.portfolio_snapshot_at?' · Portfolio снимка: '+new Date(o.portfolio_snapshot_at).toLocaleString('bg-BG',{timeZone:'Europe/Sofia'}):'');
  $('overview-note').textContent=[o.overview_stale?'ОСТАРЕЛИ ДАННИ · '+(o.overview_deferred_reason||'изчакване'):null,o.roi_note,o.accounting_note,o.equity_source?'Баланс: '+o.equity_source+' · USDC: '+ovMoney(o.spot_usdc_total)+' · Perp: '+ovMoney(o.perp_account_value):null,'Снимка: '+new Date(o.captured_at).toLocaleString('bg-BG',{timeZone:'Europe/Sofia'}),o.history_captured_at?'История към: '+new Date(o.history_captured_at).toLocaleString('bg-BG',{timeZone:'Europe/Sofia'}):null].filter(Boolean).join(' | ');
 }catch(e){positionSnapshotError=true;renderPositions();$('overview-note').textContent='OVERVIEW: '+String(e);}
 finally{overviewBusy=false;}
}
let apiMonitorBusy=false,apiMonitorLast=0;
async function refreshApiMonitor(){
 if(apiMonitorBusy||Date.now()-apiMonitorLast<10000)return;apiMonitorBusy=true;apiMonitorLast=Date.now();
 try{const a=await call('api-monitor'),l=a.controller,w=a.source,complete=a.combined_weight!==null&&a.combined_weight!==undefined;
  const split=w?.watcher_route==='PROXY'||a.read_route==='PROXY'||a.write_route==='PROXY';const all=[...(l?.endpoints||[]),...(complete?(w?.endpoints||[]):[])];const weight=mods=>all.filter(x=>mods.includes(x.module)).reduce((n,x)=>n+x.weight,0);const routeWeight=route=>all.filter(x=>(x.route||'DIRECT')===route).reduce((n,x)=>n+x.weight,0);
  const num=x=>Number.isFinite(x)?String(x):'—';const sum=k=>complete?Number(l?.[k]||0)+Number(w?.[k]||0):null;
  $('api-weight').textContent=complete?(split?num(a.combined_weight)+' · routes':num(a.combined_weight)+' / 1200'):'— (controller '+num(l?.weight)+')';$('api-pct').textContent=complete&&!split?(a.combined_weight/12).toFixed(1)+'%':'—';$('api-peak').textContent=complete?num(a.combined_sampled_peak):'—';
  $('api-watch').textContent=complete?num(weight(['WATCHER'])):'—';$('api-trade').textContent=num(weight(['TRADING','LEGACY']));$('api-dash').textContent=complete?num(weight(['DASHBOARD','TARGET_DASHBOARD'])):'—';
  $('api-requests').textContent=num(sum('requests'));$('api-429').textContent=num(sum('http429'));$('api-429-all').textContent=num(sum('http429_since_start'));
  const ts=x=>x?new Date(x).toLocaleString('bg-BG',{timeZone:'Europe/Sofia'}):'—';
  $('api-note').textContent=(complete?'Локална оценка · снимка '+ts(a.at)+' · разлика на прозорците '+(a.window_alignment_ms/1000).toFixed(1)+'s':'SOURCE MONITOR недостъпен/остарял · '+(a.source_error||'изчакване'))+' · WATCHER route '+(w?.watcher_route||'—')+' · READ route '+(a.read_route||'—')+' · WRITE route '+(a.write_route||'—')+(split?' · VPS local weight '+num(routeWeight('PROXY'))+' / 1200 · DIRECT local weight '+num(routeWeight('DIRECT'))+' / 1200 (не общ IP лимит)':'')+' · Controller peak '+num(l?.peak_weight)+' · Source peak '+num(w?.peak_weight)+' · неизмерени response sizes '+num(sum('unknown_items'))+' · Controller от '+ts(l?.since)+' · Source от '+ts(w?.since);
  $('api-last429').textContent=[l,w].filter(x=>x?.last429).map(x=>{const e=x.last429;return 'Последен 429: '+ts(e.at)+' · '+e.module+' / '+e.endpoint+' / '+(e.route||'—')+' / '+(e.origin||'—')+' · local weight при отказ '+e.local_weight;}).join(' | ')||'Няма наблюдаван HTTP 429 от зареждането.';
  $('api-endpoints').innerHTML=all.sort((x,y)=>y.weight-x.weight).map(x=>'<tr><td>'+esc(x.module+' / '+(x.route||'DIRECT'))+'</td><td>'+esc(x.endpoint)+'</td><td>'+esc(x.requests)+'</td><td>'+esc(x.weight)+'</td><td>'+esc(x.items)+'</td><td>'+esc(x.http429)+'</td><td>'+esc(x.http_errors)+' / '+esc(x.network_errors)+'</td></tr>').join('')||'<tr><td colspan="7">Няма REST заявки в прозореца</td></tr>';
 }catch(e){$('api-note').textContent='API MONITOR: '+String(e);for(const id of ['api-weight','api-pct','api-peak','api-watch','api-trade','api-dash','api-requests','api-429','api-429-all'])$(id).textContent='—';}finally{apiMonitorBusy=false;}
}
let refreshBusy=false,resetUiBusy=false,loggedIn=false;
async function refresh(silent=false){if(refreshBusy)return;refreshBusy=true;try{const d=await call('status');$('mode').textContent=d.mode||'—';$('real').textContent=d.trading_enabled?'LIVE ACTIVE':(d.auto_execution_configured?'LIVE ARMED':'DRY RUN');$('coins').textContent=(d.coins||[]).length;$('intents').textContent=d.ledger_intents??'—';$('fills').textContent=d.processed_event_ids??'—';$('all').disabled=!(d.manual_close_enabled&&d.mode==='STOPPED');$('full-reset').disabled=resetUiBusy;$('start').disabled=!!d.reset_incomplete;if(d.reset_incomplete)$('connection').textContent='FULL RESET INCOMPLETE · повтори FULL RESET';positionStatus=d;renderPositions();const ms=d.maker_stats||{};
$('maker-mode').textContent=d.maker_pending?'PENDING · '+d.maker_pending.coin:(d.maker_fallback_active?'ACTIVE':d.maker_test_active?'PILOT · NEW START REQUIRED':'OFF');
$('maker-missed').textContent=ms.missed??'—';$('maker-attempts').textContent=ms.attempts??'—';$('maker-partial').textContent=ms.partial??'—';$('maker-filled').textContent=ms.filled??'—';$('maker-miss-pct').textContent=typeof ms.miss_pct==='number'?ms.miss_pct.toFixed(2)+'%':'—';$('maker-other').textContent=(ms.pending??'—')+' / '+(ms.other_rejected??'—');
$('fallback-attempts').textContent=ms.fallback_attempts??'—';$('fallback-recovered').textContent=ms.fallback_recovered??'—';$('fallback-partial').textContent=ms.fallback_partial??'—';$('fallback-missed').textContent=ms.actual_missed??'—';$('fallback-incomplete').textContent=ms.incomplete??'—';$('fallback-other').textContent=(ms.fallback_skipped??'—')+' / '+(ms.fallback_pending??'—');
const mt=ms.timing||{},mf=ms.fees||{};
const tm=(v,n)=>Number.isFinite(v)?(v/1000).toFixed(2)+' s · '+n+' бр.':'—';
const money4=v=>Number.isFinite(v)?'$'+v.toFixed(4):'—';
const rec=ms.source_recovery||{},waiting=Array.isArray(d.source_recovery_waiting)?d.source_recovery_waiting:[];
$('sr-waiting').textContent=waiting.length;$('sr-queued').textContent=rec.queued??0;$('sr-recovered').textContent=(rec.recovered??0)+' / '+(rec.partial??0);$('sr-cancelled').textContent=(rec.cancelled??0)+' / '+(rec.expired??0);$('sr-changed').textContent=rec.position_changed??0;$('sr-unknown').textContent=rec.unconfirmed??0;$('sr-time').textContent=tm(rec.avg_ms,rec.samples);$('sr-coins').textContent=waiting.length?'WAIT_SOURCE_SYNC: '+waiting.map(p=>p.coin).join(', '):'Няма чакащи монети';
$('maker-time').textContent=tm(mt.maker_avg_ms,mt.maker_samples);$('fallback-time').textContent=tm(mt.taker_avg_ms,mt.taker_samples);$('fallback-total-time').textContent=tm(mt.end_to_end_avg_ms,mt.end_to_end_samples);
$('maker-notional').textContent=money4(mf.confirmed_maker_notional_usd);$('maker-fee-real').textContent=money4(mf.verified_maker_fee_usd);$('maker-fee-saved-real').textContent=money4(mf.estimated_savings_verified_usd);$('maker-fee-saved-est').textContent=money4(mf.estimated_savings_all_usd);
$('maker-metric-note').textContent='Такси: '+(mf.verified_fee_intents??0)+' / '+(mf.maker_fill_intents??0)+' Maker изпълнения с потвърдени USDC такси; базов ориентир 0.045% Taker / 0.015% Maker, не гарантирана персонална ставка. Време: от създаване на intent до локално потвърждение, само нови записи с измерване. Не измерва точния момент на борсовия fill. Стари intents без данни не се дописват.';
const kinds=ms.by_kind||{};$('maker-kind-stats').innerHTML=['OPEN','ADD','PARTIAL_CLOSE','OTHER'].filter(k=>k!=='OTHER'||kinds[k]?.attempts).map(k=>{const x=kinds[k]||{};return '<tr><td>'+esc(k)+'</td>'+['attempts','filled','partial','missed','other_rejected','fallback_attempts','fallback_skipped','fallback_recovered','fallback_partial','actual_missed','incomplete'].map(f=>'<td>'+esc(x[f]??0)+'</td>').join('')+'<td>'+esc((x.pending||0)+(x.fallback_pending||0))+'</td></tr>';}).join('');
const sr=ms.fallback_skip_reasons||{},mr=ms.actual_miss_reasons||{},reasonKeys=[...new Set([...Object.keys(sr),...Object.keys(mr)])].sort((a,b)=>(mr[b]||0)-(mr[a]||0)||(sr[b]||0)-(sr[a]||0));
$('maker-reason-stats').innerHTML=reasonKeys.length?reasonKeys.map(k=>'<tr><td>'+esc(k)+'</td><td>'+esc(sr[k]||0)+'</td><td>'+esc(mr[k]||0)+'</td></tr>').join(''):'<tr><td colspan="3">Няма отчетени причини</td></tr>';
const skipped=Array.isArray(d.skipped_coins)?d.skipped_coins:[];
$('skipped-coins').innerHTML=skipped.length?skipped.map(x=>'<tr><td><b>'+esc(x.coin)+'</b></td><td>'+esc(x.reason)+'</td><td>'+esc(x.kind)+'</td><td>'+esc(new Date(x.at).toLocaleString('bg-BG',{timeZone:'Europe/Sofia'}))+'</td><td>'+esc(x.count)+'</td></tr>').join(''):'<tr><td colspan="5">Няма пропуснати сигнали</td></tr>';
$('recent').textContent=JSON.stringify(d.recent||[],null,2);$('connection').textContent=d.reset_incomplete?'FULL RESET INCOMPLETE · повтори FULL RESET':'Връзка: СВЪРЗАН · '+(d.mode||'STATUS OK');void refreshOverview();void refreshApiMonitor();if(!silent)$('message').textContent='Данните са обновени. LIVE изпълнението е '+(d.trading_enabled?'включено':'изключено')+'.';}catch(e){$('connection').textContent='Връзка: НЕСВЪРЗАН';$('message').textContent='Грешка при обновяването: '+String(e);}finally{refreshBusy=false;}}
async function control(action){try{const status=await call('status');const live=action==='start'&&status.auto_execution_configured;if(!confirm(live?'ВНИМАНИЕ: START ще изпраща РЕАЛНИ поръчки в Hyperliquid. Продължи?':action==='start'?'Стартирай DRY RUN синхронизацията?':'STOP спира новите ордери, но НЕ затваря позиции. Продължи?'))return;if(live&&!confirm('ПОТВЪРДИ ОТНОВО: реална търговия с 10x ливъридж.'))return;await call(action,'POST',live?{confirm:'START_REAL_HYPERLIQUID_COPY'}:{});overviewLastFetch=0;await refresh();}catch(e){$('message').textContent='Грешка: '+String(e);}}
$('sync').onclick=async()=>{try{const d=await call('sync','POST');$('message').textContent=JSON.stringify(d,null,2);await refresh();}catch(e){$('message').textContent=String(e);}};async function connect(){try{await call('login','POST');loggedIn=true;$('token').value='';await refresh();}catch(e){$('message').textContent=String(e);}}
$('connect').onclick=connect;$('token').addEventListener('keydown',e=>{if(e.key==='Enter')connect();});
$('logout').onclick=async()=>{try{await call('logout','POST');loggedIn=false;$('token').value='';location.reload();}catch(e){$('message').textContent=String(e);}};
(async()=>{try{await call('status');loggedIn=true;await refresh(true);}catch(e){loggedIn=false;}})();$('refresh').onclick=()=>refresh(false);$('start').onclick=()=>control('start');$('stop').onclick=()=>control('stop');
// UI-only poll: GET /status, no manual /sync or Hyperliquid calls.
setInterval(()=>{if(!resetUiBusy && loggedIn && document.visibilityState==='visible')void refresh(true);},10000);
async function closeCommand(action,coin){
 if(!confirm('РЕАЛНА ПОРЪЧКА: '+action+' '+(coin||'ALL')+'. Копирането трябва да е спряно. Продължи?'))return;
 if(!confirm('ПОТВЪРДИ ОТНОВО: затваряне на реални позиции в Hyperliquid.'))return;
 try{const command_id='manual-'+crypto.randomUUID();const d=await call(action,'POST',{coin,command_id,confirm:'CLOSE_REAL_HYPERLIQUID_POSITION'});$('message').textContent=JSON.stringify(d,null,2);await refresh();}catch(e){$('message').textContent=String(e);}
}
$('full-reset').onclick=async()=>{
 if(resetUiBusy)return;
 if(!confirm('НЕОБРАТИМО: изтриване на LIVE COPY и MultiCoin историята (D1 + Durable Objects). Модулите ще бъдат спрени автоматично. Реалните позиции и ордери не се затварят. Продължи?'))return;
 if(prompt('Въведи FULL RESET за окончателно потвърждение')!=='FULL RESET')return;
 resetUiBusy=true;$('full-reset').disabled=true;
 try{let r;try{r=await call('full-reset','POST',{confirm:'DELETE_LIVE_COPY_AND_MULTICOIN_HISTORY',abandon_old_intents:true});}catch(e){if(!String(e).includes('RESET_UNRESOLVED_EXCHANGE_INTENTS'))throw e;if(!confirm('Има стари непотвърдени записи. Борсата е проверена без отворени позиции и ордери. Изтриването не доказва как са изпълнени старите ордери. Изчисти локалната история? '+String(e)))throw e;r=await call('full-reset','POST',{confirm:'DELETE_LIVE_COPY_AND_MULTICOIN_HISTORY',abandon_old_intents:true});}positionSnapshot=null;overviewLastFetch=0;await refresh(true);$('message').textContent='FULL RESET: OK. Стартирай MultiCoin Watch, след това LIVE COPY. '+JSON.stringify(r);}
 catch(e){$('message').textContent='FULL RESET: '+String(e);}
 finally{resetUiBusy=false;$('full-reset').disabled=false;}
};
$('all').onclick=()=>closeCommand('close-all');
$('positions').addEventListener('click',e=>{const b=e.target.closest('[data-close]');if(b)closeCommand('close',b.getAttribute('data-close'));});
</script></body></html>`;
const json=(value:unknown,status:number)=>new Response(JSON.stringify(value),{status,headers:{'content-type':'application/json','cache-control':'no-store'}});
// Signed browser session: no admin token is stored in the browser cookie.
const SESSION_COOKIE='__Secure-live_copy_session';
const SESSION_TTL=30*24*60*60;
async function sessionSignature(secret:string,payload:string){
 const key=await crypto.subtle.importKey('raw',new TextEncoder().encode(secret),{name:'HMAC',hash:'SHA-256'},false,['sign']);
 const sig=await crypto.subtle.sign('HMAC',key,new TextEncoder().encode('live-copy-browser-v1:'+payload));
 return Array.from(new Uint8Array(sig),x=>x.toString(16).padStart(2,'0')).join('');
}
async function validSession(request:Request,secret:string){
 const cookie=(request.headers.get('cookie')||'').split(';').map(x=>x.trim()).find(x=>x.startsWith(SESSION_COOKIE+'='));
 const value=cookie?.slice(SESSION_COOKIE.length+1)||'';
 const [exp,nonce,sig,...extra]=value.split('.');
 if(extra.length||!/^\d{10}$/.test(exp||'')||!/^[-a-f0-9]{36}$/.test(nonce||'')||! /^[a-f0-9]{64}$/.test(sig||''))return false;
 const now=Math.floor(Date.now()/1000);if(Number(exp)<=now||Number(exp)>now+SESSION_TTL)return false;
 const expected=await sessionSignature(secret,exp+'.'+nonce);let diff=0;for(let i=0;i<64;i++)diff|=expected.charCodeAt(i)^sig.charCodeAt(i);return diff===0;
}
function sessionResponse(value:string,maxAge:number){return new Response(JSON.stringify({ok:true}),{headers:{'content-type':'application/json','cache-control':'no-store','set-cookie':SESSION_COOKIE+'='+value+'; Max-Age='+maxAge+'; Path=/live-copy/api/; Secure; HttpOnly; SameSite=Strict'}});}
export async function serveLiveCopyDashboard(request:Request,env:LiveDashboardEnv):Promise<Response|null>{
 const url=new URL(request.url);
 if(url.pathname==='/live-copy' && request.method==='GET')return new Response(PAGE,{headers:{'content-type':'text/html; charset=utf-8','cache-control':'no-store','content-security-policy':"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'"}});
 if(!url.pathname.startsWith('/live-copy/api/'))return null;
 const action=url.pathname.slice('/live-copy/api/'.length);
 const secret=env.LIVE_COPY_ADMIN_TOKEN;
 const bearer=!!secret&&request.headers.get('authorization')===`Bearer ${secret}`;
 if(action==='login'||action==='logout'){
  if(request.method!=='POST'||request.headers.get('origin')!==url.origin)return json({ok:false,error:'ORIGIN_OR_METHOD_REJECTED'},403);
  if(action==='logout')return sessionResponse('',0);
  if(!bearer||!secret)return json({ok:false,error:'UNAUTHORIZED'},401);
  const payload=String(Math.floor(Date.now()/1000)+SESSION_TTL)+'.'+crypto.randomUUID();
  return sessionResponse(payload+'.'+await sessionSignature(secret,payload),SESSION_TTL);
 }
 if(!secret||(!bearer&&!(await validSession(request,secret))))return json({ok:false,error:'UNAUTHORIZED'},401);
 if(!bearer&&request.method!=='GET'&&request.headers.get('origin')!==url.origin)return json({ok:false,error:'ORIGIN_REJECTED'},403);
 if(!['status','overview','api-monitor','accounting-history','accounting-rebuild','capital-100','start','stop','sync','account','close','close-all','full-reset'].includes(action))return json({ok:false,error:'NOT_CONNECTED',detail:'Manual close requires STOP, both server-side flags and explicit confirmation.'},501);
 if((['status','overview','api-monitor','accounting-history'].includes(action)&&request.method!=='GET')||(!['status','overview','api-monitor','accounting-history'].includes(action)&&request.method!=='POST'))return json({ok:false,error:'METHOD_NOT_ALLOWED'},405);
 if(!env.LIVE_COPY_CONTROLLER)return json({ok:false,error:'CONTROLLER_BINDING_MISSING'},503);
 try{const id=env.LIVE_COPY_CONTROLLER.idFromName('live-copy-v23');const stub=env.LIVE_COPY_CONTROLLER.get(id);const upstream=await stub.fetch(new Request('https://live-copy.internal/'+action,{method:request.method,headers:{authorization:`Bearer ${env.LIVE_COPY_ADMIN_TOKEN}`,...(request.method==='POST'?{'content-type':'application/json'}:{})},...(request.method==='POST'?{body:await request.text()}:{})}));return new Response(upstream.body,{status:upstream.status,headers:{'content-type':'application/json','cache-control':'no-store'}});}catch(e){return json({ok:false,error:'CONTROLLER_UNAVAILABLE',detail:String(e)},503);}
}

}

// ===== SOURCE: multi-coin-watch.ts =====
namespace M_multi_coin_watch {

// MULTI-COIN TRADER WATCH V2 PRE-LIVE TEST — VIRTUAL ONLY, NO EXCHANGE ORDERS.
// V2 PRE-LIVE: $50 initial, $1.04 initial margin, 10x, no fixed position-count cap.
// V1.3.16 GAP durability and existing copy execution logic retained. Start a NEW SESSION to apply capital.
export const MC_WALLET='0x34fb5ec7d4e939161946340ea2a1f29254b893de';
const INFO='https://api.hyperliquid.xyz/info';
const INITIAL=50, LEVERAGE=10, OPEN_MARGIN=1.04, OPEN_NOTIONAL=OPEN_MARGIN*LEVERAGE;
const MAKER_FEE=.00015, TAKER_FEE=.00045, MIN_NOTIONAL=10, EPS=1e-10;
const PRELIVE_ORDER_MIN=10.40, COMPARE_OPEN_NOTIONAL=20; // conservative simulation threshold; actual exchange minimum is separate
const asNum=(x:any)=>Number(x)||0;
const sign=(x:number)=>Math.abs(x)<EPS?0:Math.sign(x);
const round=(x:number)=>Math.round(x*1e10)/1e10;
const reply=(v:any,status=200)=>new Response(JSON.stringify(v,null,2),{status,headers:{'content-type':'application/json','cache-control':'no-store'}});
type Position={coin:string;qty:number;avg:number;opened:number;gross:number;fees:number;entryFees:number;last:number;targetQty:number;trades:number};
type WatchOrder={oid:string;coin:string;side:string;limitPx:number;size:number;remaining:number;reduceOnly:boolean;orderType:string;firstSeen:number;lastSeen:number};
type MirrorOrder={oid:string;coin:string;side:string;px:number;targetSize:number;virtualSize:number;filledTarget:number;filledVirtual:number;status:string;seenAt:number;lastAt:number;scale:number;};
type MirrorPosition={coin:string;qty:number;avg:number;realized:number;fees:number;};
type MirrorFill={oid:string;coin:string;at:number;targetSize:number;virtualSize:number;px:number;crossed:boolean|null;};
type PreLivePosition={coin:string;qty:number;avg:number;targetAnchor:number;targetDesired:number;scale:number;opened:number;gross:number;fees:number;pendingSince:number|null;fills:number};
type PreLiveState={cash:number;positions:Record<string,PreLivePosition>;ignored:Record<string,boolean>;gross:number;fees:number;turnover:number;executed:number;deferredAdds:number;deferredReductions:number;blockedMargin:number;closed:number;wins:number;losses:number;delayMsTotal:number;delaySamples:number;events:number;};
function newPreLive():PreLiveState{return{cash:INITIAL,positions:{},ignored:{},gross:0,fees:0,turnover:0,executed:0,deferredAdds:0,deferredReductions:0,blockedMargin:0,closed:0,wins:0,losses:0,delayMsTotal:0,delaySamples:0,events:0};}
// Quantity precision is sourced from Hyperliquid metadata when available.
// Missing precision blocks shadow execution rather than pretending an order is valid.
type SourceResumeCheckpoint={at:number;from:number;id:string;targets:Record<string,number>;discarded_virtual_coins:string[]};
type Session={fastResumeFloor?:number;fastResumeCount?:number;fastResumeLast?:SourceResumeCheckpoint;fastResumePending?:SourceResumeCheckpoint;fillRateFailures?:number;fillLastEndpoint?:string;fillAuxError?:string|null;fillLastMidsPoll?:number;fillScanNextMs?:number;fillScanWindowMs?:number;fillRetryAfter?:number;lastFillPoll?:number;preLive?:PreLiveState;preLive2?:PreLiveState;szDecimals?:Record<string,number>;id:string;active:boolean;started:number;cursor:number;cash:number;initial:number;positions:Record<string,Position>;baseline:Record<string,number>;ignored:Record<string,boolean>;lastPrice:Record<string,number>;fills:number;skipped:number;turnover:number;fees:number;gross:number;closed:number;wins:number;losses:number;errors:string[];lastPoll:number;lastError:string|null;orders?:Record<string,WatchOrder>;ordersLastPoll?:number;ordersLastError?:string|null;orderChanges?:number;accuracyEligible?:number;accuracyMatched?:number;accuracyGaps?:number;makerFills?:number;takerFills?:number;unknownFills?:number;mirrorOrders?:Record<string,MirrorOrder>;mirrorMatches?:number;mirrorUnmatched?:number;mirrorFills?:MirrorFill[];mirrorScale?:Record<string,number>;mirrorPositions?:Record<string,MirrorPosition>;mirrorRealized?:number;mirrorFees?:number;gapPending?:Record<string,{tradeId:string;fillId:string;at:number;coin:string;price:number;position:Position;record:any}>;};
function fresh():Session{return{id:'MC-'+Date.now(),active:false,started:Date.now(),cursor:Date.now(),cash:INITIAL,initial:INITIAL,positions:{},baseline:{},ignored:{},lastPrice:{},fills:0,skipped:0,turnover:0,fees:0,gross:0,closed:0,wins:0,losses:0,errors:[],lastPoll:0,lastError:null,orders:{},ordersLastPoll:0,ordersLastError:null,orderChanges:0,accuracyEligible:0,accuracyMatched:0,accuracyGaps:0,makerFills:0,takerFills:0,unknownFills:0,mirrorOrders:{},mirrorMatches:0,mirrorUnmatched:0,mirrorFills:[],mirrorScale:{},mirrorPositions:{},mirrorRealized:0,mirrorFees:0,preLive:newPreLive(),preLive2:newPreLive(),szDecimals:{}};}
type WatchProxyEnv=HLReadProxyEnv;
export function watchProxyRoute(env:WatchProxyEnv={}){
  const mode=String(env.HL_WATCH_PROXY_MODE||'DIRECT').trim().toUpperCase();
  return mode==='DIRECT'||mode==='PROXY'?mode:'INVALID';
}
async function info(body:any,module:HLApiModule='WATCHER',env:WatchProxyEnv={}){
  const mode=module==='WATCHER'?watchProxyRoute(env):hlReadProxyRoute(env);
  const r=await hlRoutedReadFetch(hlSourceMeter,module,INFO,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)},env,mode);
  // Proxy/tunnel failures must not be interpreted as exchange data. Never retry directly.
  if(mode==='PROXY'&&r.headers.get('x-hl-proxy-origin')!=='hyperliquid'){
    if(r.status===429){const e:any=Error('HL_HTTP_429_PROXY_OR_TUNNEL');const h=r.headers.get('Retry-After');if(h){const n=Number(h);e.retryMs=Number.isFinite(n)?Math.max(0,n*1000):Math.max(0,Date.parse(h)-Date.now());}throw e;}
    throw Error('WATCH_PROXY_TRANSPORT_HTTP_'+r.status);
  }
  if(!r.ok){const e:any=Error('HL_HTTP_'+r.status);const h=r.headers.get('Retry-After');if(h){const n=Number(h);e.retryMs=Number.isFinite(n)?Math.max(0,n*1000):Math.max(0,Date.parse(h)-Date.now());}throw e;}
  return hlMeasuredJson(r);
}
function watchRateDelayMs(failures:number,retryMs?:number):number {
  const bounded=90_000*2**Math.max(0,Math.min(3,failures-1));
  return Math.max(Math.min(600_000,bounded),Number.isFinite(retryMs)?Math.max(0,retryMs!):0);
}
const inFlightPolls=new WeakMap<object,Promise<void>>();
const targetPositionCache=new WeakMap<object,{data?:any;nextAt:number;inFlight?:Promise<any>;error?:string}>();
export class MultiCoinEngine {
  constructor(private storage:any,private db:any,private proxyEnv:WatchProxyEnv={}){}
  private info(body:any,module:HLApiModule='WATCHER'){return info(body,module,this.proxyEnv);}
  async get():Promise<Session|null>{return (await this.storage.get('multiCoinV1'))||null;}
  async put(s:Session){
    // Bound only stale, unconfirmed mirror-order snapshots. These are audit observations,
    // NOT virtual positions or fills. Never evict pending/partially filled orders.
    const entries=Object.entries(s.mirrorOrders||{});
    if(entries.length>500){
      const removable=entries.filter(([,o])=>o.status==='DISAPPEARED_UNCONFIRMED')
        .sort((a,b)=>a[1].lastAt-b[1].lastAt);
      const count=Math.min(entries.length-500,removable.length);
      for(let i=0;i<count;i++)delete s.mirrorOrders![removable[i][0]];
    }
    if((s.mirrorFills?.length||0)>300)s.mirrorFills=s.mirrorFills!.slice(-300);
    await this.storage.put('multiCoinV1',s);
  }
  async tables(){if(!this.db)throw Error('D1_BINDING_MISSING');
    await this.db.prepare(`CREATE TABLE IF NOT EXISTS mc_watch_events (session_id TEXT NOT NULL, fill_id TEXT NOT NULL, at INTEGER NOT NULL, coin TEXT NOT NULL, action TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(session_id,fill_id))`).run();
    await this.db.prepare(`CREATE INDEX IF NOT EXISTS mc_watch_events_at ON mc_watch_events(session_id,at DESC)`).run();
    await this.db.prepare(`CREATE INDEX IF NOT EXISTS mc_watch_resume_at ON mc_watch_events(at DESC) WHERE action='SOURCE_FAST_RESUME'`).run();
    await this.db.prepare(`CREATE TABLE IF NOT EXISTS mc_watch_closed (session_id TEXT NOT NULL, trade_id TEXT NOT NULL, coin TEXT NOT NULL, direction TEXT NOT NULL, opened INTEGER NOT NULL, closed INTEGER NOT NULL, entry REAL NOT NULL, exit REAL NOT NULL, gross REAL NOT NULL, fees REAL NOT NULL, net REAL NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(session_id,trade_id))`).run();
    await this.db.prepare(`CREATE TABLE IF NOT EXISTS mc_watch_order_events (session_id TEXT NOT NULL, event_id TEXT NOT NULL, at INTEGER NOT NULL, oid TEXT NOT NULL, coin TEXT NOT NULL, action TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(session_id,event_id))`).run();
    await this.db.prepare(`CREATE INDEX IF NOT EXISTS mc_watch_order_events_at ON mc_watch_order_events(session_id,at DESC)`).run();
  }
  // Order-to-fill audit is deliberately separate from the existing virtual P/L engine.
  // A target fill proves the TARGET order executed, not that our hypothetical maker order did.
  private async mirrorObserve(s:Session, raw:any[], now:number){
    s.mirrorOrders ||= {}; s.mirrorScale ||= {};
    const active=new Set<string>();
    for(const o of raw){
      const oid=String(o.oid??''); const coin=String(o.coin??'');
      const px=asNum(o.limitPx),sz=asNum(o.sz);
      if(!oid||!coin||px<=0||sz<=0)continue;
      active.add(oid);
      const old=s.mirrorOrders[oid];
      // Derive a reference ratio from the first observed position, otherwise use $100/target notional.
      // This is an observation baseline, not a claim of exact trader account equity scaling.
      let scale=s.mirrorScale[coin];
      if(!scale){
        const target=asNum(s.baseline[coin])||asNum(s.positions[coin]?.targetQty);
        scale=Math.abs(target)>EPS?OPEN_NOTIONAL/(Math.abs(target)*px):OPEN_NOTIONAL/(sz*px);
        s.mirrorScale[coin]=scale;
      }
      const virtualSize=round(sz*scale);
      if(!old){s.mirrorOrders[oid]={oid,coin,side:String(o.side||''),px,targetSize:sz,virtualSize,filledTarget:0,filledVirtual:0,status:'PENDING',seenAt:now,lastAt:now,scale};}
      else {old.px=px;old.targetSize=sz;old.virtualSize=round(sz*old.scale);old.lastAt=now;if(old.status==='DISAPPEARED_UNCONFIRMED')old.status='PENDING';}
    }
    for(const o of Object.values(s.mirrorOrders))if(o.status==='PENDING'&&!active.has(o.oid))o.status='DISAPPEARED_UNCONFIRMED';
  }
  private async mirrorFill(s:Session,f:any){
    const oid=String(f.oid??'');if(!oid)return;
    const m=s.mirrorOrders?.[oid];
    if(!m){s.mirrorUnmatched=(s.mirrorUnmatched||0)+1;return;}
    const sz=asNum(f.sz),px=asNum(f.px),at=asNum(f.time);
    if(sz<=0||px<=0)return;
    const v=round(sz*m.scale);
    m.filledTarget+=sz;m.filledVirtual=round(m.filledVirtual+v);m.lastAt=at;
    m.status=m.filledTarget+1e-8>=m.targetSize?'TARGET_FILLED':'TARGET_PARTIAL_FILL';
    // Separate theoretical target-linked virtual ledger. Never modifies the original copy ledger.
    s.mirrorPositions ||= {};
    const signed=String(f.side)==='B'?v:-v;
    const old=s.mirrorPositions[m.coin]||{coin:m.coin,qty:0,avg:0,realized:0,fees:0};
    const prior=old.qty;
    const fee=Math.abs(v*px)*(f.crossed===true?TAKER_FEE:MAKER_FEE);
    old.fees+=fee;s.mirrorFees=(s.mirrorFees||0)+fee;
    if(sign(prior)===0||sign(prior)===sign(signed)){
      const next=prior+signed;
      old.avg=(Math.abs(prior)*old.avg+Math.abs(signed)*px)/Math.abs(next);
      old.qty=round(next);
    }else{
      const closing=Math.min(Math.abs(prior),Math.abs(signed));
      const pnl=closing*(px-old.avg)*sign(prior);
      old.realized+=pnl;s.mirrorRealized=(s.mirrorRealized||0)+pnl;
      old.qty=round(prior+signed);
      if(sign(old.qty)!==sign(prior))old.avg=sign(old.qty)===0?0:px;
    }
    s.mirrorPositions[m.coin]=old;
    s.mirrorMatches=(s.mirrorMatches||0)+1;
    (s.mirrorFills ||= []).push({oid,coin:m.coin,at,targetSize:sz,virtualSize:v,px,crossed:typeof f.crossed==='boolean'?f.crossed:null});
    s.mirrorFills=s.mirrorFills.slice(-300);
  }
  async mirrorStatus(limit=100){const s=await this.get();if(!s)return{ok:true,active:[],fills:[]};
    const all=Object.values(s.mirrorOrders||{});
    return{ok:true,mode:'TARGET_ORDER_MIRROR_AUDIT_ONLY',session_id:s.id,orders:all.slice(-Math.max(1,Math.min(limit,500))),theoretical_realized_gross:s.mirrorRealized||0,theoretical_fees:s.mirrorFees||0,theoretical_realized_net:(s.mirrorRealized||0)-(s.mirrorFees||0),theoretical_positions:Object.values(s.mirrorPositions||{}),matched_target_fills:s.mirrorMatches||0,unmatched_target_fills:s.mirrorUnmatched||0,linked_fills:(s.mirrorFills||[]).slice(-Math.max(1,Math.min(limit,300))),note:'Theoretical P/L uses matched TARGET fills, not proven virtual maker fills. Unobserved orders are excluded; latency, queue, funding and slippage are not modeled.'};
  }
  async start(){await this.tables();let s=await this.get();if(s?.active)return this.status();if(!s)s=fresh();
    // First start, or resumption: snapshot existing target positions to prevent copying inherited exposure.
    if(s.fills===0&&Object.keys(s.positions).length===0&&!s.fastResumePending&&!s.fastResumeCount){
      const state:any=await this.info({type:'clearinghouseState',user:MC_WALLET});
      if(!Array.isArray(state?.assetPositions))throw Error('INVALID_INITIAL_SOURCE_SNAPSHOT');
      const existing:Record<string,number>={};for(const x of state.assetPositions){const p=x.position||{};existing[p.coin]=asNum(p.szi);}
      s.baseline=existing;s.ignored=Object.fromEntries(Object.entries(existing).filter(([,q])=>sign(q)!==0).map(([c])=>[c,true]));s.started=Date.now();s.cursor=s.started;s.fillScanNextMs=s.started;s.fillScanWindowMs=undefined;s.fillRetryAfter=undefined;
    }
    // Existing sessions use the polling fast-resume branch if stale; no duplicate snapshot.
    s.active=true;s.lastError=null;await this.put(s);return this.status();
  }
  async stop(){const s=await this.get();if(!s)return{ok:true,active:false};s.active=false;await this.put(s);return this.status();}
  async fullReset(){
    const previous=await this.get();
    if(previous?.active){previous.active=false;await this.put(previous);}
    await this.tables();
    if(typeof this.db.batch!=='function')throw Error('D1_BATCH_UNAVAILABLE');
    const results=await this.db.batch(['mc_watch_events','mc_watch_closed','mc_watch_order_events'].map(t=>this.db.prepare('DELETE FROM '+t)));
    if(!Array.isArray(results)||results.length!==3||results.some((r:any)=>!r.success))throw Error('D1_RESET_BATCH_FAILED');
    await this.storage.delete('mcTargetPositionObserverV1');
    await this.put(fresh());
    for(const t of ['mc_watch_events','mc_watch_closed','mc_watch_order_events']){
      if(await this.db.prepare('SELECT 1 AS present FROM '+t+' LIMIT 1').first())throw Error('D1_RESET_NOT_EMPTY:'+t);
    }
  }
  async newSession(){await this.tables();const old=await this.get();if(old?.active)throw Error('STOP_BEFORE_NEW_SESSION');await this.put(fresh());return this.status();}
  private async log(s:Session,id:string,at:number,coin:string,action:string,details:any){await this.db.prepare(`INSERT OR IGNORE INTO mc_watch_events(session_id,fill_id,at,coin,action,payload) VALUES(?,?,?,?,?,?)`).bind(s.id,id,at,coin,action,JSON.stringify(details)).run();}
  private async close(s:Session,p:Position,at:number,price:number,id:string){const net=p.gross-p.fees;const row={...p,closed:at,exit:price,net,direction:sign(p.qty)>=0?'LONG':'SHORT'};
    await this.db.prepare(`INSERT OR IGNORE INTO mc_watch_closed(session_id,trade_id,coin,direction,opened,closed,entry,exit,gross,fees,net,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`).bind(s.id,id,p.coin,sign(p.qty)>=0?'LONG':'SHORT',p.opened,at,p.avg,price,p.gross,p.fees,net,JSON.stringify(row)).run();
    s.closed++;if(net>0)s.wins++;else s.losses++;
  }
  // GAP-only write-ahead recovery. DO is checkpointed BEFORE D1; a pending
  // closure is replayed idempotently after a failure without changing cash twice.
  private async flushGapPending(s:Session){
    for(const [key,p] of Object.entries(s.gapPending||{})){
      const pos=p.position,net=pos.gross-pos.fees;
      const row={...pos,closed:p.at,exit:p.price,net,direction:sign(pos.qty)>=0?'LONG':'SHORT'};
      await this.db.prepare(`INSERT OR IGNORE INTO mc_watch_closed(session_id,trade_id,coin,direction,opened,closed,entry,exit,gross,fees,net,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`).bind(s.id,p.tradeId,p.coin,row.direction,pos.opened,p.at,pos.avg,p.price,pos.gross,pos.fees,net,JSON.stringify(row)).run();
      await this.log(s,p.fillId,p.at,p.coin,'GAP_CLOSE',p.record);
      delete s.gapPending![key];
      await this.put(s);
    }
  }
  // Legacy V1.3.14: a committed D1 GAP close may still be open in DO.
  // Remove only an EXACT matching trade generation; old totals are not
  // guessed or adjusted because their commit status cannot be established.
  private async reconcileLegacyGap(s:Session){
    let changed=false;
    for(const [coin,pos] of Object.entries(s.positions)){
      const key='GAP:'+coin+':'+String(pos.opened);
      const row:any=await this.db.prepare('SELECT trade_id FROM mc_watch_closed WHERE session_id=? AND trade_id=?').bind(s.id,key).first();
      if(!row)continue;
      delete s.positions[coin];changed=true;
      s.errors.push(new Date().toISOString()+' LEGACY_GAP_STATE_REPAIRED '+coin+' opened='+pos.opened+' accounting_not_replayed');
      s.errors=s.errors.slice(-30);
    }
    if(changed)await this.put(s);
  }
  private async watchOrders(s:Session){
    // Polling snapshots do not reveal every intermediate cancel/replace or prove a fill.
    const now=Date.now();
    try{
      const raw:any=await this.info({type:'openOrders',user:MC_WALLET});
      if(!Array.isArray(raw))throw Error('OPEN_ORDERS_UNEXPECTED_RESPONSE');
      const previous=s.orders||{};const next:Record<string,WatchOrder>={};
      for(const o of raw){
        const oid=String(o.oid??'');const coin=String(o.coin??'');
        if(!oid||!coin)continue;
        const old=previous[oid];
        const item:WatchOrder={oid,coin,side:String(o.side||''),limitPx:asNum(o.limitPx),size:asNum(o.sz),remaining:asNum(o.sz),reduceOnly:Boolean(o.reduceOnly),orderType:String(o.orderType||''),firstSeen:old?.firstSeen||now,lastSeen:now};
        next[oid]=item;
        let action='';
        if(!old)action='ORDER_SEEN';
        else if(old.limitPx!==item.limitPx||old.size!==item.size||old.side!==item.side||old.reduceOnly!==item.reduceOnly)action='ORDER_CHANGED';
        if(action)await this.orderLog(s,oid,coin,action,now,{...item,previous:old||null});
      }
      for(const [oid,old] of Object.entries(previous))if(!next[oid]){
        // Absence alone cannot distinguish cancellation from full fill.
        await this.orderLog(s,oid,old.coin,'ORDER_DISAPPEARED',now,{...old,reason:'UNKNOWN_CANCEL_OR_FILL'});
      }
      // CPU_SAFE: optional order mirror disabled; collector and order observation remain intact.
      // await this.mirrorObserve(s,raw,now);
      s.orders=next;s.ordersLastPoll=now;s.ordersLastError=null;
    }catch(e){s.ordersLastError=String(e);throw e;}
  }
  private async orderLog(s:Session,oid:string,coin:string,action:string,at:number,details:any){
    const eventId=oid+':'+action+':'+at;
    // High-volume ORDER_SEEN / ORDER_CHANGED / ORDER_DISAPPEARED audit writes disabled.
    // Keep in-memory order tracking and mirror logic intact; never touch mc_watch_events.
    void eventId; void details;
    s.orderChanges=(s.orderChanges||0)+1;
  }
  async orders(limit:number){await this.tables();const s=await this.get();if(!s)return{ok:true,active:[],history:[]};
    const r:any=await this.db.prepare('SELECT payload FROM mc_watch_order_events WHERE session_id=? ORDER BY at DESC LIMIT ?').bind(s.id,Math.max(1,Math.min(300,limit))).all();
    return{ok:true,as_of:s.ordersLastPoll||0,last_error:s.ordersLastError||null,active:Object.values(s.orders||{}),history:(r.results||[]).map((x:any)=>JSON.parse(x.payload)),note:'Snapshot-only: disappearance does not prove fill; no virtual orders are submitted.'};
  }
  // Independent, virtual-only executable-size shadow ledger.
  // Uses TARGET before/after snapshots; never sums stale raw ADD deltas.
  private preLiveFill(s:Session,coin:string,start:number,end:number,px:number,at:number,crossed:any,baselineAction:string,v:PreLiveState=s.preLive||(s.preLive=newPreLive()),openNotional:number=OPEN_NOTIONAL){
    v.events++;
    const decimals=s.szDecimals?.[coin];
    if(decimals===undefined)return; // metadata not yet verified; no fake execution
    const step=Math.pow(10,-decimals);
    const floorQty=(q:number)=>Math.floor(Math.max(0,q)/step+1e-8)*step;
    const feeRate=crossed===true?TAKER_FEE:MAKER_FEE;
    let p=v.positions[coin];
    if(!p){
      if(v.ignored[coin]){
        if(sign(end)===0){delete v.ignored[coin];return;}
        const increase=sign(start)===sign(end)&&sign(end)!==0&&Math.abs(end)>Math.abs(start)+EPS;
        const flip=sign(end)!==0&&sign(start)!==sign(end);
        if(!increase&&!flip)return;
      }else if(sign(start)!==0&&baselineAction!=='OPEN'){v.ignored[coin]=true;return;}
      if(sign(end)===0)return;
      const qty=Math.ceil(openNotional/px/step-1e-8)*step;
      const usd=qty*px;
      const free=this.preLiveFree(s,v);
      if(usd+EPS<MIN_NOTIONAL||usd+EPS<PRELIVE_ORDER_MIN||free+EPS<usd/LEVERAGE){v.blockedMargin++;v.ignored[coin]=true;return;}
      const signed=sign(end)*qty,fee=usd*feeRate;
      v.cash-=fee;v.fees+=fee;v.turnover+=usd;v.executed++;
      v.positions[coin]={coin,qty:signed,avg:px,targetAnchor:end,targetDesired:signed,scale:qty/Math.abs(end),opened:at,gross:0,fees:fee,pendingSince:null,fills:1};
      delete v.ignored[coin];return;
    }
    // Gaps cannot be interpreted as reliable increases; quarantine the coin.
    if(Math.abs(start-p.targetAnchor)>Math.max(1e-7,Math.abs(start)*.00001)){
      v.ignored[coin]=true;return;
    }
    // Full close or reversal always takes precedence over accumulated changes.
    if(sign(end)===0||sign(end)!==sign(start)){
      const usd=Math.abs(p.qty*px),gross=p.qty*(px-p.avg),fee=usd*feeRate;
      v.cash+=gross-fee;v.gross+=gross;v.fees+=fee;v.turnover+=usd;v.executed++;
      const net=p.gross+gross-p.fees-fee;v.closed++;if(net>0)v.wins++;else v.losses++;
      delete v.positions[coin];delete v.ignored[coin];
      if(sign(end)!==0)this.preLiveFill(s,coin,0,end,px,at,crossed,'OPEN',v,openNotional);
      return;
    }
    // Target desired exposure is anchored to initial copied position and target size.
    // The target can reduce before pending ADD is executable; pending cancels automatically.
    p.targetDesired=round(end*p.scale);
    p.targetAnchor=end;
    const wanted=p.targetDesired;
    const diff=wanted-p.qty;
    const increasing=sign(diff)===sign(p.qty)&&Math.abs(wanted)>Math.abs(p.qty);
    const qty=floorQty(Math.abs(diff));const usd=qty*px;
    if(qty<EPS||usd+EPS<PRELIVE_ORDER_MIN||usd+EPS<MIN_NOTIONAL){
      if(Math.abs(diff)>EPS){if(p.pendingSince===null)p.pendingSince=at;if(increasing)v.deferredAdds++;else v.deferredReductions++;}
      else p.pendingSince=null;
      return;
    }
    if(increasing){
      if(this.preLiveFree(s,v)+EPS<usd/LEVERAGE){v.blockedMargin++;return;}
      const signed=sign(p.qty)*qty,fee=usd*feeRate;
      p.avg=(Math.abs(p.qty)*p.avg+qty*px)/(Math.abs(p.qty)+qty);
      p.qty=round(p.qty+signed);p.fees+=fee;v.cash-=fee;v.fees+=fee;
    }else{
      const closeQty=Math.min(qty,Math.max(0,Math.abs(p.qty)-step));if(closeQty<EPS){v.deferredReductions++;return;}const realized=closeQty*(px-p.avg)*sign(p.qty),fee=closeQty*px*feeRate;
      p.qty=round(p.qty-sign(p.qty)*closeQty);p.gross+=realized;p.fees+=fee;
      v.cash+=realized-fee;v.gross+=realized;v.fees+=fee;
    }
    v.turnover+=increasing?usd:Math.min(qty,Math.max(0,Math.abs(p.qty)+qty))*px;v.executed++;p.fills++;
    if(p.pendingSince!==null){v.delayMsTotal+=Math.max(0,at-p.pendingSince);v.delaySamples++;}p.pendingSince=null;
  }
  private preLiveFree(s:Session,v:PreLiveState){let used=0,unreal=0;for(const p of Object.values(v.positions)){const mark=s.lastPrice[p.coin]||p.avg;used+=Math.abs(p.qty*mark)/LEVERAGE;unreal+=p.qty*(mark-p.avg);}return v.cash+unreal-used;}
  private async apply(s:Session,f:any,recovery=false){const coin=String(f.coin||'');const at=asNum(f.time),px=asNum(f.px),size=asNum(f.sz),start=asNum(f.startPosition);
    const id=coin+':'+String(f.tid??f.hash??'')+':'+String(f.hash||'')+(recovery?':VERIFIED_RECOVERY':'');if(!coin||!at||!px||!size||!['A','B'].includes(f.side))return;
    const signed=f.side==='B'?size:-size,end=round(start+signed),pos=s.positions[coin];
    const exists:any=await this.db.prepare('SELECT 1 AS yes FROM mc_watch_events WHERE session_id=? AND fill_id=?').bind(s.id,id).first();if(exists)return;
    // CPU_SAFE: optional maker-fill mirror disabled; source fill logging unchanged.
    // if(!recovery)await this.mirrorFill(s,f);
    let action='SKIPPED',reason='',delta=0,realized=0,fee=0,notional=0;
    if(s.ignored[coin]){
      // Ignore pre-existing exposure, but start copying on a fresh increase or direction flip.
      // Reductions of inherited exposure are not our trades.
      const freshIncrease=sign(start)===sign(end)&&sign(end)!==0&&Math.abs(end)>Math.abs(start)+EPS;
      const freshDirection=sign(end)!==0&&(sign(start)===0||sign(start)!==sign(end));
      if(sign(end)===0){delete s.ignored[coin];reason='TARGET_BASELINE_FLATTENED';}
      else if(freshIncrease||freshDirection){
        if(this.free(s)<OPEN_MARGIN){reason='INSUFFICIENT_FREE_MARGIN';}
        else {action='OPEN';delta=sign(end)*OPEN_NOTIONAL/px;notional=OPEN_NOTIONAL;
          fee=notional*(f.crossed===true?TAKER_FEE:MAKER_FEE);
          s.positions[coin]={coin,qty:delta,avg:px,opened:at,gross:0,fees:fee,entryFees:fee,last:px,targetQty:end,trades:1};
          delete s.ignored[coin];reason=freshDirection?'INHERITED_DIRECTION_FLIP':'INHERITED_POSITION_INCREASE';}
      }else reason='INHERITED_TARGET_POSITION';
    }
    else if(!pos){if(sign(start)!==0){reason='UNTRACKED_POSITION_STARTED_BEFORE_SESSION';s.ignored[coin]=sign(end)!==0;}
      else if(sign(end)!==0){action='OPEN';delta=sign(end)*OPEN_NOTIONAL/px;notional=Math.abs(delta*px);
        if(notional<MIN_NOTIONAL){reason='MIN_NOTIONAL';action='SKIPPED';}
        else if(this.free(s)<OPEN_MARGIN){reason='INSUFFICIENT_FREE_MARGIN';action='SKIPPED';s.ignored[coin]=true;}
        else {fee=notional*(f.crossed===true?TAKER_FEE:MAKER_FEE);s.positions[coin]={coin,qty:delta,avg:px,opened:at,gross:0,fees:fee,entryFees:fee,last:px,targetQty:end,trades:1};}}
      else reason='FLAT_FILL';
    }else{
      const before=pos.qty,oldTarget=Math.abs(start),newTarget=Math.abs(end);
      if(sign(start)!==sign(pos.targetQty) || Math.abs(start-pos.targetQty)>Math.max(1e-7,oldTarget*.00001)){
        // GAP: close ONLY the current virtual position, at this observed fill price.
        // The stable trade key prevents a second close for the same position.
        const closeKey='GAP:'+coin+':'+String(pos.opened);
        const closedAlready:any=await this.db.prepare('SELECT 1 AS yes FROM mc_watch_closed WHERE session_id=? AND trade_id=?').bind(s.id,closeKey).first();
        if(closedAlready){
          // Recover from stale DO state after a previously committed D1 close.
          // No second accounting entry. Keep original OPEN logic untouched.
          delete s.positions[coin];
          action='SKIPPED';reason='GAP_ALREADY_CLOSED';
        }else{
          action='GAP_CLOSE';reason='TARGET_POSITION_GAP_VIRTUAL_EXIT';
          delta=-before;notional=Math.abs(before*px);
          realized=before*(px-pos.avg);
          fee=notional*(f.crossed===true?TAKER_FEE:MAKER_FEE);
          const closing={...pos,qty:before,gross:pos.gross+realized,fees:pos.fees+fee,trades:pos.trades+1};
          // Account once in memory, then checkpoint DO before any D1 write.
          // The pending closure is a durable replayable D1 outbox.
          const net=closing.gross-closing.fees;
          s.closed++;if(net>0)s.wins++;else s.losses++;
          delete s.positions[coin];
          (s.gapPending ||= {})[closeKey]={tradeId:closeKey,fillId:id,at,coin,price:px,position:closing,record:null};
          s.errors.push(new Date(at).toISOString()+' GAP_CLOSE '+coin+' expected='+pos.targetQty+' observed='+start+' price='+px);
          s.errors=s.errors.slice(-30);
        }
        // Persist the closure and its accounting before processing another fill.
        // OPEN / ADD / PARTIAL_CLOSE / REVERSAL branches are not modified.
      }else if(sign(end)===sign(start)&&newTarget>oldTarget){
        action='ADD';delta=before*(newTarget/oldTarget-1);notional=Math.abs(delta*px);
        if(this.free(s)<notional/LEVERAGE){action='SKIPPED';reason='INSUFFICIENT_FREE_MARGIN';s.ignored[coin]=true;}
        else {fee=notional*(f.crossed===true?TAKER_FEE:MAKER_FEE);pos.avg=(Math.abs(before)*pos.avg+Math.abs(delta)*px)/Math.abs(before+delta);pos.qty=round(before+delta);pos.fees+=fee;pos.entryFees+=fee;pos.trades++;pos.targetQty=end;}}
      else {const fraction=oldTarget>EPS?Math.min(1,Math.abs(signed)/oldTarget):1;const closeQty=Math.abs(before)*fraction;delta=-sign(before)*closeQty;notional=closeQty*px;
        realized=closeQty*(px-pos.avg)*sign(before);fee=notional*(f.crossed===true?TAKER_FEE:MAKER_FEE);
        const allocatedEntry=pos.entryFees*fraction;pos.entryFees-=allocatedEntry;
        pos.gross+=realized;pos.fees+=fee;pos.qty=round(before+delta);pos.trades++;pos.targetQty=end;
        action=sign(end)!==sign(start)?'REVERSAL':sign(end)===0?'CLOSE':'PARTIAL_CLOSE';
        if(action==='REVERSAL'||action==='CLOSE'||Math.abs(pos.qty)<EPS){
          await this.close(s,{...pos,qty:before,targetQty:start},at,px,id);delete s.positions[coin];
          if(action==='REVERSAL'){const newQty=sign(end)*OPEN_NOTIONAL/px;const margin=OPEN_MARGIN;
            if(this.free(s)>=margin){const entryFee=OPEN_NOTIONAL*(f.crossed===true?TAKER_FEE:MAKER_FEE);s.positions[coin]={coin,qty:newQty,avg:px,opened:at,gross:0,fees:entryFee,entryFees:entryFee,last:px,targetQty:end,trades:1};fee+=entryFee;notional+=OPEN_NOTIONAL;}
            else {reason='REVERSAL_OPEN_BLOCKED_MARGIN';s.ignored[coin]=true;}}
        }
      }
    }
    if(reason&&action==='SKIPPED')s.skipped++;
    // Accuracy measures whether an actionable target fill was mirrored, not order execution realism.
    const eligible=!['INHERITED_TARGET_POSITION','TARGET_BASELINE_FLATTENED','UNTRACKED_POSITION_STARTED_BEFORE_SESSION','FLAT_FILL'].includes(reason);
    if(eligible){s.accuracyEligible=(s.accuracyEligible||0)+1;if(action!=='SKIPPED'&&action!=='RESYNC_CLOSE'&&action!=='RESYNC_REVERSAL')s.accuracyMatched=(s.accuracyMatched||0)+1;}
    if(reason.startsWith('TARGET_POSITION_GAP'))s.accuracyGaps=(s.accuracyGaps||0)+1;
    if(action!=='SKIPPED'){if(f.crossed===true)s.takerFills=(s.takerFills||0)+1;else if(f.crossed===false)s.makerFills=(s.makerFills||0)+1;else s.unknownFills=(s.unknownFills||0)+1;}
    if(action!=='SKIPPED'){s.fills++;s.gross+=realized;s.fees+=fee;s.cash+=realized-fee;s.turnover+=notional;}
    if(!recovery){
      // CPU_SAFE: PRE-LIVE $1.04 shadow ledger paused.
      // this.preLiveFill(s,coin,start,end,px,at,f.crossed,action);
      // Second independent virtual ledger, same target fills, $20 initial notional.
      // CPU_SAFE: PRE-LIVE $2 shadow ledger paused.
      // this.preLiveFill(s,coin,start,end,px,at,f.crossed,action,s.preLive2||(s.preLive2=newPreLive()),COMPARE_OPEN_NOTIONAL);
    }
    const record={id,at,coin,action,reason,price:px,recovered_from_verified_skipped_fill:recovery,source:'HYPERLIQUID_PUBLIC_FILL',target_before:start,target_after:end,virtual_delta:delta,notional,realized,fee,virtual_qty_after:s.positions[coin]?.qty||0,crossed:f.crossed??null};
    if(action==='GAP_CLOSE'){
      const key='GAP:'+coin+':'+String(pos!.opened);
      s.gapPending![key].record=record;
      await this.put(s); // atomic DO checkpoint: position gone AND P/L applied once
      await this.flushGapPending(s); // D1 writes are idempotent; replay on next poll
    }else await this.log(s,id,at,coin,action,record);
  }
  private free(s:Session){let used=0,unreal=0;for(const p of Object.values(s.positions)){const mark=s.lastPrice[p.coin]||p.last||p.avg;used+=Math.abs(p.qty*mark)/LEVERAGE;unreal+=p.qty*(mark-p.avg);}return s.cash+unreal-used;}
  // A GAP HOLD row is an actual recorded target fill, not an invented trade.
  // Recover ONLY the provably contiguous prefix from the current target anchor.
  // Keep the original SKIPPED audit rows intact; a recovered event gets its own ID.
  // Never force a resync across an unverified missing fill.
  private async recoverVerifiedSkipped(s:Session){
    const rows:any=await this.db.prepare(`SELECT fill_id,payload FROM mc_watch_events WHERE session_id=? AND action='SKIPPED' AND json_extract(payload,'$.reason')='TARGET_POSITION_GAP_HELD_FOR_AUDIT' ORDER BY at ASC LIMIT 1500`).bind(s.id).all();
    const byCoin=new Map<string,any[]>();
    for(const r of rows.results||[]){
      const e=JSON.parse(r.payload);const coin=String(e.coin||'');
      if(!s.positions[coin]||!Number.isFinite(Number(e.target_before))||!Number.isFinite(Number(e.target_after)))continue;
      if(!byCoin.has(coin))byCoin.set(coin,[]);
      byCoin.get(coin)!.push({row:r,event:e});
    }
    for(const [coin,items] of byCoin){
      let anchor=s.positions[coin]?.targetQty;
      if(anchor===undefined)continue;
      const remaining=[...items];
      while(remaining.length){
        const index=remaining.findIndex(({event:e})=>Math.abs(Number(e.target_before)-anchor!)<=Math.max(1e-7,Math.abs(anchor!)*.00001));
        if(index<0)break;
        const {row,event:e}=remaining.splice(index,1)[0];
        const recoveredId=row.fill_id+':VERIFIED_RECOVERY';
        const exists:any=await this.db.prepare('SELECT 1 AS yes FROM mc_watch_events WHERE session_id=? AND fill_id=?').bind(s.id,recoveredId).first();
        if(exists){anchor=Number(e.target_after);continue;}
        const signed=Number(e.target_after)-Number(e.target_before);
        if(Math.abs(signed)<EPS||!Number.isFinite(signed)||Number(e.price)<=0)break;
        const parts=String(row.fill_id).split(':');
        const fill={coin,time:Number(e.at),px:Number(e.price),sz:Math.abs(signed),startPosition:Number(e.target_before),side:signed>0?'B':'A',tid:parts[1],hash:parts.slice(2).join(':'),crossed:e.crossed};
        await this.apply(s,fill,true);
        anchor=s.positions[coin]?.targetQty;
        if(anchor===undefined)break;
      }
    }
  }
  async poll(){
    const prior=inFlightPolls.get(this.storage);if(prior)return prior;
    const run=this.pollCore();inFlightPolls.set(this.storage,run);
    try{await run;}finally{if(inFlightPolls.get(this.storage)===run)inFlightPolls.delete(this.storage);}
  }
  private async publishFastResume(s:Session){
    const cp=s.fastResumePending;if(!cp)return;
    const r=await this.db.prepare(`INSERT OR IGNORE INTO mc_watch_events(session_id,fill_id,at,coin,action,payload) VALUES(?,?,?,?,?,?)`)
      .bind(s.id,cp.id,cp.at,'SYSTEM','SOURCE_FAST_RESUME',JSON.stringify({source:'CURRENT_TARGET_SNAPSHOT_NOT_A_FILL',...cp})).run();
    if(!r?.success)throw Error('SOURCE_FAST_RESUME_D1_WRITE_FAILED');
    delete s.fastResumePending;await this.put(s);
  }
  private async fastResume(s:Session,from:number){
    // One inexpensive state request replaces hours of paginated historic fills.
    s.fillLastEndpoint='clearinghouseState';
    const requested=Date.now();const raw:any=await this.info({type:'clearinghouseState',user:MC_WALLET});
    const received=Date.now();
    if(!Array.isArray(raw?.assetPositions))throw Error('SOURCE_FAST_RESUME_INVALID_POSITIONS');
    const reported=Number(raw.time);
    // Some deployments omit time. Receipt-time boundary deliberately drops the
    // in-flight interval rather than risk replaying a fill included in the snapshot.
    const at=Number.isFinite(reported)&&reported>0?reported:received;
    if(at<requested-30_000||at>received+1_000||at<=from||received-at>30_000)throw Error('SOURCE_FAST_RESUME_STALE_SNAPSHOT');
    const targets:Record<string,number>={};
    for(const entry of raw.assetPositions){const p=entry?.position;const c=p?.coin;const q=Number(p?.szi);
      if(typeof c!=='string'||!c||p?.szi===null||p?.szi===undefined||p?.szi===''||!Number.isFinite(q)||Object.prototype.hasOwnProperty.call(targets,c))throw Error('SOURCE_FAST_RESUME_INVALID_POSITION');
      targets[c]=q;
    }
    const discarded:string[]=[];
    // Keep virtual historical totals and same-side positions. Do not invent a
    // virtual realized trade for an episode whose closing fills were skipped.
    // Archive discontinuous positions separately; statistics remain gap-marked.
    const archived:Record<string,Position>={};
    for(const [c,p] of Object.entries(s.positions)){
      const target=targets[c]||0;
      if(sign(target)===sign(p.targetQty)&&sign(target)!==0){p.targetQty=target;}
      else{archived[c]=p;discarded.push(c);delete s.positions[c];}
    }
    if(discarded.length)await this.storage.put('mcFastResumeArchive:'+s.id+':'+at,archived);
    s.baseline={...targets};s.ignored=Object.fromEntries(Object.entries(targets).filter(([c,q])=>sign(q)!==0&&!s.positions[c]).map(([c])=>[c,true]));
    const cp:SourceResumeCheckpoint={at,from,id:'FAST_RESUME:'+at,targets,discarded_virtual_coins:discarded};
    s.fastResumeFloor=at;s.fastResumeCount=(s.fastResumeCount||0)+1;s.fastResumeLast=cp;s.fastResumePending=cp;
    s.cursor=at;s.fillScanNextMs=at+1;s.fillScanWindowMs=300_000;s.lastFillPoll=received;s.lastPoll=received;s.lastError=null;s.fillRetryAfter=0;s.fillRateFailures=0;
    s.errors.push(new Date(at).toISOString()+' SOURCE_FAST_RESUME historical interval skipped; virtual statistics discontinuous');s.errors=s.errors.slice(-30);
    await this.put(s);await this.publishFastResume(s);
  }
  private async pollCore(){const s=await this.get();if(!s?.active)return;if(Date.now()<(s.fillRetryAfter||0))return;try{
      await this.tables();
      await this.flushGapPending(s);
      // Publish a committed resume before requesting or logging any newer fills.
      if(s.fastResumePending){await this.publishFastResume(s);return;}
      const scanAnchor=Math.max(s.started,s.fillScanNextMs??s.cursor,s.fastResumeFloor??0);
      if(Date.now()-scanAnchor>LIVE_COPY_FAST_RESUME_AFTER_MS){await this.fastResume(s,scanAnchor);return;}
      await this.reconcileLegacyGap(s);
      if(!Object.keys(s.szDecimals||{}).length){
        s.fillLastEndpoint='meta';
        const meta:any=await this.info({type:'meta'});
        s.szDecimals=Object.fromEntries((meta.universe||[]).filter((x:any)=>Number.isInteger(x.szDecimals)).map((x:any)=>[x.name,x.szDecimals]));
      }
      // Fills are the authoritative source of COPY events. Order mirror is disabled.
      // Do not spend REST weight on an order snapshot before a fill scan.
      // V1.3.6: fetch a deeper bounded history so rapid partial fills missed by
      // earlier polls can be reconstructed before advancing the virtual ledger.
      // Existing SKIPPED records remain immutable audit records: do not silently
      // replay them or invent historical P/L.
      // Only move the scan watermark after a complete time window has been processed.
      // A dense window is reduced on the next alarm; never repeatedly request a capped history page.
      const scanNow=Date.now();
      const next=Math.max(s.started,s.fillScanNextMs??s.cursor,(s.fastResumeFloor??0)+1);
      const windowMs=Math.max(1,Math.min(5*60_000,s.fillScanWindowMs||5*60_000));
      const overlap=next>=scanNow-60_000?Math.min(30_000,Math.floor(windowMs/4)):0;
      const from=Math.max(s.started,(s.fastResumeFloor??0)+1,Math.min(next,scanNow)-overlap);
      if(from>scanNow)return;
      const end=Math.min(scanNow,Math.max(next,from+windowMs-1));
      s.fillLastEndpoint='userFillsByTime';
      const fills:any=await this.info({type:'userFillsByTime',user:MC_WALLET,startTime:from,endTime:end,aggregateByTime:false});
      if(!Array.isArray(fills))throw Error('UNEXPECTED_FILLS_RESPONSE');
      if(fills.length>=1900){
        // The returned page is incomplete. Do not spend another request splitting
        // it or execute any of its fills. Resume from a validated current snapshot.
        await this.fastResume(s,next);return;
      }
      if(fills.some((f:any)=>!Number.isFinite(Number(f.time))||Number(f.time)<from||Number(f.time)>end))throw Error('SOURCE_FILL_OUTSIDE_REQUESTED_WINDOW');
      fills.sort((a:any,b:any)=>asNum(a.time)-asNum(b.time)||String(a.tid).localeCompare(String(b.tid)));
      const seen=new Set<string>();
      const freshFills:any[]=[];
      for(const f of fills){
        if(!Number.isFinite(Number(f.time))||Number(f.time)<s.started)continue;
        const id=String(f.coin)+':'+String(f.tid??f.hash??'')+':'+String(f.hash||'');
        if(seen.has(id))continue;
        seen.add(id);
        const exists:any=await this.db.prepare('SELECT 1 AS yes FROM mc_watch_events WHERE session_id=? AND fill_id=?').bind(s.id,id).first();
        if(!exists)freshFills.push(f);
      }
      // Repair previously logged GAP HOLD rows when the original real fills
      // form an exact chain from the currently accounted target position.
      // This does not synthesize missing fills or reset virtual P/L.
      // Do not replay historical GAP rows in virtual-close mode: they can
      // resurrect an already closed position and distort the ledger.
      // await this.recoverVerifiedSkipped(s);
      // Resolve continuity PER COIN across the entire fetched batch, not only
      // among fills with an identical timestamp. Hyperliquid tid ordering is
      // not a reliable position-chain order for multi-fill executions.
      const byCoin=new Map<string,any[]>();
      for(const f of freshFills){const coin=String(f.coin||'');if(!byCoin.has(coin))byCoin.set(coin,[]);byCoin.get(coin)!.push(f);}
      const ordered:any[]=[];
      for(const [coin,group] of byCoin){
        let anchor=s.positions[coin]?.targetQty;
        // For an untracked coin use the earliest event's start as the anchor;
        // inherited-position handling remains unchanged in apply().
        if(anchor===undefined)anchor=asNum(group[0]?.startPosition);
        const remaining=[...group];
        while(remaining.length){
          let choice=remaining.findIndex(f=>Math.abs(asNum(f.startPosition)-anchor!)<=Math.max(1e-7,Math.abs(anchor!)*.00001));
          if(choice<0){
            // No provable bridge: retain GAP HOLD, never fake a close/reversal.
            // Keep the remaining fills in chronological order for audit.
            ordered.push(...remaining);
            break;
          }
          const f=remaining.splice(choice,1)[0];
          ordered.push(f);
          anchor=round(asNum(f.startPosition)+(f.side==='B'?1:-1)*asNum(f.sz));
        }
      }
      // Across coins the exact interleaving is irrelevant to position
      // continuity, but processing chronologically preserves cash ordering.
      // Within each coin, the chain order constructed above must be retained.
      const coinCursor=new Map<string,number>();
      const chains=new Map<string,any[]>();
      for(const f of ordered){const c=String(f.coin);if(!chains.has(c))chains.set(c,[]);chains.get(c)!.push(f);}
      const allCoins=[...chains.keys()];
      while(true){
        let coin:string|null=null,earliest=Infinity;
        for(const c of allCoins){const idx=coinCursor.get(c)||0;const f=chains.get(c)![idx];if(f&&asNum(f.time)<earliest){coin=c;earliest=asNum(f.time);}}
        if(coin===null)break;
        const idx=coinCursor.get(coin)||0;
        const f=chains.get(coin)![idx];coinCursor.set(coin,idx+1);
        await this.apply(s,f);
        s.cursor=Math.max(s.cursor,asNum(f.time));
        await this.put(s); // Per-fill checkpoint prevents D1 getting ahead of DO.
      }
      s.fillScanNextMs=Math.max(next,end+1);s.lastFillPoll=Date.now();s.fillRetryAfter=0;
      s.fillScanWindowMs=fills.length<500?Math.min(5*60_000,windowMs*2):windowMs;
      s.lastPoll=Date.now();s.lastError=null;
      await this.put(s); // Keep successful fill progress even if auxiliary data fails.
      const catchingUp=Date.now()-s.fillScanNextMs>120_000;
      if(!catchingUp){
        try{
          if(Date.now()-(s.ordersLastPoll||0)>=120_000){s.fillLastEndpoint='openOrders';await this.watchOrders(s);}
          if(Date.now()-(s.fillLastMidsPoll||0)>=30_000){
            s.fillLastEndpoint='allMids';const mids:any=await this.info({type:'allMids'});
            for(const [c,v] of Object.entries(mids||{}))s.lastPrice[c]=asNum(v);
            for(const p of Object.values(s.positions))p.last=s.lastPrice[p.coin]||p.last;
            s.fillLastMidsPoll=Date.now();
          }
          s.fillAuxError=null;
        }catch(e){
          s.fillAuxError=s.fillLastEndpoint+': '+String(e);
          if(/HL_HTTP_429/.test(String(e))){
            s.fillRateFailures=Math.min(8,(s.fillRateFailures||0)+1);
            s.fillRetryAfter=Date.now()+watchRateDelayMs(s.fillRateFailures,(e as any)?.retryMs);
            s.errors.push(new Date().toISOString()+' '+s.fillAuxError);s.errors=s.errors.slice(-30);
            await this.put(s);return;
          }
        }
      }
      s.fillRateFailures=0;
    }catch(e){
      s.lastError=String(e);
      if(/HL_HTTP_429/.test(s.lastError)){
        s.fillRateFailures=Math.min(8,(s.fillRateFailures||0)+1);
        s.fillRetryAfter=Date.now()+watchRateDelayMs(s.fillRateFailures,(e as any)?.retryMs);
      }
      s.errors.push(new Date().toISOString()+' '+(s.fillLastEndpoint||'LOCAL')+' '+String(e));s.errors=s.errors.slice(-30);
    }
    await this.put(s);
  }
  async status(){const s=await this.get();if(s){await this.tables();await this.flushGapPending(s);await this.reconcileLegacyGap(s);}if(!s)return{ok:true,configured:true,active:false,needs_start:true,wallet:MC_WALLET};
    let used=0,unreal=0;const positions=Object.values(s.positions).map(p=>{const mark=s.lastPrice[p.coin]||p.last||p.avg;const u=p.qty*(mark-p.avg);const margin=Math.abs(p.qty*mark)/LEVERAGE;used+=margin;unreal+=u;return{...p,direction:sign(p.qty)>0?'LONG':'SHORT',mark,unrealized:u,margin,notional:Math.abs(p.qty*mark),duration_ms:Date.now()-p.opened};});
    const equity=s.cash+unreal;return{ok:true,version:'MULTI-COIN TRADER WATCH V2 PRE-LIVE ACCUMULATION V2.2 DUAL $1.04/$2 + V1.3.16 GAP COMMIT',mode:'VIRTUAL_ONLY_NO_REAL_ORDERS',history_discontinuous:!!s.fastResumeCount,fast_resume_count:s.fastResumeCount||0,fast_resume_last:s.fastResumeLast?{at:s.fastResumeLast.at,from:s.fastResumeLast.from,discarded_virtual_coins:s.fastResumeLast.discarded_virtual_coins}:null,wallet:MC_WALLET,active:s.active,session_id:s.id,started_at:s.started,last_poll:s.lastPoll,last_error:s.lastError,initial_usd:s.initial,cash_usd:s.cash,equity_usd:equity,roi_pct:(equity/s.initial-1)*100,used_margin_usd:used,free_margin_usd:equity-used,unrealized_usd:unreal,realized_gross_usd:s.gross,fees_usd:s.fees,net_realized_usd:s.gross-s.fees,turnover_usd:s.turnover,open_positions:positions,open_count:positions.length,closed_count:s.closed,wins:s.wins,losses:s.losses,win_rate_pct:s.closed?s.wins/s.closed*100:0,processed_fills:s.fills,skipped_fills:s.skipped,open_orders_count:Object.keys(s.orders||{}).length,open_orders_last_poll:s.ordersLastPoll||0,open_orders_error:s.ordersLastError||null,order_changes:s.orderChanges||0,mirror_pending_orders:Object.values(s.mirrorOrders||{}).filter(o=>o.status==='PENDING').length,mirror_theoretical_realized_gross:s.mirrorRealized||0,theoretical_fees:s.mirrorFees||0,theoretical_realized_net:(s.mirrorRealized||0)-(s.mirrorFees||0),theoretical_positions:Object.values(s.mirrorPositions||{}),matched_target_fills:s.mirrorMatches||0,mirror_unmatched_target_fills:s.mirrorUnmatched||0,copy_accuracy_pct:(s.accuracyEligible||0)>0?100*(s.accuracyMatched||0)/(s.accuracyEligible||1):null,copy_accuracy_sample:s.accuracyEligible||0,copy_accuracy_matched:s.accuracyMatched||0,copy_accuracy_gaps:s.accuracyGaps||0,copy_accuracy_since_upgrade:true,maker_target_fills:s.makerFills||0,taker_target_fills:s.takerFills||0,unknown_target_fills:s.unknownFills||0,ignored_inherited_coins:Object.keys(s.ignored),leverage:LEVERAGE,initial_margin_per_position:OPEN_MARGIN,initial_notional_per_position:OPEN_NOTIONAL,pre_live_comparison_2usd:(()=>{const v=s.preLive2; if(!v)return null;let unreal=0,used=0;const open=Object.values(v.positions).map(p=>{const mark=s.lastPrice[p.coin]||p.avg;unreal+=p.qty*(mark-p.avg);used+=Math.abs(p.qty*mark)/LEVERAGE;return{...p,mark,unrealized:p.qty*(mark-p.avg),pending_delta_usd:Math.abs(p.targetDesired-p.qty)*mark};});return{mode:'SHADOW_VIRTUAL_ONLY',initial_usd:INITIAL,initial_margin_per_position:2,initial_notional_per_position:COMPARE_OPEN_NOTIONAL,equity_usd:v.cash+unreal,roi_pct:(v.cash+unreal)/INITIAL*100-100,realized_gross_usd:v.gross,fees_usd:v.fees,realized_net_usd:v.gross-v.fees,unrealized_usd:unreal,used_margin_usd:used,free_margin_usd:v.cash+unreal-used,turnover_usd:v.turnover,executed_orders:v.executed,deferred_add_events:v.deferredAdds,deferred_reduction_events:v.deferredReductions,blocked_margin_events:v.blockedMargin,closed:v.closed,win_rate_pct:v.closed?v.wins/v.closed*100:0,average_pending_delay_ms:v.delaySamples?v.delayMsTotal/v.delaySamples:null,positions:open,minimum_notional_usd:PRELIVE_ORDER_MIN,metadata_loaded:Object.keys(s.szDecimals||{}).length>0,events_processed:v.events,limitations:['Starts tracking from deployment if current session already exists; not a historical replay','Virtual-only, no slippage/funding, exchange acceptance unverified']};})(),pre_live_accumulation:(()=>{const v=s.preLive||newPreLive();let unreal=0,used=0;const open=Object.values(v.positions).map(p=>{const mark=s.lastPrice[p.coin]||p.avg;unreal+=p.qty*(mark-p.avg);used+=Math.abs(p.qty*mark)/LEVERAGE;return{...p,mark,unrealized:p.qty*(mark-p.avg),pending_delta_usd:Math.abs(p.targetDesired-p.qty)*mark};});return{mode:'SHADOW_VIRTUAL_ONLY',initial_usd:INITIAL,equity_usd:v.cash+unreal,roi_pct:(v.cash+unreal)/INITIAL*100-100,realized_gross_usd:v.gross,fees_usd:v.fees,realized_net_usd:v.gross-v.fees,unrealized_usd:unreal,used_margin_usd:used,free_margin_usd:v.cash+unreal-used,turnover_usd:v.turnover,executed_orders:v.executed,deferred_add_events:v.deferredAdds,deferred_reduction_events:v.deferredReductions,blocked_margin_events:v.blockedMargin,closed:v.closed,win_rate_pct:v.closed?v.wins/v.closed*100:0,average_pending_delay_ms:v.delaySamples?v.delayMsTotal/v.delaySamples:null,positions:open,minimum_notional_usd:PRELIVE_ORDER_MIN,metadata_loaded:Object.keys(s.szDecimals||{}).length>0,limitations:['Shadow execution uses target fill prices; slippage and funding are not modeled','Exchange size precision loaded from metadata; order acceptance not verified','Small residual full-close uses virtual reduce-only close assumption']};})(),pre_live_test:{virtual_only:true,starting_capital_usdc:INITIAL,leverage:LEVERAGE,maximum_theoretical_initial_exposure_usd:INITIAL*LEVERAGE,fixed_position_count_limit:null,exchange_minimum_order_notional_usd:MIN_NOTIONAL,exchange_order_execution_verified:false,existing_session_unchanged_until_new_session:true},fee_assumptions:{maker:MAKER_FEE,taker:TAKER_FEE},limitations:['Virtual fill at target fill price; own order execution is not proven','Original 1:1 ledger remains unrestricted; compare with pre_live_accumulation shadow for order-size restrictions','Funding, liquidation, price slippage and exchange precision rules not modeled','FAST RESUME skips old fills; virtual P/L and win rate are not continuous across marked gaps. Discontinuous virtual positions are archived without fabricated closes','Only contiguous previously audited target fills can be recovered; unknown gaps remain on hold and are never fabricated','Perpetual market only; spot fills are not included']};}

  // Read-only target position observer. Separate key: never mutates the virtual session.
  async targetPositions(){
    let c=targetPositionCache.get(this.storage);if(!c){c={nextAt:0};targetPositionCache.set(this.storage,c);}
    if(c.inFlight)return c.inFlight;
    const stale=(reason:string)=>{if(!c!.data)throw Error(reason);return {...c!.data,cached:true,stale:true,cache_error:reason};};
    if(Date.now()<c.nextAt)return c.error?stale(c.error):c.data?{...c.data,cached:true,stale:false}:stale('TARGET_CACHE_COOLDOWN');
    c.nextAt=Date.now()+60_000;
    c.inFlight=(async()=>{try{
      const session=await this.get();
      if((session?.fillRetryAfter||0)>Date.now()){c!.nextAt=Math.max(c!.nextAt,session!.fillRetryAfter!);throw Error('WATCHER_RATE_BACKOFF');}
      c!.data=await this.targetPositionsFresh();c!.error=undefined;return {...c!.data,cached:false,stale:false};
    }catch(e){c!.error=String(e);if(/HL_HTTP_429/.test(c!.error)){const retry=Number((e as any)?.retryMs);c!.nextAt=Math.max(c!.nextAt,Date.now()+watchRateDelayMs(1,retry));}return stale(c!.error);}finally{c!.inFlight=undefined;}})();
    return c.inFlight;
  }
  private async targetPositionsFresh(){
    const state:any=await this.info({type:'clearinghouseState',user:MC_WALLET},'TARGET_DASHBOARD');
    if(!Array.isArray(state?.assetPositions))throw Error('TARGET_INVALID_SNAPSHOT');
    const now=Date.now();
    const prior:Record<string,any>=(await this.storage.get('mcTargetPositionObserverV1'))||{};
    const next:Record<string,any>={};
    const rows:any[]=[];
    for(const entry of state.assetPositions||[]){
      const p=entry.position||{};const coin=String(p.coin||'');const qty=asNum(p.szi);
      if(!coin||Math.abs(qty)<EPS)continue;
      const avg=asNum(p.entryPx),mark=asNum(p.markPx)||asNum(p.positionValue)/Math.abs(qty)||avg;
      const value=Math.abs(asNum(p.positionValue))||Math.abs(qty*mark);
      const old=prior[coin];
      const changed=!!old&&(Math.abs(asNum(old.qty)-qty)>1e-9||Math.abs(asNum(old.avg)-avg)>1e-8);
      const firstSeen=old?.firstSeen||now;
      const lastChange=changed?now:(old?.lastChange||null);
      const changeCount=(old?.changeCount||0)+(changed?1:0);
      next[coin]={qty,avg,firstSeen,lastChange,changeCount};
      const lev=p.leverage||{};
      const recent=lastChange!=null&&now-lastChange<=5*60*1000;
      const active=lastChange!=null&&now-lastChange<=60*60*1000;
      rows.push({coin,direction:qty>0?'LONG':'SHORT',qty,entry:avg,mark,notional:value,leverage:asNum(lev.value),leverage_type:lev.type||null,margin:asNum(p.marginUsed),unrealized:asNum(p.unrealizedPnl),roe:asNum(p.returnOnEquity)*100,liquidation:p.liquidationPx==null?null:asNum(p.liquidationPx),first_seen:firstSeen,last_observed_change:lastChange,observed_change_count:changeCount,activity:recent&&changeCount>=3?'SCALPING CANDIDATE':active?'ACTIVE TRADING':'HELD / NO RECENT OBSERVED CHANGE'});
    }
    // Observer snapshots are independent from the trading session and do not create orders/fills.
    await this.storage.put('mcTargetPositionObserverV1',next);
    rows.sort((a,b)=>b.notional-a.notional);
    return {ok:true,mode:'TARGET_POSITIONS_READ_ONLY',wallet:MC_WALLET,observed_at:now,count:rows.length,positions:rows,note:'First seen is the first observer snapshot, NOT actual opening time. Activity is based only on changes observed by this endpoint; no historical trades are inferred. HELD means no recently observed change, not proof of long-term holding.'};
  }
  async events(limit:number){await this.tables();const s=await this.get();if(!s)return{ok:true,rows:[]};const r:any=await this.db.prepare('SELECT payload FROM mc_watch_events WHERE session_id=? ORDER BY at DESC LIMIT ?').bind(s.id,Math.max(1,Math.min(500,limit))).all();return{ok:true,rows:(r.results||[]).map((x:any)=>JSON.parse(x.payload))};}
  async closed(limit:number){await this.tables();const s=await this.get();if(!s)return{ok:true,rows:[]};const r:any=await this.db.prepare('SELECT coin,direction,opened,closed,entry,exit,gross,fees,net FROM mc_watch_closed WHERE session_id=? ORDER BY closed DESC LIMIT ?').bind(s.id,Math.max(1,Math.min(500,limit))).all();return{ok:true,rows:r.results||[]};}
  async route(path:string,method:string,url:URL){try{if(path==='/multi/start'&&method==='POST')return reply(await this.start());if(path==='/multi/stop'&&method==='POST')return reply(await this.stop());if(path==='/multi/new-session'&&method==='POST')return reply(await this.newSession());if(path==='/multi/status')return reply(await this.status());if(path==='/multi/target-positions')return reply(await this.targetPositions());if(path==='/multi/events')return reply(await this.events(Number(url.searchParams.get('limit')||200)));if(path==='/multi/mirror')return reply(await this.mirrorStatus(Number(url.searchParams.get('limit')||100)));if(path==='/multi/orders')return reply(await this.orders(Number(url.searchParams.get('limit')||100)));if(path==='/multi/closed')return reply(await this.closed(Number(url.searchParams.get('limit')||200)));return reply({ok:false,error:'NOT_FOUND'},404);}catch(e){return reply({ok:false,error:String(e)},503);}}
}

}

// ===== SOURCE: trader-watch.ts =====
namespace M_trader_watch {
  const MultiCoinEngine = M_multi_coin_watch.MultiCoinEngine;

// BTC TRADER WATCH V4.2 .— CLEAN FILL LEDGER + DETERMINISTIC REPLAY
// Cloudflare Durable Object: export class TraderWatch
// READ ONLY: this file neve.r submits an exchange order.
// Only BTC fills from the configured public wallet are tracked.

const TARGET = '0xbb160cb61e694570f9d570f9fcde7c61dd2143ad';
const INFO_URL = 'https://api.hyperliquid.xyz/info';
const WS_URL = 'wss://api.hyperliquid.xyz/ws';
const VERSION = 'BTC TRADER WATCH V4.7.6 AUTHORITATIVE OPEN ORDERS';
const EPS = 0.00000001;
const START_NOTIONAL_USD = 100;
const AUDIT_INTERVAL_MS = 60000;
const SNAPSHOT_INTERVAL_MS = 30000;
const ALARM_INTERVAL_MS = 10000;
const MAX_API_WINDOW_MS = 4 * 60 * 1000;
const MAX_RECENT = 100;

type Action = 'OPEN' | 'ADD' | 'PARTIAL_CLOSE' | 'CLOSE' | 'REVERSAL';
type Source = 'WS_LIVE' | 'API_BACKFILL';
type RawFill = {
  coin: string;
  tid: number | string;
  hash?: string;
  time: number;
  side: 'A' | 'B';
  startPosition: number | string;
  sz: number | string;
  px: number | string;
  oid?: number | string; crossed?: boolean; fee?: number | string;
};
type NormalFill = {
  id: string; at: number; receivedAt: number; source: Source;
  start: number; end: number; size: number; price: number;
  side: 'A' | 'B'; oid?: string; crossed?: boolean;
};
type Row = {
  id: string; at: number; receivedAt: number; source: Source;
  action: Action; start: number; end: number; size: number; price: number;
  targetSide: string; copyBefore: number; copyAfter: number;
  copied: boolean; reason: string;
};
type VirtualTrade = {id:string; at:number; action:Action; price:number; targetStart:number; targetEnd:number;
  beforeQty:number; afterQty:number; deltaQty:number; realizedUsd:number; feeUsd:number;
  equityUsd:number; cashUsd:number; usedMarginUsd:number; status:string};
type VirtualState = {startedAt:number; balanceUsd:number; initialBalanceUsd:number;
  qty:number; avgPrice:number; ratio:number; realizedUsd:number; feesUsd:number;
  closedTrades:number; wins:number; losses:number; positionRealizedUsd:number;
  positionFeesUsd:number; peakEquityUsd:number; maxDrawdownPct:number;
  lastMarkPrice:number; lastFillId:string|null; events:number; skipped:number;
  blockedAdds:number; rejectedOpens:number; recent:VirtualTrade[]};
const VIRTUAL_INITIAL_BALANCE = 50;
const VIRTUAL_MARGIN_PER_OPEN = 10;
const VIRTUAL_LEVERAGE = 5;
const VIRTUAL_OPEN_NOTIONAL = VIRTUAL_MARGIN_PER_OPEN * VIRTUAL_LEVERAGE;
// Assumed taker fee; this is a configurable simulation assumption, not a quoted live fee.
const VIRTUAL_TAKER_FEE_RATE = 0.00045;
const VIRTUAL_SLIPPAGE_BPS = 0; // 0 until live executable price evidence is available.
const VIRTUAL_MARGIN_BUFFER = 0.001;
function freshVirtual(): VirtualState { return {startedAt:Date.now(),balanceUsd:50,initialBalanceUsd:50,
 qty:0,avgPrice:0,ratio:0,realizedUsd:0,feesUsd:0,closedTrades:0,wins:0,losses:0,
 positionRealizedUsd:0,positionFeesUsd:0,peakEquityUsd:50,maxDrawdownPct:0,
 lastMarkPrice:0,lastFillId:null,events:0,skipped:0,blockedAdds:0,rejectedOpens:0,recent:[]}; }
// Independent V4.6.3 session. V4.6 ledger is preserved, never overwritten.
// The trader equity is an observed APPROXIMATION, not a verified live equity feed.
const V463_BALANCE = 5000;
const V463_TARGET_EQUITY_REFERENCE = 4450;
const V463_SCALE = V463_BALANCE / V463_TARGET_EQUITY_REFERENCE;
const V463_LEVERAGE = 5;
const V463_MIN_ORDER_USD = 10; // Conservative assumption: confirm current BTC venue rules before live use.
const V463_FEE = 0.00045;
type V463Phase = 'WAITING_FOR_NEW_POSITION' | 'TRACKING' | 'PAUSED_GAP';
type V463State = {
  sessionId: string; startedAt: number; phase: V463Phase; balance: number;
  qty: number; avg: number; targetQty: number; lastPrice: number;
  gross: number; fees: number; tradedNotional: number; peak: number; drawdown: number;
  positionGross: number; positionFees: number; positionId: number; positionStartedAt: number;
  completed: number; wins: number; losses: number; applied: number; skippedBackfill: number;
  duplicates: number; belowMinimum: number; marginRejected: number;
  reversalCount: number; opens: number; adds: number; partials: number; closes: number;
  gapCount: number; lastFillId: string | null; lastFillAt: number;
  pauseReason?: string; pausedAt?: number;
  recent: any[];
  positionEntryPrice?: number; positionInitialQty?: number; positionExitQty?: number;
  positionTurnover?: number; positionFeesOpen?: number; positionCloseCount?: number;
  closedPositions?: any[];
};
function freshV463(): V463State {
  const now=Date.now();
  return {sessionId:'V463-'+now,startedAt:now,phase:'WAITING_FOR_NEW_POSITION',
    balance:V463_BALANCE,qty:0,avg:0,targetQty:0,lastPrice:0,gross:0,fees:0,
    tradedNotional:0,peak:V463_BALANCE,drawdown:0,positionGross:0,positionFees:0,
    positionId:0,positionStartedAt:0,completed:0,wins:0,losses:0,applied:0,
    skippedBackfill:0,duplicates:0,belowMinimum:0,marginRejected:0,
    reversalCount:0,opens:0,adds:0,partials:0,closes:0,gapCount:0,
    lastFillId:null,lastFillAt:0,recent:[],closedPositions:[],positionEntryPrice:0,
    positionInitialQty:0,positionExitQty:0,positionTurnover:0,positionFeesOpen:0,positionCloseCount:0};
}
type Stats = {
  fills: number; copyActions: number; opens: number; adds: number;
  partials: number; closes: number; reversals: number;
  duplicates: number; gaps: number; apiRecovered: number; writeFailures: number;
};
type WatchState = {
  schema: 41; epoch: number; active: boolean; connected: boolean;
  baselineAt: number; baselineSigned: number | null;
  targetSigned: number | null; copySigned: number; ratio: number;
  copyEnabled: boolean; needsAudit: boolean;
  snapshotSigned: number | null; snapshotMismatch: number | null;
  lastFillAt: number; lastAuditAt: number; lastSnapshotAt: number;
  nextApiAt: number; nextSnapshotAt: number;
  lastError: string | null; stats: Stats; recent: Row[];
  auditCursor: number; ledgerCount: number; replayGap: boolean;
  snapshotRequestAt?: number; snapshotResponseAt?: number;
  snapshotAlignedTarget?: number | null; snapshotSyncStatus?: string;
  snapshotConfirmedMismatch?: boolean;
  pipelineSamples?: any[];
  pendingSnapshots?: {requestAt:number;responseAt:number;signed:number}[];
  lastVerifiedSnapshot?: {requestAt:number;responseAt:number;verifiedAt:number;
    exchangeSigned:number;ledgerSigned:number;delta:number;status:string} | null;
  lastSnapshotCheck?: {requestAt:number;responseAt:number;checkedAt:number;
    exchangeSigned:number;ledgerSigned:number|null;delta:number|null;status:string} | null;
  snapshotChecks?: {matched:number;mismatched:number;raced:number;pendingExpired:number};
  virtualV46?: VirtualState;
};

function fresh(): WatchState {
  return {
    schema: 41, epoch: Date.now(), active: false, connected: false,
    baselineAt: 0, baselineSigned: null, targetSigned: null,
    copySigned: 0, ratio: 0, copyEnabled: false, needsAudit: false,
    snapshotSigned: null, snapshotMismatch: null,
    lastFillAt: 0, lastAuditAt: 0, lastSnapshotAt: 0,
    nextApiAt: 0, nextSnapshotAt: 0, lastError: null,
    stats: { fills: 0, copyActions: 0, opens: 0, adds: 0,
      partials: 0, closes: 0, reversals: 0, duplicates: 0,
      gaps: 0, apiRecovered: 0, writeFailures: 0 },
    recent: [], auditCursor: 0, ledgerCount: 0, replayGap: false,
    snapshotRequestAt: 0, snapshotResponseAt: 0,
    snapshotAlignedTarget: null, snapshotSyncStatus: 'NOT_CHECKED',
    snapshotConfirmedMismatch: false,
    pendingSnapshots: [], lastVerifiedSnapshot: null, lastSnapshotCheck: null,
    snapshotChecks: {matched:0,mismatched:0,raced:0,pendingExpired:0},
  };
}
const same = (a: number, b: number) => Math.abs(a - b) <= EPS;
const direction = (n: number) => same(n, 0) ? 0 : n > 0 ? 1 : -1;
const sideName = (n: number) => n > EPS ? 'LONG' : n < -EPS ? 'SHORT' : 'FLAT';
const response = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body, null, 2), {
    status, headers: { 'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store' },
  });

function normalize(raw: RawFill, source: Source): NormalFill | null {
  if (raw?.coin !== 'BTC' || !['A', 'B'].includes(raw.side)) return null;
  const start = Number(raw.startPosition);
  const size = Number(raw.sz);
  const price = Number(raw.px);
  const at = Number(raw.time);
  if (![start, size, price, at].every(Number.isFinite) || size <= 0 || price <= 0 || at <= 0) return null;
  if (raw.tid === null || raw.tid === undefined) return null;
  const end = start + (raw.side === 'B' ? size : -size);
  return {
    id: 'BTC:' + String(raw.tid) + ':' + String(raw.hash || ''),
    at, receivedAt: Date.now(), source, start, end, size, price, side: raw.side,
    oid:raw.oid===undefined?undefined:String(raw.oid), crossed:raw.crossed,
  };
}
function actionOf(f: NormalFill): Action {
  const a = direction(f.start), b = direction(f.end);
  if (a === 0 && b !== 0) return 'OPEN';
  if (a !== 0 && b === 0) return 'CLOSE';
  if (a !== b) return 'REVERSAL';
  return Math.abs(f.end) > Math.abs(f.start) ? 'ADD' : 'PARTIAL_CLOSE';
}

export class TraderWatch {
  private s: WatchState = fresh();
  private ws: WebSocket | null = null;
  private processing: Promise<void> = Promise.resolve();
  private auditBusy = false;
  private databaseReady = false;
  private resetBusy = false;
  private readonly pipelineCap = 1200;
  private virtualReady = false;
  private makerReady = false;
  private maker: any = null;
  private observedOrders = new Map<string,any>();
  private v463Ready = false;
  private v463: V463State | null = null;
  private incrementalActions = 0;
  private recoveryReplays = 0;
  private recoveryReason: string | null = null;
  private appendReady = false;
  private queuedJobs = 0;
  private readonly diagnosticSince = Date.now();
  private recoveryRowsWritten = 0;
  private lastRecoveryMs: number | null = null;
  private recoveryPending = false;
  private enqueue(job: () => Promise<void>): Promise<void> {
    this.queuedJobs++;
    const next = this.processing.catch(() => {}).then(job);
    this.processing = next.catch(e => {
      this.s.lastError = 'INGEST_QUEUE: ' + String(e);
      this.s.needsAudit = true;
    }).finally(() => { this.queuedJobs--; });
    return next;
  }

  // Validate persisted projection once after a DO restart; do not rebuild history.
  private async verifyProjection(): Promise<void> {
    if (this.appendReady) return;
    await this.ensureDb();
    const counts: any = await this.env.DB.prepare(`SELECT
      (SELECT count(*) FROM trader_watch_v4_fills WHERE wallet=? AND epoch=?) AS fills,
      (SELECT count(*) FROM trader_watch_v4_actions WHERE wallet=? AND epoch=?) AS actions`)
      .bind(TARGET, this.s.epoch, TARGET, this.s.epoch).first();
    const fills = Number(counts?.fills || 0);
    const actions = Number(counts?.actions || 0);
    if (fills !== this.s.ledgerCount || actions !== fills || this.s.replayGap) {
      this.recoveryReason = `PERSISTED_PROJECTION_NOT_ALIGNED:fills=${fills},actions=${actions},checkpoint=${this.s.ledgerCount},gap=${this.s.replayGap}`;
      this.recoveryReplays++;
      await this.replay();
      if (this.s.replayGap) throw new Error('FILL_CHAIN_GAP_REQUIRES_AUDIT');
    }
    this.appendReady = true;
  }

  private async writeAction(row: Row): Promise<void> {
    await this.env.DB.prepare(`INSERT INTO trader_watch_v4_actions
      (wallet,epoch,fill_id,event_at,payload_json) VALUES (?,?,?,?,?)
      ON CONFLICT(wallet,epoch,fill_id) DO UPDATE SET payload_json=excluded.payload_json`)
      .bind(TARGET, this.s.epoch, row.id, row.at, JSON.stringify(row)).run();
  }

  private virtualEquity(v: VirtualState, mark:number): number {
    const unrealized = v.qty * (mark - v.avgPrice);
    return v.balanceUsd + unrealized;
  }
  private virtualUsedMargin(v: VirtualState, mark:number): number {
    return Math.abs(v.qty) * mark / VIRTUAL_LEVERAGE;
  }
  private virtualMark(v:VirtualState, px:number):void {
    if (!(px > 0)) return;
    v.lastMarkPrice=px;
    const eq=this.virtualEquity(v,px);
    v.peakEquityUsd=Math.max(v.peakEquityUsd,eq);
    if(v.peakEquityUsd>0) v.maxDrawdownPct=Math.max(v.maxDrawdownPct,100*(v.peakEquityUsd-eq)/v.peakEquityUsd);
  }
  private async ensureVirtual():Promise<void> {
    if(this.virtualReady) return;
    await this.ensureDb();
    await this.env.DB.prepare(`CREATE TABLE IF NOT EXISTS trader_watch_v46_virtual (
      wallet TEXT NOT NULL, epoch INTEGER NOT NULL, fill_id TEXT NOT NULL,
      event_at INTEGER NOT NULL, payload_json TEXT NOT NULL, state_json TEXT NOT NULL,
      PRIMARY KEY(wallet,epoch,fill_id))`).run();
    await this.env.DB.prepare(`CREATE INDEX IF NOT EXISTS trader_watch_v46_virtual_order
      ON trader_watch_v46_virtual(wallet,epoch,event_at)`).run();
    const last:any=await this.env.DB.prepare(`SELECT state_json FROM trader_watch_v46_virtual
      WHERE wallet=? AND epoch=? ORDER BY rowid DESC LIMIT 1`).bind(TARGET,this.s.epoch).first();
    if(last?.state_json) this.s.virtualV46=JSON.parse(last.state_json);
    else if(!this.s.virtualV46) this.s.virtualV46=freshVirtual();
    this.virtualReady=true;
  }
  private async virtualApply(f:NormalFill, action:Action):Promise<void> {
    await this.ensureVirtual();
    const v=this.s.virtualV46!;
    // The simulation starts with the NEXT new opening boundary, not with an
    // already-open position. API backfills older than activation cannot be executed.
    if(f.at < v.startedAt || f.source !== 'WS_LIVE') { v.skipped++; return; }
    if(v.lastFillId===f.id) return;
    const existing:any=await this.env.DB.prepare(`SELECT state_json FROM trader_watch_v46_virtual
      WHERE wallet=? AND epoch=? AND fill_id=?`).bind(TARGET,this.s.epoch,f.id).first();
    if(existing?.state_json) { this.s.virtualV46=JSON.parse(existing.state_json); return; }
    const before=v.qty;
    const executionPx=f.price*(1+(f.side==='B'?1:-1)*VIRTUAL_SLIPPAGE_BPS/10000);
    let status='APPLIED', delta=0, realized=0, fee=0;
    const close=(amount:number)=>{
      const q=Math.min(Math.abs(v.qty),amount);
      if(q<=EPS)return;
      const old=v.qty;
      const sign=Math.sign(old);
      const change=-sign*q;
      const profit=q*sign*(executionPx-v.avgPrice);
      const cost=q*executionPx*VIRTUAL_TAKER_FEE_RATE;
      v.balanceUsd+=profit-cost; v.realizedUsd+=profit;v.feesUsd+=cost;
      v.positionRealizedUsd+=profit;v.positionFeesUsd+=cost;
      realized+=profit;fee+=cost;delta+=change;
      v.qty+=change;
      if(Math.abs(v.qty)<EPS){
        const net=v.positionRealizedUsd-v.positionFeesUsd;
        v.closedTrades++;if(net>0)v.wins++;else if(net<0)v.losses++;
        v.qty=0;v.avgPrice=0;v.ratio=0;
        v.positionRealizedUsd=0;v.positionFeesUsd=0;
      }
    };
    const open=(signedQty:number, ratio:number)=>{
      const needed=Math.abs(signedQty)*executionPx/VIRTUAL_LEVERAGE;
      const openingFee=Math.abs(signedQty)*executionPx*VIRTUAL_TAKER_FEE_RATE;
      const free=v.balanceUsd+v.qty*(executionPx-v.avgPrice)-this.virtualUsedMargin(v,executionPx);
      if(needed+openingFee+VIRTUAL_MARGIN_BUFFER>free){
        if(Math.abs(v.qty)<EPS)v.rejectedOpens++;else v.blockedAdds++;
        status='INSUFFICIENT_VIRTUAL_MARGIN';return;
      }
      const oldAbs=Math.abs(v.qty),newAbs=Math.abs(signedQty);
      v.avgPrice=(oldAbs*v.avgPrice+newAbs*executionPx)/(oldAbs+newAbs);
      v.qty+=signedQty;delta+=signedQty;
      v.balanceUsd-=openingFee;v.feesUsd+=openingFee;v.positionFeesUsd+=openingFee;fee+=openingFee;
      v.ratio=ratio;
    };
    if(action==='OPEN'||action==='REVERSAL') {
      if(Math.abs(v.qty)>EPS)close(Math.abs(v.qty));
      if(Math.abs(v.qty)<EPS){
        const r=VIRTUAL_OPEN_NOTIONAL/(Math.abs(f.end)*executionPx);
        open(f.end*r,r);
      }
    } else if(Math.abs(v.qty)<EPS || Math.sign(v.qty)!==Math.sign(f.start)) {
      status='WAITING_FOR_FRESH_OPEN';
    } else if(action==='CLOSE')close(Math.abs(v.qty));
    else if(action==='PARTIAL_CLOSE') {
      const pct=Math.min(1,Math.abs(f.start-f.end)/Math.abs(f.start));
      close(Math.abs(v.qty)*pct);
    } else if(action==='ADD') {
      const pct=Math.abs(f.end-f.start)/Math.abs(f.start);
      open(v.qty*pct,v.ratio);
    }
    this.virtualMark(v,executionPx);
    v.lastFillId=f.id;v.events++;
    const ev:VirtualTrade={id:f.id,at:f.at,action,price:executionPx,targetStart:f.start,targetEnd:f.end,
      beforeQty:before,afterQty:v.qty,deltaQty:delta,realizedUsd:realized,feeUsd:fee,
      equityUsd:this.virtualEquity(v,executionPx),cashUsd:v.balanceUsd,
      usedMarginUsd:this.virtualUsedMargin(v,executionPx),status};
    v.recent.push(ev);v.recent=v.recent.slice(-100);
    await this.env.DB.prepare(`INSERT INTO trader_watch_v46_virtual
      (wallet,epoch,fill_id,event_at,payload_json,state_json) VALUES(?,?,?,?,?,?)
      ON CONFLICT(wallet,epoch,fill_id) DO NOTHING`)
      .bind(TARGET,this.s.epoch,f.id,f.at,JSON.stringify(ev),JSON.stringify(v)).run();
  }

  // V4.7.3: independent, persistent VIRTUAL limit-order mirror. No exchange orders.
  private readonly makerStrategy='VIRTUAL_RESTING_LIMIT_ORDER_MIRROR_V473';
  private async ensureMaker():Promise<void> {
    if(this.makerReady)return;
    await this.env.DB.prepare(`CREATE TABLE IF NOT EXISTS trader_watch_maker_sessions
      (wallet TEXT NOT NULL,session_id TEXT NOT NULL,started_at INTEGER NOT NULL,state_json TEXT NOT NULL,
      PRIMARY KEY(wallet,session_id))`).run();
    await this.env.DB.prepare(`CREATE TABLE IF NOT EXISTS trader_watch_maker_events
      (wallet TEXT NOT NULL,session_id TEXT NOT NULL,fill_id TEXT NOT NULL,event_at INTEGER NOT NULL,
      payload_json TEXT NOT NULL,PRIMARY KEY(wallet,session_id,fill_id))`).run();
    const row:any=await this.env.DB.prepare(`SELECT state_json FROM trader_watch_maker_sessions
      WHERE wallet=? ORDER BY started_at DESC LIMIT 1`).bind(TARGET).first();
    const previous=row?JSON.parse(row.state_json):null;
    // A new strategy must never mutate old proxy-session accounting.
    this.maker=previous?.strategy===this.makerStrategy?previous:this.freshMaker();
    this.observedOrders=new Map(Object.entries(this.maker.orders||{}));
    if(!previous||previous.strategy!==this.makerStrategy)await this.persistMaker();
    this.makerReady=true;
  }
  private freshMaker():any {const now=Date.now();return {
    session_id:'LIMIT-'+now,started_at:now,strategy:this.makerStrategy,
    phase:'WAITING_FOR_NEW_POSITION',balance:5000,qty:0,avg:0,gross:0,fees:0,
    turnover:0,last_price:0,events:0,eligible:0,position_id:0,
    closed_positions:0,wins:0,losses:0,position_gross:0,position_fees:0,
    target_last:0,last_event_at:0,orders:{},order_events:[],recent:[],
    order_created:0,order_changed:0,order_cancelled:0,order_filled:0,
    skipped_unknown_order:0,skipped_before_observed:0,skipped_limit:0,
    skipped_not_maker:0,skipped_min:0,skipped_margin:0,skipped_wait:0,
    skipped_backfill:0,duplicate:0,partial_fills:0,filled_qty:0,
    target_fill_qty:0,missed_qty:0,unfilled_order_qty:0,confidence:'TARGET_FILL_CONDITIONAL',
    warning:'Virtual limit fills use target execution as a liquidity proxy; our queue priority is unknown.'};}
  private async persistMaker():Promise<void> {const v=this.maker;
    v.orders=Object.fromEntries(this.observedOrders);
    await this.env.DB.prepare(`INSERT INTO trader_watch_maker_sessions
      (wallet,session_id,started_at,state_json) VALUES(?,?,?,?)
      ON CONFLICT(wallet,session_id) DO UPDATE SET state_json=excluded.state_json`)
      .bind(TARGET,v.session_id,v.started_at,JSON.stringify(v)).run();}
  private orderLifecycle:any[]=[];
  private orderStats={opened:0,updated:0,cancelled:0,filled:0,resting:0,unknown:0};
  private async recordOrder(o:any,status:string,source:string,at=Date.now()):Promise<void> {
    if(o?.coin!=='BTC'||o?.oid===undefined||o?.oid===null)return;
    await this.ensureMaker();
    const v=this.maker,oid=String(o.oid),old=this.observedOrders.get(oid);
    const normalized=String(status||'open').toLowerCase();
    const terminal=['canceled','cancelled','filled','rejected','margincanceled','selftradecanceled',
      'reduceonlycanceled','ioccancelrejected','ioccancel','postonlycanceled','postonlyrejected'].includes(normalized)
      || normalized.endsWith('rejected') || normalized.endsWith('canceled') || normalized.endsWith('cancelled');
    const side=o.side??old?.side;
    const price=Number(o.limitPx??old?.price);
    const sz=Number(o.sz??old?.size);
    if(side!=='A'&&side!=='B')return;
    if(!Number.isFinite(price)||price<=0||!Number.isFinite(sz)||sz<0)return;
    const exchangeTime=Number(o.timestamp)||at;
    // REST snapshots can arrive after a WS terminal update: never resurrect the same OID.
    // WS duplicate opens are harmless; a terminal OID is immutable for this session.
    if(old&&!old.active){
      if(!terminal){v.stale_order_updates=(v.stale_order_updates||0)+1;return;}
      if(old.status===normalized)return;
    }
    if(old&&source==='REST_OPEN_ORDERS'&&old.source==='WS_ORDER_UPDATES'&&
       old.lastSeen>at){v.stale_order_updates=(v.stale_order_updates||0)+1;return;}
    const firstSeen=old?.observedAt??at;
    const remaining=old?old.remaining:sz*V463_SCALE;
    const row={oid,side,price,size:sz,remaining,observedAt:firstSeen,
      exchangePlacedAt:old?.exchangePlacedAt??exchangeTime,
      status:normalized,active:!terminal,lastSeen:at,source,
      virtualPlacedAt:old?.virtualPlacedAt??at,filled:old?.filled??0};
    if(old&&(old.price!==price||old.size!==sz)){
      // Remaining size from the exchange is not the original parent order size.
      // Never recreate already-filled virtual quantity on a partial-fill update.
      row.remaining=Math.min(Math.max(0,old.remaining),Math.max(0,sz*V463_SCALE));
      if(old.price!==price)row.virtualPlacedAt=at;
      v.order_changed++;
    }
    if(!old){v.order_created++;this.orderStats.opened++;}
    else this.orderStats.updated++;
    if(terminal){row.active=false;
      if(normalized.includes('cancel')){v.order_cancelled++;this.orderStats.cancelled++;}
      if(normalized==='filled'){v.order_filled++;this.orderStats.filled++;}
    }
    this.observedOrders.set(oid,row);
    const event={oid,at,status:normalized,source,side,price,remaining:row.remaining,active:row.active};
    v.order_events.unshift(event);v.order_events=v.order_events.slice(0,80);
    this.orderLifecycle.unshift(event);this.orderLifecycle=this.orderLifecycle.slice(0,100);
    if(this.observedOrders.size>1200){for(const [key,val] of this.observedOrders){
      if(this.observedOrders.size<=1000)break;if(!val.active)this.observedOrders.delete(key);}}
    await this.persistMaker();
  }
  // V4.7.6: a successful, complete REST snapshot is the authority for which
  // OIDs are currently resting. Two consecutive misses protect against races.
  // Historical order rows, fills, session, and P/L remain untouched.
  private async seedMakerOrders():Promise<void> {
    const requestStartedAt=Date.now();
    const rows=await this.info({type:'frontendOpenOrders',user:TARGET});
    if(!Array.isArray(rows))throw Error('MAKER_OPEN_ORDERS_SNAPSHOT_INVALID');
    // Do not reconcile from an invalid/partial-looking payload.
    if(rows.some((o:any)=>!o||typeof o!=='object'||o.oid===undefined||
      typeof o.coin!=='string'))throw Error('MAKER_OPEN_ORDERS_SNAPSHOT_MALFORMED');
    await this.ensureMaker();
    const now=Date.now(),present=new Set<string>();
    for(const o of rows){if(o.coin!=='BTC')continue;
      present.add(String(o.oid));
      await this.recordOrder(o,'open','REST_OPEN_ORDERS',now);
      const row=this.observedOrders.get(String(o.oid));
      if(row){row.snapshotMissingCount=0;row.snapshotMissingSince=0;}
    }
    this.orderStats.resting=present.size;
    const v=this.maker;
    v.target_active_orders=present.size;
    v.last_open_orders_snapshot_at=now;
    v.open_orders_snapshot_successes=(v.open_orders_snapshot_successes||0)+1;
    let confirmed=0,pending=0;
    for(const [oid,o] of this.observedOrders){
      if(!o.active||present.has(oid))continue;
      // A newer WS event can legitimately outrun an in-flight REST snapshot.
      if(o.lastSeen>requestStartedAt)continue;
      o.snapshotMissingCount=(o.snapshotMissingCount||0)+1;
      o.snapshotMissingSince=o.snapshotMissingSince||now;
      if(o.snapshotMissingCount<2){pending++;continue;}
      o.active=false;o.status='not_in_target_open_orders';o.lastSeen=now;
      o.source='REST_OPEN_ORDERS_RECONCILIATION';
      v.snapshot_closed_orders=(v.snapshot_closed_orders||0)+1;
      confirmed++;
      const event={oid,at:now,status:o.status,source:o.source,
        side:o.side,price:o.price,remaining:o.remaining,active:false};
      v.order_events.unshift(event);v.order_events=v.order_events.slice(0,80);
      this.orderLifecycle.unshift(event);this.orderLifecycle=this.orderLifecycle.slice(0,100);
    }
    v.snapshot_last_closed=confirmed;
    v.snapshot_pending_missing=pending;
    v.virtual_active_after_snapshot=Array.from(this.observedOrders.values()).filter((o:any)=>o.active).length;
    await this.persistMaker();
  }
  private async ingestMakerOrderUpdates(payload:any):Promise<void> {
    const rows=Array.isArray(payload)?payload:Array.isArray(payload?.orders)?payload.orders:[];
    for(const item of rows){const o=item?.order||item;
      await this.recordOrder(o,String(item?.status||'open'),'WS_ORDER_UPDATES');}
  }
  private async applyMaker(f:NormalFill):Promise<void> {
    await this.ensureMaker();const v=this.maker;
    if(f.source!=='WS_LIVE'){v.skipped_backfill++;return;}
    const exists:any=await this.env.DB.prepare(`SELECT fill_id FROM trader_watch_maker_events
      WHERE wallet=? AND session_id=? AND fill_id=?`).bind(TARGET,v.session_id,f.id).first();
    if(exists){v.duplicate++;return;}
    const o=f.oid?this.observedOrders.get(f.oid):undefined;
    const price=f.price,fillSide=f.side==='B'?1:-1;
    const boundary=(direction(f.start)===0&&direction(f.end)!==0)||
      (direction(f.start)!==0&&direction(f.end)!==0&&direction(f.start)!==direction(f.end));
    let status='UNMATCHED',executed=0,fee=0,realized=0,filled=0;
    v.target_fill_qty+=f.size*V463_SCALE;
    if(!o){status='NO_VIRTUAL_LIMIT_ORDER';v.skipped_unknown_order++;}
    else if(!o.active&&!(o.status==='filled'&&f.at<=o.lastSeen&&o.remaining>EPS)){
      status='ORDER_TERMINAL_NOT_RESTING';v.skipped_before_observed++;}
    else if(o.virtualPlacedAt>f.receivedAt||o.exchangePlacedAt>f.at){
      status='ORDER_NOT_RESTING_AT_FILL';v.skipped_before_observed++;}
    else if(o.side!==f.side||(fillSide===1&&price>o.price+0.01)||
      (fillSide===-1&&price<o.price-0.01)){
      status='PRICE_OR_SIDE_MISMATCH';v.skipped_limit++;}
    else if(f.crossed!==false){status='TARGET_FILL_NOT_VERIFIED_MAKER';v.skipped_not_maker++;}
    else if(v.phase==='WAITING_FOR_NEW_POSITION'&&!boundary){
      status='WAIT_NEW_POSITION_BOUNDARY';v.skipped_wait++;}
    else {
      // Conditional virtual fill: target maker fill supplies evidence of traded liquidity.
      // This is NOT proof that our later-arriving order would have queue priority.
      const qty=Math.min(Math.max(0,o.remaining),f.size*V463_SCALE);
      if(qty<=EPS){status='ORDER_EXHAUSTED';v.skipped_exhausted=(v.skipped_exhausted||0)+1;}
      else if(qty*price<10){status='BELOW_MIN_ORDER_NOTIONAL';v.skipped_min++;}
      else {
        const delta=fillSide*qty,before=v.qty,oldSign=direction(before);
        const avgBefore=v.avg,balanceBefore=v.balance,positionBefore=v.position_id;
        const closing=oldSign!==0&&oldSign!==fillSide;
        const closeQty=closing?Math.min(Math.abs(before),qty):0;
        const openQty=qty-closeQty;
        const after=before+delta;
        const unrealized=before*(price-v.avg);
        const equity=v.balance+unrealized;
        const projectedMargin=Math.abs(after)*price/5;
        const proposedFee=qty*price*0.00015;
        const proposedGross=closeQty*oldSign*(price-v.avg);
        if(projectedMargin>equity+proposedGross-proposedFee+1e-8){
          status='INSUFFICIENT_VIRTUAL_MARGIN';v.skipped_margin++;}
        else {
          if(v.phase==='WAITING_FOR_NEW_POSITION')v.phase='TRACKING';
          realized=proposedGross;fee=proposedFee;executed=qty*price;filled=qty;
          v.balance+=realized-fee;v.gross+=realized;v.fees+=fee;
          v.position_gross+=realized;v.turnover+=executed;
          const remaining=before-oldSign*closeQty;
          if(openQty>EPS){v.avg=(Math.abs(remaining)>EPS&&direction(remaining)===fillSide)?
            (Math.abs(remaining)*v.avg+openQty*price)/(Math.abs(remaining)+openQty):price;}
          else if(Math.abs(remaining)<EPS)v.avg=0;
          v.qty=Math.abs(after)<EPS?0:after;
          if(oldSign!==0&&(direction(v.qty)===0||direction(v.qty)!==oldSign)){
            const closingFee=closeQty*price*0.00015;
            v.position_fees+=closingFee;
            const net=v.position_gross-v.position_fees;
            v.closed_positions++;if(net>0)v.wins++;else if(net<0)v.losses++;
            v.position_gross=0;v.position_fees=openQty*price*0.00015;
            if(direction(v.qty)!==0)v.position_id++;
          }else{
            if(oldSign===0&&direction(v.qty)!==0)v.position_id++;
            v.position_fees+=fee;
          }
          o.remaining=Math.max(0,o.remaining-qty);o.filled+=qty;
          v.eligible++;v.filled_qty+=qty;
          v.last_execution_audit={fill_id:f.id,oid:f.oid,at:f.at,position_id_before:positionBefore,
            position_id_after:v.position_id,qty_before:before,qty_after:v.qty,
            avg_entry_before:avgBefore,avg_entry_after:v.avg,close_qty:closeQty,open_qty:openQty,
            gross_realized:realized,fee,net_realized:realized-fee,balance_before:balanceBefore,
            balance_after:v.balance,check_delta:v.balance-(balanceBefore+realized-fee)};
          if(o.remaining>EPS)v.partial_fills++;
          status='VIRTUAL_LIMIT_FILL_CONDITIONAL';
        }
      }
    }
    v.missed_qty+=Math.max(0,f.size*V463_SCALE-filled);
    v.events++;v.last_event_at=f.at;v.last_price=price;v.target_last=f.end;
    const event={id:f.id,at:f.at,oid:f.oid,status,side:f.side,
      limit_price:o?.price??null,target_fill_price:price,target_fill_qty:f.size,
      virtual_order_remaining:o?.remaining??null,virtual_fill_qty:filled,
      target_crossed:f.crossed??null,executed_notional_usd:executed,
      maker_fee_usd:fee,gross_realized_usd:realized,net_realized_delta_usd:realized-fee,
      copy_qty_btc:v.qty,position_id:v.position_id,
      execution_audit:filled>0?v.last_execution_audit:null,
      caveat:'Target maker fill does not prove copy queue fill.'};
    v.recent.unshift(event);v.recent=v.recent.slice(0,70);
    await this.env.DB.prepare(`INSERT OR IGNORE INTO trader_watch_maker_events
      (wallet,session_id,fill_id,event_at,payload_json) VALUES(?,?,?,?,?)`)
      .bind(TARGET,v.session_id,f.id,f.at,JSON.stringify(event)).run();
    await this.persistMaker();
  }
  private async makerReport():Promise<any> {
    await this.ensureMaker();const v=this.maker;
    const mark=v.last_price||v.avg||0;
    const unrealized=v.qty*(mark-v.avg),equity=v.balance+unrealized;
    const usedMargin=Math.abs(v.qty)*mark/5,freeEquity=equity-usedMargin;
    const active=[...this.observedOrders.values()].filter((o:any)=>o.active&&o.remaining>EPS);
    const buyQty=active.filter((o:any)=>o.side==='B').reduce((a:number,o:any)=>a+o.remaining,0);
    const sellQty=active.filter((o:any)=>o.side==='A').reduce((a:number,o:any)=>a+o.remaining,0);
    const buyExposure=Math.abs(v.qty+buyQty)*mark/5;
    const sellExposure=Math.abs(v.qty-sellQty)*mark/5;
    // Stress estimate: both directions are alternative scenarios, not additive reservations.
    const stressedMargin=Math.max(usedMargin,buyExposure,sellExposure);
    const reserve=Math.max(0,stressedMargin-usedMargin);
    const afterReserve=equity-stressedMargin;
    // Recompute reconciliation from the immutable per-fill event ledger. Older
    // V4.7.4 counters can differ after restarts; never rewrite historical P/L.
    const ledger:any=await this.env.DB.prepare(`SELECT
      count(*) AS n,
      sum(CAST(json_extract(payload_json,'$.target_fill_qty') AS REAL)) AS target_qty,
      sum(CAST(json_extract(payload_json,'$.virtual_fill_qty') AS REAL)) AS virtual_qty
      FROM trader_watch_maker_events WHERE wallet=? AND session_id=?`)
      .bind(TARGET,v.session_id).first();
    const ledgerTarget=Number(ledger?.target_qty||0)*V463_SCALE;
    const ledgerVirtual=Number(ledger?.virtual_qty||0);
    const ledgerMissing=Math.max(0,ledgerTarget-ledgerVirtual);
    const targetMinusVirtual=v.target_fill_qty-v.filled_qty;
    const quantityDelta=ledgerTarget-ledgerVirtual-ledgerMissing;
    const ledgerMatchesCounters=Math.abs(ledgerTarget-v.target_fill_qty)<1e-7 &&
      Math.abs(ledgerVirtual-v.filled_qty)<1e-7;
    return {ok:true,version:VERSION,mode:'VIRTUAL_ONLY_NO_REAL_ORDERS',
      strategy:this.makerStrategy,session_id:v.session_id,phase:v.phase,
      initial_balance_usd:5000,leverage:5,copy_scale:V463_SCALE,
      maker_fee_assumption:0.00015,
      execution_basis:'TARGET_MAKER_FILL_CONDITIONAL_LIMIT_MIRROR_NOT_QUEUE_PROVEN',
      active_virtual_limit_orders:active.length,
      target_active_orders_last_rest_snapshot:v.target_active_orders??null,
      last_open_orders_snapshot_at:v.last_open_orders_snapshot_at??null,
      open_orders_snapshot_successes:v.open_orders_snapshot_successes||0,
      snapshot_closed_stale_orders_total:v.snapshot_closed_orders||0,
      snapshot_closed_stale_orders_last:v.snapshot_last_closed||0,
      snapshot_pending_missing_confirmation:v.snapshot_pending_missing||0,
      active_order_count_delta_to_snapshot:v.target_active_orders==null?null:active.length-v.target_active_orders,
      virtual_limit_orders:active.slice(0,30).map((o:any)=>({oid:o.oid,side:o.side,
        limit_price:o.price,remaining_btc:o.remaining,placed_at:o.virtualPlacedAt})),
      observed_order_count:this.observedOrders.size,
      order_lifecycle_counts:{created:v.order_created,changed:v.order_changed,
        cancelled:v.order_cancelled,filled:v.order_filled,partial_fills:v.partial_fills},
      order_lifecycle_recent:v.order_events.slice(0,30),
      balance_usd:v.balance,equity_usd:equity,roi_pct:(equity/5000-1)*100,
      used_margin_usd:usedMargin,free_equity_usd:freeEquity,
      available_balance_usd:freeEquity,
      reserved_limit_margin_usd:reserve,free_after_limit_reserve_usd:afterReserve,
      margin_if_all_buys_fill_usd:buyExposure,margin_if_all_sells_fill_usd:sellExposure,
      pending_buy_btc:buyQty,pending_sell_btc:sellQty,
      pending_order_margin_model:'WORST_DIRECTION_STRESS_ONLY_NOT_RESERVED_BALANCE',
      stress_margin_if_all_orders_fill_usd:stressedMargin,
      pending_order_capacity_warning:afterReserve<0?'ACTIVE_LIMIT_ORDERS_EXCEED_VIRTUAL_MARGIN_CAPACITY':null,
      capital_utilization_pct:equity>0?100*usedMargin/equity:null,
      realized_gross_usd:v.gross,fees_usd:v.fees,net_realized_usd:v.gross-v.fees,
      unrealized_usd:unrealized,position_btc:v.qty,average_entry_price:v.avg,
      last_fill_price_proxy:mark,turnover_usd:v.turnover,
      completed_positions:v.closed_positions,wins:v.wins,losses:v.losses,
      win_rate_pct:v.closed_positions?100*v.wins/v.closed_positions:null,
      counts:{processed:v.events,eligible_maker_fills:v.eligible,
        skipped_unobserved_order:v.skipped_unknown_order,
        skipped_taker_or_unknown:v.skipped_not_maker,
        skipped_before_order:v.skipped_before_observed,
        skipped_price:v.skipped_limit,skipped_minimum:v.skipped_min,
        skipped_margin:v.skipped_margin,waiting_for_boundary:v.skipped_wait,
        skipped_backfill:v.skipped_backfill,duplicate:v.duplicate},
      target_fill_qty_btc:v.target_fill_qty,virtual_filled_qty_btc:v.filled_qty,
      missing_fill_qty_btc:ledgerMissing,
      historical_missing_counter_btc:v.missed_qty,
      ledger_target_fill_qty_btc:ledgerTarget,ledger_virtual_filled_qty_btc:ledgerVirtual,
      ledger_events:Number(ledger?.n||0),
      ledger_matches_historical_counters:ledgerMatchesCounters,
      target_minus_virtual_fill_qty_btc:targetMinusVirtual,
      fill_quantity_reconciliation_delta_btc:quantityDelta,
      fill_quantity_reconciled:Math.abs(quantityDelta)<1e-7 && ledgerMatchesCounters,
      target_position_scaled_btc:v.target_last*V463_SCALE,
      position_divergence_btc:v.qty-v.target_last*V463_SCALE,
      skipped_exhausted_orders:v.skipped_exhausted||0,
      stale_order_updates_ignored:v.stale_order_updates||0,
      last_execution_audit:v.last_execution_audit||null,
      reconciliation_delta_usd:v.balance-(5000+v.gross-v.fees),
      recent_events:v.recent,
      limitations:['Available balance excludes only used position margin; pending LIMIT exposure is stress-only.',
        'Historical reconciliation counters may differ from immutable D1 event sums; no historical P/L is rewritten.',
        'Virtual LIMIT orders are created at first observed order update/snapshot.',
        'Fill requires matching target maker fill, price, side and virtual resting quantity.',
        'A target fill does NOT guarantee our copy order would fill: no queue-position or order-book replay.',
        'Late updates, disconnected periods and unknown order priority can materially bias ROI.',
        'Pending margin is a worst-direction stress estimate, not a proven exchange reserve.',
        'Previous maker-proxy and V4.6.5 sessions are preserved in D1.'],trading_enabled:false};
  }

  private v463Equity(v:V463State,price:number):number {
    return v.balance + v.qty*(price-v.avg);
  }
  private v463Margin(v:V463State,price:number):number {
    return Math.abs(v.qty)*price/V463_LEVERAGE;
  }
  private v463Mark(v:V463State,price:number):void {
    if(price<=0)return;
    v.lastPrice=price;
    const eq=this.v463Equity(v,price);
    v.peak=Math.max(eq,v.peak);
    if(v.peak>0)v.drawdown=Math.max(v.drawdown,100*(v.peak-eq)/v.peak);
  }
  private async ensureV463():Promise<void> {
    if(this.v463Ready)return;
    await this.ensureDb();
    await this.env.DB.prepare(`CREATE TABLE IF NOT EXISTS trader_watch_v463_sessions (
      wallet TEXT NOT NULL, session_id TEXT NOT NULL, created_at INTEGER NOT NULL,
      state_json TEXT NOT NULL, PRIMARY KEY(wallet,session_id))`).run();
    await this.env.DB.prepare(`CREATE TABLE IF NOT EXISTS trader_watch_v463_events (
      wallet TEXT NOT NULL, session_id TEXT NOT NULL, fill_id TEXT NOT NULL,
      event_at INTEGER NOT NULL, payload_json TEXT NOT NULL,
      PRIMARY KEY(wallet,session_id,fill_id))`).run();
    await this.env.DB.prepare(`CREATE INDEX IF NOT EXISTS trader_watch_v463_events_order
      ON trader_watch_v463_events(wallet,session_id,event_at)`).run();
    const last:any=await this.env.DB.prepare(`SELECT state_json FROM trader_watch_v463_sessions
      WHERE wallet=? ORDER BY created_at DESC LIMIT 1`).bind(TARGET).first();
    this.v463=last?.state_json?JSON.parse(last.state_json):freshV463();
    if(!last)await this.persistV463(this.v463);
    this.v463Ready=true;
  }
  private async persistV463(v:V463State):Promise<void> {
    await this.env.DB.prepare(`INSERT INTO trader_watch_v463_sessions
      (wallet,session_id,created_at,state_json) VALUES(?,?,?,?)
      ON CONFLICT(wallet,session_id) DO UPDATE SET state_json=excluded.state_json`)
      .bind(TARGET,v.sessionId,v.startedAt,JSON.stringify(v)).run();
  }
  // Preserve all prior V4/V4.6 data. This endpoint creates only a new virtual session.
  private async newV463():Promise<any> {
    await this.ensureV463();
    const v=freshV463();
    await this.persistV463(v);
    this.v463=v;
    return this.v463Report();
  }
  private async applyV463(f:NormalFill,action:Action):Promise<void> {
    await this.ensureV463();
    const current=this.v463!;
    if(f.at<current.startedAt)return;
    // Only fresh live WS fills may change simulated money. Backfill is never
    // retrospectively executed; a recovered missing live fill pauses accuracy.
    if(f.source!=='WS_LIVE') {
      current.skippedBackfill++;
      if(current.phase==='TRACKING') {current.phase='PAUSED_GAP';current.gapCount++;
        current.pauseReason='MISSING_LIVE_FILL_RECOVERED_BY_API:'+f.id;current.pausedAt=Date.now();}
      await this.persistV463(current);
      return;
    }
    const already:any=await this.env.DB.prepare(`SELECT fill_id FROM trader_watch_v463_events
      WHERE wallet=? AND session_id=? AND fill_id=?`)
      .bind(TARGET,current.sessionId,f.id).first();
    if(already){current.duplicates++;return;}
    // A cloned state avoids updating in-memory equity before durable persistence.
    const v:V463State=JSON.parse(JSON.stringify(current));
    let status='APPLIED',gross=0,fee=0,executed=0;
    let closeAudit:any=null; let completedPosition:any=null;
    const price=f.price;
    const startSide=direction(f.start),endSide=direction(f.end);
    const boundary=(startSide===0&&endSide!==0)||(startSide!==0&&endSide!==0&&startSide!==endSide);
    if(v.phase==='WAITING_FOR_NEW_POSITION') {
      if(!boundary){status='WAITING_FOR_NEW_POSITION';}
      else {
        // First live boundary is an entirely new position. Do NOT copy the
        // closing leg of a reversal that predates the session.
        const desired=f.end*V463_SCALE;
        const notional=Math.abs(desired)*price;
        if(notional<V463_MIN_ORDER_USD)status='NEW_OPEN_BELOW_MINIMUM_WAIT';
        else if(notional/V463_LEVERAGE+notional*V463_FEE>v.balance)status='NEW_OPEN_MARGIN_WAIT';
        else {
          v.phase='TRACKING';v.positionId++;v.positionStartedAt=f.at;
          v.qty=desired;v.targetQty=desired;v.avg=price;
          executed=notional;fee=notional*V463_FEE;
          v.balance-=fee;v.fees+=fee;v.positionFees=fee;
          v.positionEntryPrice=price;v.positionInitialQty=desired;
          v.positionExitQty=0;v.positionTurnover=notional;v.positionFeesOpen=fee;v.positionCloseCount=0;
          v.tradedNotional+=notional;v.opens++;
          status='NEW_POSITION_STARTED';
        }
      }
    } else if(v.phase==='PAUSED_GAP')status='PAUSED_GAP_REQUIRES_NEW_SESSION';
    else {
      // A true boundary is detected from signed quantities, NOT UI labels.
      // Position sizing is anchored to target equity ratio, and tiny fills
      // accumulate until the difference becomes exchange-executable.
      const desired=f.end*V463_SCALE;
      const diff=desired-v.qty;
      const crossing=direction(v.qty)!==0&&direction(desired)!==0&&direction(v.qty)!==direction(desired);
      const fullClose=endSide===0;
      const sameSide=direction(v.qty)===direction(desired)&&direction(desired)!==0;
      if(Math.abs(diff)*price<V463_MIN_ORDER_USD && !fullClose && !crossing){
        status='DEFERRED_BELOW_MIN_NOTIONAL';v.belowMinimum++;
      } else {
        const oldQty=v.qty;
        const oldSign=direction(oldQty);
        const closing=oldSign!==0 && (fullClose||crossing||!sameSide||Math.abs(desired)<Math.abs(oldQty));
        // A full close must settle the ACTUAL simulated remainder, including
        // accumulated sub-minimum deviations; never silently zero residual BTC.
        const closeQty=closing?(fullClose||crossing?Math.abs(oldQty):Math.min(Math.abs(oldQty),Math.abs(diff))):0;
        const openQty=crossing?Math.abs(desired):closing?0:Math.abs(diff);
        const closeNotional=closeQty*price;
        const openNotional=openQty*price;
        const oldEq=this.v463Equity(v,price);
        const oldMargin=this.v463Margin(v,price);
        const released=closeNotional/V463_LEVERAGE;
        const required=openNotional/V463_LEVERAGE;
        const operationFee=(closeNotional+openNotional)*V463_FEE;
        if(required>oldEq-oldMargin+released-operationFee+1e-7){
          status='MARGIN_REJECTED';v.marginRejected++;
          // Stop claiming exact copying after an unfilled target ADD.
          v.phase='PAUSED_GAP';v.gapCount++;
          v.pauseReason='INSUFFICIENT_MARGIN_AT_FILL:'+f.id;v.pausedAt=Date.now();
        } else {
          if(closeQty>0){
            const avgBefore=v.avg;
            const profit=closeQty*oldSign*(price-avgBefore);
            closeAudit={side:sideName(oldQty),closed_btc:closeQty,average_entry_price:avgBefore,
              exit_price:price,price_difference_signed:oldSign*(price-avgBefore),
              realized_gross_usd:profit,close_fee_usd:closeNotional*V463_FEE,
              formula:'closed_btc * side_sign * (exit_price - average_entry_price)'};
            v.positionExitQty=(v.positionExitQty||0)+closeQty;
            v.positionCloseCount=(v.positionCloseCount||0)+1;
            gross+=profit;v.balance+=profit;v.gross+=profit;v.positionGross+=profit;
            v.qty-=oldSign*closeQty;
          }
          if(openQty>0){
            const newSign=direction(desired);
            const signedOpen=newSign*openQty;
            const oldAbs=Math.abs(v.qty);
            v.avg=oldAbs>EPS?(oldAbs*v.avg+openQty*price)/(oldAbs+openQty):price;
            v.qty+=signedOpen;
          }
          // Fee is charged on actual simulated executed BTC, once per fill.
          executed=closeNotional+openNotional;
          fee=operationFee;
          v.balance-=fee;v.fees+=fee;
          // On reversal, the opening fee belongs to the NEXT position.
          v.positionFees+=crossing?closeNotional*V463_FEE:fee;
          v.tradedNotional+=executed;
          v.positionTurnover=(v.positionTurnover||0)+closeNotional+(crossing?0:openNotional);
          v.targetQty=desired;
          if(crossing||fullClose||Math.abs(v.qty)<EPS){
            const net=v.positionGross-v.positionFees;
            completedPosition={position_id:v.positionId,started_at:v.positionStartedAt,
              ended_at:f.at,side:sideName(oldQty),initial_entry_price:v.positionEntryPrice||null,
              initial_qty_btc:v.positionInitialQty||null,final_average_entry_price:closeAudit?.average_entry_price??null,
              last_exit_price:price,closed_qty_btc:v.positionExitQty||0,
              close_operations:v.positionCloseCount||0,
              traded_notional_usd:v.positionTurnover||0,
              gross_realized_usd:v.positionGross,fees_usd:v.positionFees,net_realized_usd:net,
              gross_result:Math.abs(v.positionGross)<1e-9?'FLAT':v.positionGross>0?'WIN':'LOSS',
              net_result:Math.abs(net)<1e-9?'FLAT':net>0?'WIN':'LOSS',
              exit_reason:crossing?'REVERSAL':'CLOSE'};
            v.closedPositions=[...(v.closedPositions||[]),completedPosition].slice(-100);
            v.completed++;if(net>0)v.wins++;else if(net<0)v.losses++;
            if(crossing)v.reversalCount++;else v.closes++;
            v.positionGross=0;v.positionFees=0;
            v.positionTurnover=0;v.positionExitQty=0;v.positionCloseCount=0;
            if(crossing){v.positionId++;v.positionStartedAt=f.at;
              v.positionEntryPrice=price;v.positionInitialQty=v.qty;
              v.positionTurnover=openNotional;v.positionFeesOpen=openNotional*V463_FEE;
              // The opening leg of a reversal belongs to the NEW position.
              v.positionFees=openNotional*V463_FEE;
              // The opening fee is carried forward, not charged twice.
            }else {v.qty=0;v.avg=0;v.targetQty=0;v.positionEntryPrice=0;v.positionInitialQty=0;v.positionFeesOpen=0;}
          } else if(closeQty>0)v.partials++;
          else if(openQty>0)v.adds++;
        }
      }
    }
    // Record every new WS event, including deferred and waiting events, idempotently.
    this.v463Mark(v,price);
    v.lastFillId=f.id;v.lastFillAt=f.at;v.applied++;
    const ev={id:f.id,at:f.at,action,source:f.source,targetStart:f.start,targetEnd:f.end,
      price,beforeQty:current.qty,afterQty:v.qty,executedNotionalUsd:executed,
      realizedUsd:gross,feeUsd:fee,status,phase:v.phase,positionId:v.positionId,
      close_pnl_audit:closeAudit,completed_position:completedPosition,
      avg_entry_before:current.avg,avg_entry_after:v.avg,
      balance_before:current.balance,balance_after:v.balance,
      pnl_reconciliation_delta_usd:v.balance-(current.balance+gross-fee)};
    v.recent.push(ev);v.recent=v.recent.slice(-60);
    // D1 batch is transactional: event and balance checkpoint commit together.
    await this.env.DB.batch([
      this.env.DB.prepare(`INSERT OR IGNORE INTO trader_watch_v463_events
        (wallet,session_id,fill_id,event_at,payload_json) VALUES(?,?,?,?,?)`)
        .bind(TARGET,v.sessionId,f.id,f.at,JSON.stringify(ev)),
      this.env.DB.prepare(`INSERT INTO trader_watch_v463_sessions
        (wallet,session_id,created_at,state_json) VALUES(?,?,?,?)
        ON CONFLICT(wallet,session_id) DO UPDATE SET state_json=excluded.state_json`)
        .bind(TARGET,v.sessionId,v.startedAt,JSON.stringify(v))
    ]);
    this.v463=v;
  }
  private async v463Report():Promise<any> {
    await this.ensureV463();
    const v=this.v463!;
    const price=v.lastPrice||v.avg;
    const unrealized=v.qty*(price-v.avg);
    const equity=v.balance+unrealized;
    const margin=this.v463Margin(v,price);
    return {ok:true,version:VERSION,mode:'VIRTUAL_ONLY_NO_REAL_ORDERS',
      session_id:v.sessionId,started_at:v.startedAt,phase:v.phase,
      pause_reason:v.pauseReason||null,paused_at:v.pausedAt||null,
      assumptions:{initial_balance_usd:V463_BALANCE,leverage:V463_LEVERAGE,
        reference_trader_equity_usd:V463_TARGET_EQUITY_REFERENCE,
        reference_equity_is_estimate:true,copy_scale:V463_SCALE,
        taker_fee_rate:V463_FEE,minimum_order_notional_usd:V463_MIN_ORDER_USD,
        min_order_is_simulation_assumption:true,slippage_bps:0,
        execution_price:'TRADER_FILL_PROXY_NOT_GUARANTEED',
        session_start:'FIRST_NEW_VERIFIED_WS_OPEN_OR_REVERSAL_AFTER_SESSION_CREATION',
        no_liquidation_engine:true},
      equity_usd:equity,balance_usd:v.balance,roi_pct:100*(equity-V463_BALANCE)/V463_BALANCE,
      free_equity_usd:equity-margin,used_margin_usd:margin,
      position_btc:v.qty,target_scaled_position_btc:v.targetQty,
      average_entry_price:v.avg,latest_mark_price:price,
      realized_gross_usd:v.gross,unrealized_usd:unrealized,
      fees_usd:v.fees,net_realized_usd:v.gross-v.fees,
      traded_notional_usd:v.tradedNotional,
      closed_trades:v.completed,wins:v.wins,losses:v.losses,
      win_rate_pct:v.completed?100*v.wins/v.completed:null,
      max_drawdown_pct:v.drawdown,
      execution_counts:{events:v.applied,opens:v.opens,adds:v.adds,partials:v.partials,
        closes:v.closes,reversals:v.reversalCount,below_minimum_deferred:v.belowMinimum,
        margin_rejected:v.marginRejected,skipped_backfill:v.skippedBackfill,
        duplicates:v.duplicates,gaps:v.gapCount},
      fee_reconciliation_usd:v.tradedNotional*V463_FEE,
      fee_reconciliation_delta_usd:v.fees-v.tradedNotional*V463_FEE,
      balance_reconciliation_delta_usd:v.balance-(V463_BALANCE+v.gross-v.fees),
      equity_reconciliation_delta_usd:equity-(V463_BALANCE+v.gross-v.fees+unrealized),
      current_position_audit:{position_id:v.positionId,started_at:v.positionStartedAt,
        side:sideName(v.qty),initial_entry_price:v.positionEntryPrice||null,
        initial_qty_btc:v.positionInitialQty||0,average_entry_price:v.avg,
        current_qty_btc:v.qty,closed_qty_btc:v.positionExitQty||0,
        partial_close_operations:v.positionCloseCount||0,
        gross_realized_usd:v.positionGross,allocated_fees_usd:v.positionFees,
        net_realized_usd:v.positionGross-v.positionFees,
        turnover_usd:v.positionTurnover||0},
      completed_positions:(v.closedPositions||[]).slice(-30),
      pnl_audit_note:'Historical sessions keep their original accounting; new audit fields are populated only by future fills.',
      recent_events:v.recent.slice(-50),trading_enabled:false};
  }

  private async virtualReport():Promise<any> {
    await this.ensureVirtual();
    const v=this.s.virtualV46!;
    const mark=v.lastMarkPrice || v.avgPrice;
    const unrealized=v.qty*(mark-v.avgPrice);
    const equity=v.balanceUsd+unrealized;
    const margin=this.virtualUsedMargin(v,mark);
    return {ok:true,version:VERSION,mode:'VIRTUAL_ONLY_NO_REAL_ORDERS',
      assumptions:{initial_balance_usd:50,margin_per_fresh_open_usd:10,leverage:5,
        fresh_open_notional_usd:50,taker_fee_rate:VIRTUAL_TAKER_FEE_RATE,
        slippage_bps:VIRTUAL_SLIPPAGE_BPS,pricing:'TRADER_FILL_PRICE_PROXY_NOT_EXECUTABLE_COPY_PRICE',
        copy_rule:'PERCENTAGE_OF_BTC_QTY',
        history:'NEW_WS_FILLS_AFTER_V4_6_ACTIVATION_ONLY; NO_RETROACTIVE_TRADES',
        margin_rule:'REJECT_OPEN_OR_ADD_IF_INSUFFICIENT_FREE_EQUITY; NO_LIQUIDATION_ENGINE'},
      started_at:v.startedAt,latest_mark_price:mark,position_btc:v.qty,
      average_entry_price:v.avgPrice,used_margin_usd:margin,
      free_equity_usd:equity-margin,realized_gross_usd:v.realizedUsd,
      unrealized_usd:unrealized,fees_usd:v.feesUsd,net_realized_usd:v.realizedUsd-v.feesUsd,
      equity_usd:equity,roi_pct:100*(equity-v.initialBalanceUsd)/v.initialBalanceUsd,
      closed_trades:v.closedTrades,wins:v.wins,losses:v.losses,
      win_rate_pct:v.closedTrades?100*v.wins/v.closedTrades:null,
      max_drawdown_pct:v.maxDrawdownPct,events:v.events,skipped_historical_or_backfill:v.skipped,
      blocked_adds:v.blockedAdds,rejected_opens:v.rejectedOpens,
      recent_events:v.recent.slice(-50),trading_enabled:false};
  }

  // Apply one verified fill, keeping exactly the V4.4 ratio and reversal rules.
  private async appendFill(f: NormalFill): Promise<void> {
    const start = Number(this.s.targetSigned);
    if (!same(f.start, start)) throw new Error('APPEND_POSITION_DISCONTINUITY');
    const action = actionOf(f);
    const before = this.s.copySigned;
    let copy = before, ratio = this.s.ratio;
    let enabled = this.s.copyEnabled;
    let copied = false, reason = '';
    if (!enabled) {
      if (action === 'REVERSAL' && direction(f.end) !== 0) {
        ratio = START_NOTIONAL_USD / (Math.abs(f.end) * f.price);
        copy = f.end * ratio;
        enabled = true;
        copied = true;
        reason = 'FRESH_REVERSAL_BOUNDARY';
      } else if (direction(f.end) === 0) {
        copy = 0; ratio = 0; enabled = true;
        reason = 'PREEXISTING_POSITION_REACHED_FLAT';
      } else reason = 'PREEXISTING_POSITION_NOT_COPIED';
    } else {
      if (action === 'OPEN' || action === 'REVERSAL') {
        ratio = START_NOTIONAL_USD / (Math.abs(f.end) * f.price);
        copy = f.end * ratio;
      } else if (action === 'CLOSE') { copy = 0; ratio = 0; }
      else copy = f.end * ratio;
      copied = true; reason = 'CHAIN_VERIFIED';
    }
    const row: Row = {id:f.id,at:f.at,receivedAt:f.receivedAt,source:f.source,
      action,start:f.start,end:f.end,size:f.size,price:f.price,
      targetSide:sideName(f.end),copyBefore:before,copyAfter:copy,copied,reason};
    // Persist the action BEFORE advancing the checkpoint. Retry is idempotent.
    await this.writeAction(row);
    // V4.6 is archived; only the independent V4.6.3 session is advanced.
    await this.applyMaker(f);
    this.s.targetSigned = f.end;
    this.s.copySigned = copy;
    this.s.ratio = ratio;
    this.s.copyEnabled = enabled;
    this.s.ledgerCount++;
    this.s.lastFillAt = f.at;
    this.s.stats.fills++;
    if (f.source === 'API_BACKFILL') this.s.stats.apiRecovered++;
    if (copied) {
      this.s.stats.copyActions++;
      const key = {OPEN:'opens',ADD:'adds',PARTIAL_CLOSE:'partials',
        CLOSE:'closes',REVERSAL:'reversals'}[action] as keyof Stats;
      this.s.stats[key]++;
    }
    this.s.recent.push(row);
    this.s.recent = this.s.recent.slice(-MAX_RECENT);
    this.incrementalActions++;
  }

  constructor(private ctx: any, private env: any) {
    ctx.blockConcurrencyWhile(async () => {
      const saved = await ctx.storage.get('traderWatchV41');
      if (saved && saved.schema === 41) this.s = saved;
      this.s.connected = false;
      if (this.s.active || (await ctx.storage.get("multiCoinV1"))?.active) await ctx.storage.setAlarm(Date.now() + 1000);
    });
  }

  private async save(): Promise<void> {
    await this.ctx.storage.put('traderWatchV41', this.s);
  }

  private async ensureDb(): Promise<void> {
    if (this.databaseReady) return;
    if (!this.env.DB) throw new Error('DB_BINDING_MISSING');
    await this.env.DB.prepare(`CREATE TABLE IF NOT EXISTS trader_watch_v4_fills (
      wallet TEXT NOT NULL,
      epoch INTEGER NOT NULL,
      fill_id TEXT NOT NULL,
      event_at INTEGER NOT NULL,
      received_at INTEGER NOT NULL,
      source TEXT NOT NULL,
      start_qty REAL NOT NULL,
      end_qty REAL NOT NULL,
      fill_qty REAL NOT NULL,
      price REAL NOT NULL,
      side TEXT NOT NULL,
      PRIMARY KEY (wallet, epoch, fill_id)
    )`).run();
    await this.env.DB.prepare(`CREATE TABLE IF NOT EXISTS trader_watch_v4_actions (
      wallet TEXT NOT NULL,
      epoch INTEGER NOT NULL,
      fill_id TEXT NOT NULL,
      event_at INTEGER NOT NULL,
      payload_json TEXT NOT NULL,
      PRIMARY KEY (wallet, epoch, fill_id)
    )`).run();
    await this.env.DB.prepare(`CREATE INDEX IF NOT EXISTS trader_watch_v4_fills_order
      ON trader_watch_v4_fills(wallet, epoch, event_at)`).run();
    this.databaseReady = true;
  }

  private async info(body: unknown): Promise<any> {
    const r = await hlMeasuredFetch(hlSourceMeter,'LEGACY',INFO_URL, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    });
    if (!r.ok) throw new Error('HYPERLIQUID_INFO_HTTP_' + r.status);
    return hlMeasuredJson(r);
  }

  // Retain snapshots across newer polls. A 30-second poll must not overwrite
  // the snapshot waiting for the 60-second API audit.
  // Only a completed API audit through responseAt can verify a snapshot.
  private async evaluateSnapshotAlignment(): Promise<void> {
    const pending = this.s.pendingSnapshots || [];
    if (!pending.length || this.s.baselineSigned === null) return;
    if (this.s.replayGap) {
      this.s.snapshotSyncStatus = 'FILL_CHAIN_GAP';
      this.s.needsAudit = true;
      return;
    }
    const ready = pending.filter(x => x.responseAt <= this.s.auditCursor);
    if (!ready.length) {
      this.s.snapshotSyncStatus = 'AWAITING_API_AUDIT';
      return;
    }
    const fills = await this.ledger();
    const {ordered,gap} = this.chain(fills);
    if (gap) {
      this.s.snapshotSyncStatus = 'FILL_CHAIN_GAP';
      this.s.needsAudit = true;
      return;
    }
    const counters = this.s.snapshotChecks || {matched:0,mismatched:0,raced:0,pendingExpired:0};
    for (const shot of ready) {
      let status = 'MATCHED_AT_SNAPSHOT_TIME';
      let aligned: number | null = Number(this.s.baselineSigned);
      let delta: number | null = null;
      // The exchange has no sequence number for the clearinghouse snapshot.
      // Reject snapshots whose request overlaps any fill, rather than guessing.
      if (ordered.some(f => f.at >= shot.requestAt && f.at <= shot.responseAt)) {
        status = 'SNAPSHOT_RACE_WITH_FILLS';
        aligned = null;
        counters.raced++;
      } else {
        for (const f of ordered) {
          if (f.at > shot.requestAt) break;
          aligned = f.end;
        }
        delta = shot.signed - Number(aligned);
        if (same(delta,0)) counters.matched++;
        else {status='CONFIRMED_MISMATCH_AFTER_AUDIT';counters.mismatched++;this.s.needsAudit=true;}
      }
      const check = {requestAt:shot.requestAt,responseAt:shot.responseAt,
        checkedAt:Date.now(),exchangeSigned:shot.signed,ledgerSigned:aligned,delta,status};
      this.s.lastSnapshotCheck = check;
      if (status === 'MATCHED_AT_SNAPSHOT_TIME') this.s.lastVerifiedSnapshot = {
        requestAt:shot.requestAt,responseAt:shot.responseAt,verifiedAt:check.checkedAt,
        exchangeSigned:shot.signed,ledgerSigned:Number(aligned),delta:0,status};
      // Current snapshot fields describe only the latest snapshot, not an old one.
      if (shot.responseAt === this.s.snapshotResponseAt) {
        this.s.snapshotSyncStatus = status;
        this.s.snapshotAlignedTarget = aligned;
        this.s.snapshotMismatch = status === 'CONFIRMED_MISMATCH_AFTER_AUDIT' ? delta : null;
        this.s.snapshotConfirmedMismatch = status === 'CONFIRMED_MISMATCH_AFTER_AUDIT';
      }
    }
    this.s.snapshotChecks = counters;
    this.s.pendingSnapshots = pending.filter(x => x.responseAt > this.s.auditCursor);
    if (this.s.pendingSnapshots.length) this.s.snapshotSyncStatus = 'AWAITING_API_AUDIT';
  }

  private async snapshot(force = false): Promise<void> {
    if (!force && Date.now() < this.s.nextSnapshotAt) return;
    this.s.nextSnapshotAt = Date.now() + SNAPSHOT_INTERVAL_MS;
    try {
      const started = Date.now();
      const data = await this.info({ type: 'clearinghouseState', user: TARGET });
      const completed = Date.now();
      const pos = data.assetPositions?.find((p: any) => p.position?.coin === 'BTC')?.position;
      const signed = pos ? Number(pos.szi) : 0;
      if (!Number.isFinite(signed)) throw new Error('INVALID_SNAPSHOT');
      this.s.snapshotSigned = signed;
      this.s.lastSnapshotAt = completed;
      this.s.snapshotRequestAt = started;
      this.s.snapshotResponseAt = completed;
      if (this.s.baselineSigned === null) {
        this.s.baselineSigned = signed;
        this.s.targetSigned = signed;
        this.s.baselineAt = completed;
        this.s.auditCursor = completed;
        this.s.copyEnabled = direction(signed) === 0;
        this.s.snapshotAlignedTarget = signed;
        this.s.snapshotSyncStatus = 'BASELINE_ESTABLISHED';
        this.s.snapshotMismatch = null;
      } else {
        this.s.snapshotSyncStatus = 'AWAITING_API_AUDIT';
        this.s.snapshotAlignedTarget = null;
        this.s.snapshotMismatch = null;
        this.s.snapshotConfirmedMismatch = false;
        const pending = this.s.pendingSnapshots || [];
        pending.push({requestAt:started,responseAt:completed,signed});
        // Bound persisted state without discarding the most recent samples.
        if (pending.length > 24) {
          const dropped = pending.length - 24;
          pending.splice(0,dropped);
          const c = this.s.snapshotChecks || {matched:0,mismatched:0,raced:0,pendingExpired:0};
          c.pendingExpired += dropped;
          this.s.snapshotChecks = c;
        }
        this.s.pendingSnapshots = pending;
        // Do not run a full-ledger comparison on every 30-second snapshot.
        // The completed API audit will verify all snapshots it covers.
      }
    } catch (e) {
      this.s.lastError = 'SNAPSHOT: ' + String(e);
      this.s.snapshotSyncStatus = 'SNAPSHOT_ERROR';
      if (String(e).includes('429')) this.s.nextSnapshotAt = Date.now() + 120000;
    }
    await this.save();
  }

  private async insertFill(f: NormalFill): Promise<boolean> {
    if (!this.s.baselineAt || f.at < this.s.baselineAt) return false;
    await this.ensureDb();
    const result = await this.env.DB.prepare(`INSERT OR IGNORE INTO trader_watch_v4_fills
      (wallet,epoch,fill_id,event_at,received_at,source,start_qty,end_qty,fill_qty,price,side)
      VALUES (?,?,?,?,?,?,?,?,?,?,?)`).bind(
      TARGET, this.s.epoch, f.id, f.at, f.receivedAt, f.source,
      f.start, f.end, f.size, f.price, f.side,
    ).run();
    const changed = Number(result?.meta?.changes || 0) > 0;
    if (!changed) this.s.stats.duplicates++;
    return changed;
  }

  private async ledger(): Promise<NormalFill[]> {
    await this.ensureDb();
    // D1 results may be paginated. Walk the complete epoch, not only last 5 minutes.
    const result: NormalFill[] = [];
    let offset = 0;
    for (;;) {
      const page = await this.env.DB.prepare(`SELECT fill_id,event_at,received_at,source,
        start_qty,end_qty,fill_qty,price,side FROM trader_watch_v4_fills
        WHERE wallet=? AND epoch=? ORDER BY event_at ASC, fill_id ASC LIMIT 500 OFFSET ?`)
        .bind(TARGET, this.s.epoch, offset).all();
      const rows: any[] = page.results || [];
      for (const r of rows) result.push({
        id: r.fill_id, at: Number(r.event_at), receivedAt: Number(r.received_at),
        source: r.source, start: Number(r.start_qty), end: Number(r.end_qty),
        size: Number(r.fill_qty), price: Number(r.price), side: r.side,
      });
      if (rows.length < 500) break;
      offset += rows.length;
      if (offset > 100000) throw new Error('LEDGER_TOO_LARGE_FOR_INLINE_REPLAY');
    }
    return result;
  }

  private chain(fills: NormalFill[]): { ordered: NormalFill[]; gap: boolean } {
    const remaining = fills.slice().sort((a, b) => a.at - b.at || a.id.localeCompare(b.id));
    const ordered: NormalFill[] = [];
    let expected = Number(this.s.baselineSigned);
    let gap = false;
    while (remaining.length) {
      // Prefer a fill that starts exactly where the preceding fill ended.
      // This resolves same-millisecond executions without relying on fill ID order.
      let index = remaining.findIndex(f => same(f.start, expected));
      if (index < 0) {
        gap = true;
        break;
      }
      const f = remaining.splice(index, 1)[0];
      ordered.push(f);
      expected = f.end;
    }
    return { ordered, gap: gap || remaining.length > 0 };
  }

  private async replay(): Promise<void> {
    if (this.s.baselineSigned === null) return;
    const fills = await this.ledger();
    const { ordered, gap } = this.chain(fills);
    let target = Number(this.s.baselineSigned);
    let copy = 0;
    let ratio = 0;
    let enabled = direction(target) === 0;
    const stats: Stats = { fills: fills.length, copyActions: 0, opens: 0,
      adds: 0, partials: 0, closes: 0, reversals: 0,
      duplicates: this.s.stats.duplicates, gaps: gap ? 1 : 0,
      apiRecovered: fills.filter(f => f.source === 'API_BACKFILL').length,
      writeFailures: this.s.stats.writeFailures };
    const actions: Row[] = [];
    for (const f of ordered) {
      const action = actionOf(f);
      const before = copy;
      let copied = false;
      let reason = '';
      if (!enabled) {
        if (action === 'REVERSAL' && direction(f.end) !== 0) {
          // New opposite-side exposure can be copied from this known boundary.
          ratio = START_NOTIONAL_USD / (Math.abs(f.end) * f.price);
          copy = f.end * ratio;
          enabled = true;
          copied = true;
          reason = 'FRESH_REVERSAL_BOUNDARY';
        } else if (direction(f.end) === 0) {
          copy = 0;
          ratio = 0;
          enabled = true;
          reason = 'PREEXISTING_POSITION_REACHED_FLAT';
        } else {
          reason = 'PREEXISTING_POSITION_NOT_COPIED';
        }
      } else {
        if (action === 'OPEN' || action === 'REVERSAL') {
          ratio = START_NOTIONAL_USD / (Math.abs(f.end) * f.price);
          copy = f.end * ratio;
        } else if (action === 'CLOSE') {
          copy = 0;
          ratio = 0;
        } else {
          copy = f.end * ratio;
        }
        copied = true;
        reason = 'CHAIN_VERIFIED';
      }
      target = f.end;
      if (copied) {
        stats.copyActions++;
        const key = { OPEN: 'opens', ADD: 'adds', PARTIAL_CLOSE: 'partials',
          CLOSE: 'closes', REVERSAL: 'reversals' }[action] as keyof Stats;
        stats[key]++;
      }
      actions.push({ id: f.id, at: f.at, receivedAt: f.receivedAt,
        source: f.source, action, start: f.start, end: f.end,
        size: f.size, price: f.price, targetSide: sideName(f.end),
        copyBefore: before, copyAfter: copy, copied, reason });
    }
    // Incomplete chain: keep only proven actions; NEVER claim live synchronization.
    this.s.replayGap = gap;
    this.s.needsAudit = gap || this.s.needsAudit;
    this.s.targetSigned = target;
    this.s.copySigned = copy;
    this.s.ratio = ratio;
    this.s.copyEnabled = enabled && !gap;
    this.s.ledgerCount = fills.length;
    this.s.lastFillAt = ordered.length ? ordered[ordered.length - 1].at : 0;
    this.s.stats = stats;
    this.s.recent = actions.slice(-MAX_RECENT);
    // Rebuild action projection from the canonical fill ledger.
    // These are virtual actions, not orders.
    await this.ensureDb();
    // D1 batch executes ordered prepared statements with far fewer round trips.
    // Never delete existing actions; retries remain idempotent.
    const recoveryStart = Date.now();
    for (let i = 0; i < actions.length; i += 80) {
      const statements = actions.slice(i, i + 80).map(row =>
        this.env.DB.prepare(`INSERT INTO trader_watch_v4_actions
          (wallet,epoch,fill_id,event_at,payload_json) VALUES (?,?,?,?,?)
          ON CONFLICT(wallet,epoch,fill_id) DO UPDATE SET
          event_at=excluded.event_at,payload_json=excluded.payload_json`)
          .bind(TARGET, this.s.epoch, row.id, row.at, JSON.stringify(row)));
      await this.env.DB.batch(statements);
      this.recoveryRowsWritten += statements.length;
    }
    this.lastRecoveryMs = Date.now() - recoveryStart;
    await this.save();
  }

  private async ingestMany(raw: RawFill[], source: Source, receivedAt?: number): Promise<void> {
    if (!this.s.baselineAt) return;
    const processingStartedAt = Date.now();
    const freshRows: { f: NormalFill; d1DoneAt: number }[] = [];
    // Check the persisted checkpoint BEFORE inserting new rows.
    await this.verifyProjection();
    for (const x of raw) {
      const f = normalize(x, source);
      if (!f) continue;
      if (await this.insertFill(f)) freshRows.push({ f, d1DoneAt: Date.now() });
    }
    const replayStartedAt = Date.now();
    let fallback = false;
    if (freshRows.length) {
      // Append only when every newly inserted fill extends the verified prefix.
      // A late historical fill or missing predecessor triggers canonical recovery.
      const pending = freshRows.slice().sort((a,b) => a.f.at-b.f.at || a.f.id.localeCompare(b.f.id));
      let expected = Number(this.s.targetSigned);
      let lastAt = this.s.lastFillAt;
      const ordered: typeof pending = [];
      while (pending.length) {
        const i = pending.findIndex(x => x.f.at >= lastAt && same(x.f.start, expected));
        if (i < 0) { fallback = true; break; }
        const item = pending.splice(i,1)[0];
        ordered.push(item);
        expected = item.f.end;
        lastAt = item.f.at;
      }
      if (fallback) {
        this.recoveryReason = 'LATE_OR_OUT_OF_ORDER_FILL';
        this.recoveryReplays++;
        this.appendReady = false;
        await this.replay();
        if (!this.s.replayGap) this.appendReady = true;
      } else {
        try {
          for (const x of ordered) await this.appendFill(x.f);
          await this.save();
        } catch (e) {
          fallback = true;
          this.recoveryReason = 'APPEND_WRITE_FAILURE: ' + String(e);
          this.recoveryReplays++;
          this.appendReady = false;
          await this.replay();
          if (!this.s.replayGap) this.appendReady = true;
        }
      }
    } else await this.save();
    const copyReadyAt = Date.now();
    if (freshRows.length) {
      const samples = this.s.pipelineSamples || [];
      const receiveTime = receivedAt ?? processingStartedAt;
      for (const {f, d1DoneAt} of freshRows) samples.push({
        id:f.id,source,event_at:f.at,
        ws_callback_at:source==='WS_LIVE'?receiveTime:null,
        processing_started_at:processingStartedAt,
        d1_write_done_at:d1DoneAt,replay_started_at:replayStartedAt,
        copy_ready_at:copyReadyAt,
        exchange_to_callback_ms:source==='WS_LIVE'?receiveTime-f.at:null,
        callback_queue_ms:source==='WS_LIVE'?processingStartedAt-receiveTime:null,
        processing_to_d1_ms:d1DoneAt-processingStartedAt,
        d1_to_copy_ready_ms:copyReadyAt-d1DoneAt,
        replay_batch_ms:fallback?copyReadyAt-replayStartedAt:0,
        exchange_to_copy_ready_ms:copyReadyAt-f.at,
        batch_new_fills:freshRows.length,
        processing_mode:fallback?'RECOVERY_REPLAY':'INCREMENTAL',
      });
      this.s.pipelineSamples=samples.slice(-this.pipelineCap);
      await this.save();
    }
  }

  private async audit(force = false): Promise<void> {
    if (this.auditBusy || !this.s.baselineAt || (!force && Date.now() < this.s.nextApiAt)) return;
    this.auditBusy = true;
    this.s.nextApiAt = Date.now() + AUDIT_INTERVAL_MS;
    try {
      // Incremental API backfill with overlapping windows; never discard
      // an older fill just because newer WS fills were already processed.
      const end = Date.now();
      let cursor = Math.max(this.s.baselineAt, this.s.auditCursor - 30000);
      let pages = 0;
      while (cursor < end && pages < 15) {
        const upper = Math.min(end, cursor + MAX_API_WINDOW_MS);
        const raw = await this.info({ type: 'userFillsByTime', user: TARGET,
          startTime: cursor, endTime: upper, aggregateByTime: false });
        if (!Array.isArray(raw)) throw new Error('INVALID_API_FILLS');
        // Hyperliquid may cap results; do not silently mark a truncated window audited.
        if (raw.length >= 1900) throw new Error('API_WINDOW_POSSIBLY_TRUNCATED');
        await this.enqueue(() => this.ingestMany(raw, 'API_BACKFILL'));
        cursor = upper;
        this.s.auditCursor = cursor;
        pages++;
      }
      this.s.lastAuditAt = Date.now();
      if (cursor < end) this.s.needsAudit = true;
      else if (!this.s.replayGap) this.s.needsAudit = false;
      await this.evaluateSnapshotAlignment();
      if (!this.s.snapshotConfirmedMismatch && !this.s.replayGap) this.s.lastError = null;
    } catch (e) {
      this.s.needsAudit = true;
      this.s.lastError = 'AUDIT: ' + String(e);
      if (String(e).includes('429')) this.s.nextApiAt = Date.now() + 120000;
    } finally {
      this.auditBusy = false;
      await this.save();
    }
  }

  private connect(): void {
    if (!this.s.active || this.ws && [0, 1].includes(this.ws.readyState)) return;
    const ws = new WebSocket(WS_URL);
    this.ws = ws;
    ws.addEventListener('open', () => {
      if (!this.s.active || this.ws!==ws || this.multiResetRunning) { ws.close(); return; }
      this.s.connected = true;
      ws.send(JSON.stringify({ method: 'subscribe',
        subscription: { type: 'userFills', user: TARGET } }));
      ws.send(JSON.stringify({method:'subscribe',subscription:{type:'orderUpdates',user:TARGET}}));
      ws.send(JSON.stringify({method:'subscribe',subscription:{type:'openOrders',user:TARGET}}));
      void this.seedMakerOrders().catch(e=>{this.s.lastError='MAKER_ORDER_SEED: '+String(e)});
      this.save().catch(() => {});
      this.audit(true).catch(e => { this.s.lastError = String(e); });
    });
    ws.addEventListener('message', (ev: any) => {
      const callbackAt = Date.now();
      void this.enqueue(async () => {
        if(!this.s.active||this.ws!==ws||this.multiResetRunning)return;
        const msg = JSON.parse(String(ev.data));
        if(msg.channel==='orderUpdates'){await this.ingestMakerOrderUpdates(msg.data);return;}
        if(msg.channel==='openOrders'){
          const orders=Array.isArray(msg.data?.orders)?msg.data.orders:[];
          await this.ingestMakerOrderUpdates(orders.map((order:any)=>({order,status:'open'})));return;
        }
        if (msg.channel !== 'userFills') return;
        const payload = msg.data;
        const arr = Array.isArray(payload?.fills) ? payload.fills :
          Array.isArray(payload) ? payload : [];
        // Subscription historical events are ignored only if predating baseline.
        await this.ingestMany(arr, 'WS_LIVE', callbackAt);
        if (this.s.replayGap) { this.s.needsAudit = true; this.s.nextApiAt = 0; }
      }).catch(() => {});
    });
    const down = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.s.connected = false;
      this.s.needsAudit = true;
      this.s.nextApiAt = 0;
      this.save().catch(() => {});
    };
    ws.addEventListener('close', down);
    ws.addEventListener('error', down);
  }

  private multiResetRunning=false;
  private multiOperations=0;
  async alarm(): Promise<void> {
    if(this.multiResetRunning)return;
    this.multiOperations++;
    try{if(!await this.ctx.storage.get('multiCoinResetIncomplete'))await this.alarmCore();}finally{this.multiOperations--;}
  }
  private async alarmCore(): Promise<void> {
    const multi = new MultiCoinEngine(this.ctx.storage,this.env.DB,this.env);
    const mc = await multi.get();
    if(mc?.active){
      try{await multi.poll();}
      finally{const current=await multi.get();if(current?.active&&!await this.ctx.storage.get('multiCoinResetIncomplete')){
        const lag=Date.now()-(current.fillScanNextMs??current.cursor);
        await this.ctx.storage.setAlarm(Math.max(Date.now()+(lag>120_000?15_000:10_000),current.fillRetryAfter||0));
      }}
      return;
    }
    if(mc && !mc.active) return;
    if (!this.s.active || this.resetBusy) return;
    try {
      if (!this.ws || this.ws.readyState !== 1) this.connect();
      await this.snapshot();
      await this.audit();
      if(this.makerReady)await this.seedMakerOrders();
    } catch (e) {
      this.s.lastError = 'ALARM: ' + String(e);
    } finally {
      await this.save();
      if (this.s.active) await this.ctx.storage.setAlarm(Date.now() + ALARM_INTERVAL_MS);
    }
  }

  // V4.4: Bounded observational samples; no order submission or strategy changes.
  private pipelineAudit(): any {
    const retained: any[] = this.s.pipelineSamples || [];
    const samples = retained.filter(x => x.processing_mode === 'INCREMENTAL' || x.processing_mode === 'RECOVERY_REPLAY');
    const incremental = samples.filter(x => x.processing_mode === 'INCREMENTAL');
    const recovery = samples.filter(x => x.processing_mode === 'RECOVERY_REPLAY');
    const summarize = (rows: any[], key: string) => {
      const a = rows.map(r => r[key]).filter((v: any) => typeof v === 'number' && Number.isFinite(v)).sort((x: number,y: number) => x-y);
      const pct = (p: number) => a.length ? a[Math.min(a.length-1, Math.ceil(p*a.length)-1)] : null;
      return {count:a.length, p50_ms:pct(.5), p90_ms:pct(.9), p95_ms:pct(.95), max_ms:a.length?a[a.length-1]:null};
    };
    const metrics = (rows: any[]) => ({
      exchange_to_ws_callback: summarize(rows, 'exchange_to_callback_ms'),
      ws_callback_queue: summarize(rows, 'callback_queue_ms'),
      processing_to_d1: summarize(rows, 'processing_to_d1_ms'),
      d1_to_copy_ready: summarize(rows, 'd1_to_copy_ready_ms'),
      replay_batch: summarize(rows, 'replay_batch_ms'),
      exchange_to_copy_ready: summarize(rows, 'exchange_to_copy_ready_ms'),
    });
    return {ok:true, version:VERSION, mode:'READ_ONLY_OBSERVABILITY',
      epoch:this.s.epoch, samples:samples.length,
      retained_legacy_samples:retained.length-samples.length,
      diagnostic_started_at:this.diagnosticSince,
      incremental_samples:incremental.length,
      recovery_samples:recovery.length,
      incremental_only:metrics(incremental),
      recovery_only:metrics(recovery),
      recovery_d1_rows_written_since_restart:this.recoveryRowsWritten,
      last_recovery_d1_batch_ms:this.lastRecoveryMs,
      incremental_actions_since_restart:this.incrementalActions,
      recovery_replays_since_restart:this.recoveryReplays,
      last_recovery_reason:this.recoveryReason,
      queued_ingest_jobs:this.queuedJobs,
      ws_live:metrics(samples.filter(x=>x.source==='WS_LIVE')),
      api_backfill:metrics(samples.filter(x=>x.source==='API_BACKFILL')),
      overall:metrics(samples),
      slowest:samples.slice().sort((a,b)=>b.exchange_to_copy_ready_ms-a.exchange_to_copy_ready_ms).slice(0,12),
      caveats:[
        'WS callback is measured when this Durable Object receives a message event, not at the Hyperliquid server.',
        'D1 timing includes serial inserts and per-batch overhead; individual fill timing is not isolated.',
        'COPY ready means incremental projection persistence (or explicit recovery replay), not a real trade.',
        'Batch completion times are shared by all new fills in that batch.',
        'API backfill has no WS callback metric and is historical, not executable in real time.',
        'Main metrics exclude legacy V4.4 samples. Incremental and recovery modes are reported separately. Historical V4.5 samples remain included.',
      ]};
  }

  // V4.3: Observability only. The "latency" below measures detection/ingestion,
  // NOT real exchange order execution or a live fill of the virtual copy.
  private async executionAudit(limit = 5000): Promise<any> {
    await this.ensureDb();
    const rows: Row[] = [];
    let offset = 0;
    const cap = Math.max(100, Math.min(20000, limit));
    while (offset < cap) {
      const page: any = await this.env.DB.prepare(`SELECT payload_json FROM trader_watch_v4_actions
        WHERE wallet=? AND epoch=? ORDER BY event_at DESC,fill_id DESC LIMIT 500 OFFSET ?`)
        .bind(TARGET, this.s.epoch, offset).all();
      const batch: any[] = page.results || [];
      for (const x of batch) {
        try { rows.push(JSON.parse(x.payload_json)); } catch {}
      }
      offset += batch.length;
      if (batch.length < 500) break;
    }
    const latency = (a: Row[]) => a.map(r => r.receivedAt - r.at)
      .filter(x => Number.isFinite(x) && x >= 0).sort((a,b) => a-b);
    const percentile = (arr: number[], p: number) => arr.length
      ? arr[Math.min(arr.length-1, Math.ceil(arr.length*p)-1)] : null;
    const describe = (a: Row[]) => {
      const ms = latency(a);
      return { count: a.length, measured: ms.length,
        p50_ms: percentile(ms,0.5), p90_ms: percentile(ms,0.9),
        p95_ms: percentile(ms,0.95), p99_ms: percentile(ms,0.99),
        max_ms: ms.length ? ms[ms.length-1] : null,
        over_5s: ms.filter(x=>x>5000).length,
        over_10s: ms.filter(x=>x>10000).length,
        over_20s: ms.filter(x=>x>20000).length,
        over_30s: ms.filter(x=>x>30000).length };
    };
    const copied = rows.filter(r => r.copied);
    const skipped = rows.filter(r => !r.copied);
    const eps = 1e-7;
    const mismatches = copied.filter(r => {
      if (!Number.isFinite(r.copyAfter) || !Number.isFinite(r.copyBefore)) return true;
      if (r.action === 'CLOSE') return Math.abs(r.copyAfter) > eps;
      if (r.action === 'OPEN' || r.action === 'REVERSAL')
        return Math.abs(Math.abs(r.copyAfter)*r.price-START_NOTIONAL_USD) > 0.1;
      // For ADD/PARTIAL_CLOSE the ratio is inherited from the active position.
      // Compare consecutive before/after against the signed source fill delta.
      const delta = r.end-r.start;
      const copyDelta = r.copyAfter-r.copyBefore;
      return Math.abs(delta) < eps || Math.sign(delta) !== Math.sign(copyDelta);
    });
    const live = rows.filter(r => r.source === 'WS_LIVE');
    const backfill = rows.filter(r => r.source === 'API_BACKFILL');
    const mostDelayed = rows.slice().sort((a,b) =>
      (b.receivedAt-b.at)-(a.receivedAt-a.at)).slice(0,15)
      .map(r => ({ id:r.id, at:r.at, receivedAt:r.receivedAt,
        delay_ms:r.receivedAt-r.at, source:r.source, action:r.action, copied:r.copied }));
    return { ok:true, version:VERSION, mode:'READ_ONLY_VIRTUAL_COPY_AUDIT',
      epoch:this.s.epoch, evaluated_actions:rows.length,
      total_ledger_actions:this.s.ledgerCount,
      sample_truncated:rows.length < this.s.ledgerCount,
      time_basis:'receivedAt - exchange fill time (NOT actual trade execution)',
      overall:describe(rows), ws_live:describe(live), api_backfill:describe(backfill),
      copied_actions:copied.length, skipped_actions:skipped.length,
      copy_math_flags:mismatches.length,
      flagged_examples:mismatches.slice(0,10).map(r=>({id:r.id,action:r.action,
        start:r.start,end:r.end,copyBefore:r.copyBefore,copyAfter:r.copyAfter})),
      action_counts: {
        OPEN:copied.filter(r=>r.action==='OPEN').length,
        ADD:copied.filter(r=>r.action==='ADD').length,
        PARTIAL_CLOSE:copied.filter(r=>r.action==='PARTIAL_CLOSE').length,
        CLOSE:copied.filter(r=>r.action==='CLOSE').length,
        REVERSAL:copied.filter(r=>r.action==='REVERSAL').length,
      },
      most_delayed:mostDelayed,
      position_check:{ target_from_fills:this.s.targetSigned,
        exchange_snapshot:this.s.snapshotSigned, copy_position:this.s.copySigned,
        replay_gap:this.s.replayGap, snapshot_sync_status:this.s.snapshotSyncStatus,
        last_verified_snapshot:this.s.lastVerifiedSnapshot || null,
        last_snapshot_check:this.s.lastSnapshotCheck || null,
        snapshot_confirmed_mismatch:this.s.snapshotConfirmedMismatch },
      limitations:['Delayed API backfills are historical simulations, not timely executable copies.',
        'Snapshot and latest fill may refer to different moments.',
        'Audit flags check arithmetic direction and fresh $100 notional, not market execution.',
        'No real orders, fills, slippage or execution fees are measured.'] };
  }

  private status() {
    return {
      ok: true, version: VERSION, target: TARGET, trading_enabled: false,
      active: this.s.active, connected: this.s.connected, epoch: this.s.epoch,
      baseline_at: this.s.baselineAt, baseline_position_btc: this.s.baselineSigned,
      target_position_from_fills_btc: this.s.targetSigned,
      exchange_snapshot_btc: this.s.snapshotSigned,
      copy_position_btc: this.s.copySigned,
      copy_initial_notional_usd: START_NOTIONAL_USD,
      virtual_v46: this.s.virtualV46 ? {started_at:this.s.virtualV46.startedAt,events:this.s.virtualV46.events,
        equity_usd:this.s.virtualV46.balanceUsd+this.s.virtualV46.qty*(this.s.virtualV46.lastMarkPrice-this.s.virtualV46.avgPrice)} : null,
      copy_ratio: this.s.ratio, copy_enabled: this.s.copyEnabled,
      needs_audit: this.s.needsAudit,
      snapshot_mismatch_btc: this.s.snapshotMismatch,
      snapshot_sync_status: this.s.snapshotSyncStatus || 'NOT_CHECKED',
      snapshot_aligned_target_btc: this.s.snapshotAlignedTarget ?? null,
      snapshot_request_at: this.s.snapshotRequestAt || null,
      snapshot_response_at: this.s.snapshotResponseAt || null,
      snapshot_confirmed_mismatch: !!this.s.snapshotConfirmedMismatch,
      pending_snapshot_count: (this.s.pendingSnapshots || []).length,
      last_verified_snapshot: this.s.lastVerifiedSnapshot || null,
      last_snapshot_check: this.s.lastSnapshotCheck || null,
      snapshot_check_counts: this.s.snapshotChecks || {matched:0,mismatched:0,raced:0,pendingExpired:0},
      last_fill_at: this.s.lastFillAt, last_audit_at: this.s.lastAuditAt,
      last_snapshot_at: this.s.lastSnapshotAt,
      stats: this.s.stats, recent_actions: this.s.recent,
      pending_d1_writes: 0, error: this.s.lastError,
      ledger_count: this.s.ledgerCount, replay_gap: this.s.replayGap,
      audit_cursor: this.s.auditCursor,
      incremental_actions_since_restart:this.incrementalActions,
      recovery_replays_since_restart:this.recoveryReplays,
      last_recovery_reason:this.recoveryReason,
      queued_ingest_jobs:this.queuedJobs,
      note: 'Snapshot is compared only to audited fill state at snapshot request time. In-flight fills are marked ambiguous. Read-only.',
    };
  }

  private async reset(): Promise<Response> {
    if (this.resetBusy) return response({ ok: false, error: 'RESET_BUSY' }, 409);
    this.resetBusy = true;
    this.s.active = false;
    this.s.connected = false;
    try { this.ws?.close(1000, 'reset'); } catch {}
    this.ws = null;
    try {
      await this.processing;
      await this.ensureDb();
      // Only delete this wallet's rows. Verify legacy schema before deletion;
      // never issue an unconditional DELETE against shared cryptobot tables.
      const legacy = [
        'trader_mirror_events_v2', 'trader_copy_positions_v15',
        'trader_shadow_close_events', 'trader_shadow_positions_v14',
      ];
      for (const name of legacy) {
        const table: any = await this.env.DB.prepare(
          `SELECT name FROM sqlite_master WHERE type='table' AND name=?`
        ).bind(name).first();
        if (!table) continue;
        const columns: any = await this.env.DB.prepare(`PRAGMA table_info(${name})`).all();
        const hasWallet = (columns.results || []).some((c: any) => c.name === 'wallet');
        if (!hasWallet) throw new Error('RESET_ABORT_LEGACY_TABLE_WITHOUT_WALLET: ' + name);
        await this.env.DB.prepare(`DELETE FROM ${name} WHERE lower(wallet)=?`).bind(TARGET).run();
      }
      await this.env.DB.prepare(`DELETE FROM trader_watch_v4_actions WHERE wallet=?`).bind(TARGET).run();
      await this.env.DB.prepare(`DELETE FROM trader_watch_v4_fills WHERE wallet=?`).bind(TARGET).run();
      // Previous V4 shipped incompatible table layouts. Recreate ONLY V4-owned tables.
      await this.env.DB.prepare('DROP TABLE IF EXISTS trader_watch_v4_actions').run();
      await this.env.DB.prepare('DROP TABLE IF EXISTS trader_watch_v4_fills').run();
      this.databaseReady = false;
      await this.ensureDb();
      await this.ctx.storage.deleteAll();
      this.s = fresh();
      await this.save();
      return response({ ok: true, version: VERSION, reset: true,
        counters_zero: true, active: false, next_step: 'POST /start' });
    } catch (e) {
      this.s.lastError = 'RESET_INCOMPLETE: ' + String(e);
      await this.save();
      return response({ ok: false, error: 'RESET_INCOMPLETE', detail: String(e),
        note: 'Do not start until reset succeeds.' }, 500);
    } finally {
      this.resetBusy = false;
    }
  }

  async fetch(request: Request): Promise<Response> {
    const path=new URL(request.url).pathname;
    if(this.multiResetRunning)return response({ok:false,error:'MULTI_RESET_BUSY'},409);
    if(path==='/multi/full-reset-direct-v2'){
      if(request.method!=='POST'||!this.env.LIVE_COPY_ADMIN_TOKEN||request.headers.get('authorization')!==`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`)return response({ok:false,error:'UNAUTHORIZED'},401);
      if(this.multiOperations||this.resetBusy)return response({ok:false,error:'MULTI_OPERATIONS_IN_FLIGHT_RETRY'},409);
      this.multiResetRunning=true;
      try{
        const multi=new MultiCoinEngine(this.ctx.storage,this.env.DB,this.env);
        if(this.queuedJobs||this.auditBusy)return response({ok:false,error:'SOURCE_BACKGROUND_OPERATIONS_IN_FLIGHT_RETRY'},409);
        const body:any=await request.json();
        if(body?.confirm!=='DELETE_LIVE_COPY_AND_MULTICOIN_HISTORY')return response({ok:false,error:'EXPLICIT_RESET_CONFIRMATION_REQUIRED'},400);
        await this.ctx.storage.put('multiCoinResetIncomplete',true);
        this.s.active=false;this.s.connected=false;
        const oldWs=this.ws;this.ws=null;try{oldWs?.close(1000,'full reset');}catch{}
        await this.save();
        await this.ctx.storage.deleteAlarm();
        await multi.fullReset();
        await this.ctx.storage.delete('multiCoinResetIncomplete');
        return response({ok:true,active:false,d1_tables_cleared:['mc_watch_events','mc_watch_closed','mc_watch_order_events'],source_storage_reset:true,reset_version:'DIRECT_RESET_V2'});
      }catch(e){return response({ok:false,error:'MULTI_RESET_FAILED',detail:String(e)},503);}
      finally{this.multiResetRunning=false;}
    }
    this.multiOperations++;
    try{
      if(path.startsWith('/multi/')&&await this.ctx.storage.get('multiCoinResetIncomplete'))return response({ok:false,error:'MULTI_RESET_INCOMPLETE_RETRY_FULL_RESET'},409);
      return await this.fetchCore(request);
    }finally{this.multiOperations--;}
  }
  private async fetchCore(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname;
    if(path==='/multi/alert-health-v1'){
      if(request.method!=='GET'||!this.env.LIVE_COPY_ADMIN_TOKEN||request.headers.get('authorization')!==`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`)return response({ok:false,error:'UNAUTHORIZED'},401);
      const mc=await new MultiCoinEngine(this.ctx.storage,this.env.DB,this.env).get();
      const storage=this.ctx.storage as any;
      return response({ok:true,active:!!mc?.active,watcher_route:M_multi_coin_watch.watchProxyRoute(this.env),last_poll:mc?.lastPoll||null,last_fill_poll:mc?.lastFillPoll||null,
        alarm_at:typeof storage.getAlarm==='function'?await storage.getAlarm():null,retry_after:mc?.fillRetryAfter||0,rate_failures:mc?.fillRateFailures||0,last429:hlSourceMeter.snapshot().last429});
    }
    if(path==='/multi/api-monitor-v1'){
      if(request.method!=='GET'||!this.env.LIVE_COPY_ADMIN_TOKEN||request.headers.get('authorization')!==`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`)return response({ok:false,error:'UNAUTHORIZED'},401);
      return response({ok:true,monitor:{...hlSourceMeter.snapshot(),watcher_route:M_multi_coin_watch.watchProxyRoute(this.env)}});
    }
    if(path==='/multi/source-health-v1'){
      if(request.method!=='GET'||!this.env.LIVE_COPY_ADMIN_TOKEN||request.headers.get('authorization')!==`Bearer ${this.env.LIVE_COPY_ADMIN_TOKEN}`)return response({ok:false,error:'UNAUTHORIZED'},401);
      const multi=new MultiCoinEngine(this.ctx.storage,this.env.DB,this.env);const mc=await multi.get();
      const storage=this.ctx.storage as any;let alarm:number|null=null;let rearmed=false;
      if(typeof storage.getAlarm==='function'){
        alarm=await storage.getAlarm();
        // Do not change STOP to START. Only restore scheduling for an already active watcher.
        if(mc?.active&&alarm==null&&this.multiOperations<=1&&!this.multiResetRunning){
          alarm=Math.max(Date.now()+1000,mc.fillRetryAfter||0);await storage.setAlarm(alarm);rearmed=true;
        }
      }
      return response({ok:true,watcher_route:M_multi_coin_watch.watchProxyRoute(this.env),active:!!mc?.active,session_id:mc?.id||null,last_poll:mc?.lastPoll||null,last_fill_poll:mc?.lastFillPoll||null,last_error:mc?.lastError||null,fast_resume_count:mc?.fastResumeCount||0,fast_resume_last:mc?.fastResumeLast?{at:mc.fastResumeLast.at,from:mc.fastResumeLast.from,discarded_virtual_coins:mc.fastResumeLast.discarded_virtual_coins}:null,source_cursor_ms:mc?.cursor||null,scan_next_ms:mc?.fillScanNextMs||null,scan_lag_ms:mc?.fillScanNextMs?Math.max(0,Date.now()-mc.fillScanNextMs):null,scan_window_ms:mc?.fillScanWindowMs||null,retry_after:mc?.fillRetryAfter||null,rate_failures:mc?.fillRateFailures||0,last_endpoint:mc?.fillLastEndpoint||null,aux_error:mc?.fillAuxError||null,last_mids_poll:mc?.fillLastMidsPoll||null,alarm_at:alarm,alarm_rearmed:rearmed});
    }
    if(path.startsWith("/multi/")) {
      const multi=new MultiCoinEngine(this.ctx.storage,this.env.DB,this.env);
      if(path==="/multi/start" && request.method==="POST"){
        this.s.active=false;this.s.connected=false;try{this.ws?.close(1000,"switch to multi")}catch{}this.ws=null;await this.save();
      }
      const result=await multi.route(path,request.method,url);
      if(path==="/multi/start" && result.ok) {const data=await multi.get();if(data?.active)await this.ctx.storage.setAlarm(Date.now()+1000);}
      return result;
    }
    if (path === '/reset' && request.method === 'POST') return this.reset();
    if (path === '/start' && request.method === 'POST') {
      if(await new MultiCoinEngine(this.ctx.storage,this.env.DB,this.env).get()) return response({ok:false,error:'MULTI_COIN_MODE_ACTIVE_USE_MULTI_START'},409);
      if (this.resetBusy) return response({ ok: false, error: 'RESET_BUSY' }, 409);
      try {
        await this.ensureDb();
        await this.ensureVirtual();
        await this.ensureV463();
        await this.ensureMaker();
        await this.seedMakerOrders();
        await this.save();
        // Establish snapshot baseline BEFORE subscribing to live fills.
        if (!this.s.baselineAt) {
          await this.snapshot(true);
          if (!this.s.baselineAt) throw new Error('BASELINE_SNAPSHOT_UNAVAILABLE');
        }
        this.s.active = true;
        this.connect();
        await this.ctx.storage.setAlarm(Date.now() + ALARM_INTERVAL_MS);
        await this.save();
        return response(this.status());
      } catch (e) { return response({ ok: false, error: String(e) }, 503); }
    }
    if (path === '/stop' && request.method === 'POST') {
      this.s.active = false;
      this.s.connected = false;
      try { this.ws?.close(1000, 'stop'); } catch {}
      this.ws = null;
      await this.save();
      return response(this.status());
    }
    if (path === '/audit' && request.method === 'POST') {
      this.s.nextApiAt = 0;
      await this.audit(true);
      await this.snapshot(true);
      return response(this.status());
    }
    if (['/status', '/v4', '/mirror'].includes(path)) return response(this.status());
    if (path === '/snapshot-audit' && request.method === 'GET') return response({
      ok:true,version:VERSION,mode:'READ_ONLY_SNAPSHOT_VERIFICATION',
      latest_snapshot:{signed:this.s.snapshotSigned,request_at:this.s.snapshotRequestAt,
        response_at:this.s.snapshotResponseAt,status:this.s.snapshotSyncStatus},
      last_verified_snapshot:this.s.lastVerifiedSnapshot || null,
      last_snapshot_check:this.s.lastSnapshotCheck || null,
      pending_snapshot_count:(this.s.pendingSnapshots || []).length,
      checks:this.s.snapshotChecks || null,
      audit_cursor:this.s.auditCursor,needs_audit:this.s.needsAudit,
      replay_gap:this.s.replayGap,trading_enabled:false});
    if (path === '/virtual-pl' && request.method === 'GET') {
      try {return response(await this.makerReport());}
      catch(e){return response({ok:false,error:String(e)},503);}
    }
    if(path==='/virtual-v465-archive' && request.method==='GET'){
      try{return response(await this.v463Report());}catch(e){return response({ok:false,error:String(e)},503);} }
    if (path === '/virtual-v46-archive' && request.method === 'GET') {
      try {return response(await this.virtualReport());}
      catch(e){return response({ok:false,error:String(e)},503);}
    }
    if (path === '/virtual-new-session' && request.method === 'POST') {
      try {await this.ensureMaker();this.maker=this.freshMaker();await this.persistMaker();
        return response(await this.makerReport());}
      catch(e){return response({ok:false,error:String(e)},503);}
    }
    if (path === '/pipeline-audit' && request.method === 'GET') return response(this.pipelineAudit());
    if (path === '/execution-audit' && request.method === 'GET') {
      try { return response(await this.executionAudit(Number(url.searchParams.get('limit') || 5000))); }
      catch (e) { return response({ok:false,error:String(e)},503); }
    }
    if (path === '/actions') {
      try {
        await this.ensureDb();
        const limit = Math.max(1, Math.min(200, Number(url.searchParams.get('limit') || 100)));
        const data: any = await this.env.DB.prepare(`SELECT payload_json
          FROM trader_watch_v4_actions WHERE wallet=? AND epoch=?
          ORDER BY event_at DESC LIMIT ?`).bind(TARGET, this.s.epoch, limit).all();
        return response({ ok: true, version: VERSION,
          rows: (data.results || []).map((r: any) => JSON.parse(r.payload_json)) });
      } catch (e) { return response({ ok: false, error: String(e) }, 503); }
    }
    return response({ ok: false, error: 'NOT_FOUND' }, 404);
  }
}

}

// ===== PUBLIC ENTRYPOINTS FOR THE EXISTING INDEX IMPORTS =====
export import LiveCopyControllerStage7 = M_live_copy_controller_v2_3_stage15.LiveCopyControllerStage7;
export import TraderWatch = M_trader_watch.TraderWatch;
export import MultiCoinEngine = M_multi_coin_watch.MultiCoinEngine;
export const serveLiveCopyDashboard = M_live_copy_dashboard_v2_3_stage15.serveLiveCopyDashboard;
export type LiveDashboardEnv = M_live_copy_dashboard_v2_3_stage15.LiveDashboardEnv;
// Legacy implementations preserved without name collisions:
export import LiveCopyControllerStage14 = M_live_copy_controller_v2_3_stage14.LiveCopyControllerStage7;
export const serveLiveCopyDashboardStage14 = M_live_copy_dashboard_v2_3_stage14.serveLiveCopyDashboard;
