// LIVE COPY V3.6 — same Worker Telegram alerts, no trading calls.
// Import in existing index.ts and invoke runLiveCopyAlerts(env) from scheduled().
// Existing DO storage holds notification state; no extra binding / D1.
export type AlertEnv={TELEGRAM_BOT_TOKEN?:string;TELEGRAM_CHAT_ID?:string|number;LIVE_COPY_ADMIN_TOKEN?:string};
type AlertStorage={get<T>(key:string):Promise<T|undefined>;put(key:string,value:unknown):Promise<void>};
const KEY='live_copy_telegram_alert_state_v1';
const MIN = 60000;
const LIFECYCLE = new Set(['STOP','LIVE_HALTED','START_AUTO_SYNC_LIVE','START_AUTO_SYNC_DRY_RUN','DEDUP_CAP_STOP']);
const clean = v => String(v ?? '').replace(/[^a-zA-Z0-9_: .+/-]/g,'').slice(0,100);
function when(at) {
  return new Intl.DateTimeFormat('bg-BG',{timeZone:'Europe/Sofia',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(new Date(at));
}
export function blank():any {return {v:1,baseline:false,baselineAt:0,mode:null,startedAt:null,seen:[],faults:{},rateActive:false,lastRateAt:0,lastRateNotice:0};}
function condition(s,id,bad,notice,recovery,lines,threshold=2){
  const f=s.faults[id]||{active:false,bad:0,good:0};
  if(bad){
    f.good=0;f.bad=Math.min(threshold,f.bad+1);
    if(!f.active&&f.bad>=threshold){f.active=true;lines.push(notice);}
  }else{
    f.bad=0;
    if(f.active){f.good=Math.min(2,f.good+1);if(f.good>=2){f.active=false;f.good=0;lines.push(recovery);}}
    else f.good=0;
  }
  s.faults[id]=f;
}
function clear(s,id){s.faults[id]={active:false,bad:0,good:0};}
function modeLabel(d){return d.mode==='RUNNING'?(d.session_kind==='LIVE'?'RUNNING / LIVE':'RUNNING / DRY RUN'):'STOPPED';}
function lifecycleLine(e){
  const t=when(e.at);
  if(e.kind==='STOP')return `🛑 ${t} · LIVE COPY спрян ръчно. Позициите не се затварят автоматично.`;
  if(e.kind==='LIVE_HALTED'||e.kind==='DEDUP_CAP_STOP')return `🚨 ${t} · LIVE COPY спрян от защита. ${clean(e.reason||'SAFETY_HALT')}${e.coin?' · '+clean(e.coin):''}. Провери позициите.`;
  return `▶️ ${t} · START ${e.kind==='START_AUTO_SYNC_LIVE'?'LIVE':'DRY RUN'} · ново стартиране регистрирано.`;
}
function meterEvent(m){
  if(!m||!Number.isFinite(m.at)||m.at<=0)return null;
  return {id:'meter:'+m.at+':'+clean(m.module)+':'+clean(m.endpoint)+':'+clean(m.route)+':'+clean(m.origin),at:m.at,
    label:`${clean(m.module)} / ${clean(m.endpoint)} / ${clean(m.route)} / ${clean(m.origin)}`};
}
// Pure transition reducer: all time and input injected, easy to test.
export function evaluate(old:any, result:any, now:number){
  const s:any=JSON.parse(JSON.stringify(old)),lines:string[]=[];
  const d=result.data;
  condition(s,'worker',!d,`🚨 WATCHDOG: LIVE COPY Worker не отговаря (${clean(result.error)}). Провери Cloudflare.`,
    '✅ Връзката към LIVE COPY Worker е възстановена.',lines);
  if(!d)return {state:s,lines};
  const first=!s.baseline;
  const events=(Array.isArray(d.events)?d.events:[]).filter(e=>e&&typeof e.id==='string'&&Number.isFinite(e.at)&&e.at>0&&e.at<=now+30000).sort((a,b)=>a.at-b.at);
  const seen=new Set<string>(s.seen);
  const fresh=events.filter(e=>!seen.has(e.id));
  let lifecycle:any[]=[];
  if(first){
    s.baseline=true;s.baselineAt=now;
    lines.push(`🔔 ALERTS активирани. LIVE COPY: ${modeLabel(d)}. READ: ${clean(d.proxy_read)} · WRITE: ${clean(d.proxy_write)}.`);
    for(const e of fresh.filter(e=>LIFECYCLE.has(e.kind)&&e.at>=now-MIN))lines.push(lifecycleLine(e));
  }else{
    lifecycle=fresh.filter(e=>LIFECYCLE.has(e.kind)&&e.at>=s.baselineAt-30000);
    for(const e of lifecycle)lines.push(lifecycleLine(e));
    const last=lifecycle.at(-1);
    const eventMode=last?(last.kind.startsWith('START_')?'RUNNING':'STOPPED'):null;
    if((s.mode!==d.mode||d.mode==='RUNNING'&&s.startedAt!==d.started_at)&&eventMode!==d.mode){
      lines.push(d.mode==='STOPPED'?'🛑 LIVE COPY вече е STOPPED (причината не е потвърдена от събитие).':'▶️ LIVE COPY е възобновен: '+modeLabel(d)+'.');
    }
  }
  s.mode=d.mode;s.startedAt=d.started_at??null;
  for(const e of events)seen.add(e.id);
  const badProxy=!["OK","DIRECT"].includes(d.proxy_read)||!["OK","DIRECT"].includes(d.proxy_write);
  condition(s,'proxy',badProxy,`🚨 PROXY / TUNNEL недостъпен или неправилно настроен. READ=${clean(d.proxy_read)} · WRITE=${clean(d.proxy_write)}. Провери VPS и тунела; при нужда управлявай позициите в Hyperliquid.`,
    `✅ PROXY / TUNNEL възстановен. READ=${clean(d.proxy_read)} · WRITE=${clean(d.proxy_write)}.`,lines);
  const w=d.source;
  const lag=w?.last_poll?Math.max(0,now-w.last_poll):null;
  if(d.mode==='RUNNING'){
    condition(s,'watcher',d.source_error===true||!w||w.active!==true||lag===null||lag>2*MIN,
      `🚨 WATCHER няма актуални данни. ${d.source_error?'Source недостъпен':!w?.active?'WATCHER STOPPED':`последно обновяване ${lag===null?'неизвестно':Math.round(lag/1000)+' сек.'}`}.`,
      '✅ WATCHER отново получава актуални данни.',lines);
    // getAlarm() can be null during a running alarm. Heartbeat includes idle syncs.
    // Durable heartbeat is persisted every 15s; allow that uncertainty when sampling.
    const beat=Number(d.sync_last_ok_at)||Number(d.started_at)||0;
    const backoffUntil=Math.max(Number(d.rate_backoff_until)||0,Number(w?.retry_after)||0);
    if(d.alarm_known===true&&beat>0&&(backoffUntil<=now||now-beat<=75_000)){
      const stalled=now-beat>75_000;
      condition(s,'alarm',stalled,
        `🚨 LIVE COPY е RUNNING, но няма потвърдена синхронизация от ${Math.round((now-beat)/1000)} сек. Провери системата.`,
        '✅ LIVE COPY синхронизацията е възстановена.',lines,1);
    }
    condition(s,'arm',d.session_kind==='LIVE'&&d.live_armed!==true,
      '🚨 LIVE COPY е RUNNING, но LIVE разрешението не е потвърдено.',
      '✅ LIVE разрешението отново е потвърдено.',lines);
  }else{for(const id of ['watcher','alarm','arm'])clear(s,id);}
  condition(s,'reset',d.reset_incomplete===true,'🚨 FULL RESET остава незавършен. Не стартирай търговия преди проверка.',
    '✅ Маркерът за незавършен RESET е изчистен.',lines,1);
  const rateEvents:any[]=first?[]:fresh.filter(e=>!LIFECYCLE.has(e.kind)&&e.reason==='HTTP_429'&&e.at>=s.baselineAt-30000).map(e=>({at:e.at,label:clean(e.kind)+(e.coin?' / '+clean(e.coin):'')}));
  for(const m of [d.controller_last429,w?.last429]){
    const e=meterEvent(m);if(!e)continue;
    if(!first&&!seen.has(e.id)&&e.at>=s.baselineAt-30000)rateEvents.push(e);
    seen.add(e.id);
  }
  const backoff=Math.max(Number(d.rate_backoff_until)||0,Number(w?.retry_after)||0);
  const ongoing=backoff>now;
  if(rateEvents.length||ongoing){
    if(rateEvents.length)s.lastRateAt=Math.max(s.lastRateAt,...rateEvents.map(e=>e.at));
    if(ongoing)s.lastRateAt=now;
    if(!s.rateActive||now-s.lastRateNotice>=5*MIN){
      const labels=[...new Set(rateEvents.map(e=>e.label))].slice(0,5).join('\n');
      lines.push(`⚠️ API LIMIT / HTTP 429${s.rateActive?' · продължава':''}.${labels?'\n'+labels:''}${ongoing?'\nBACKOFF до '+when(backoff):''}\nНе изпращай повторно неизяснен ордер.`);
      s.lastRateNotice=now;
    }
    s.rateActive=true;
  }else if(s.rateActive&&now-s.lastRateAt>=2*MIN){
    lines.push('✅ API BACKOFF приключи; няма нови наблюдавани HTTP 429 през последните 2 минути.');
    s.rateActive=false;
  }
  s.seen=[...seen].slice(-256);
  return {state:s,lines};
}

async function send(env:AlertEnv,lines:string[],now:number){
  if(!lines.length)return;
  const head='HYPERLIQUID · LIVE COPY\n'+when(now)+' · Sofia\n\n';
  let chunks:string[]=[],buf=head;
  for(const line of lines){if(buf.length+line.length+2>3600){chunks.push(buf);buf=head;}buf+=line+'\n\n';}if(buf!==head)chunks.push(buf);
  for(const text of chunks){
    let r:Response,d:any;
    try{r=await fetch('https://api.telegram.org/bot'+env.TELEGRAM_BOT_TOKEN+'/sendMessage',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({chat_id:env.TELEGRAM_CHAT_ID,text}),redirect:'manual',signal:AbortSignal.timeout(10000)});d=await r.json();}catch{throw Error('TELEGRAM_NETWORK_OR_RESPONSE_ERROR');}
    if(!r.ok||d?.ok!==true)throw Error('TELEGRAM_DELIVERY_FAILED_HTTP_'+r.status);
  }
}

export async function processLiveCopyAlerts(storage:AlertStorage,env:AlertEnv,data:any){
  if(!/^[0-9]+:[A-Za-z0-9_-]+$/.test(env.TELEGRAM_BOT_TOKEN||'')||!/^(-?[0-9]+|@[A-Za-z0-9_]+)$/.test(String(env.TELEGRAM_CHAT_ID??'')))throw Error('TELEGRAM_CONFIG_MISSING_OR_INVALID');
  const old=await storage.get<any>(KEY)||blank();
  if(old.v!==1)throw Error('ALERT_STATE_SCHEMA_INVALID');
  const now=Date.now();const next=evaluate(old,{data,error:null},now);
  await send(env,next.lines,now);
  if(JSON.stringify(old)!==JSON.stringify(next.state))await storage.put(KEY,next.state);
  return {ok:true,alerts:next.lines.length};
}
// Runs in the root Worker's existing cron, even while trading is STOPPED.
export async function runLiveCopyAlerts(env:AlertEnv & {LIVE_COPY_CONTROLLER?:any}){
  if(!env.LIVE_COPY_ADMIN_TOKEN||!env.LIVE_COPY_CONTROLLER)throw Error('ALERT_CONTROLLER_CONFIG_MISSING');
  const ns=env.LIVE_COPY_CONTROLLER;
  const stub=ns.get(ns.idFromName('live-copy-v23'));
  const r=await stub.fetch(new Request('https://live-copy.internal/telegram-alert-tick',{method:'POST',headers:{authorization:'Bearer '+env.LIVE_COPY_ADMIN_TOKEN}}));
  if(!r.ok)throw Error('LIVE_COPY_ALERT_TICK_HTTP_'+r.status);
  return r.json();
}
