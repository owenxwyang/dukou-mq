"use strict";
const $ = id => document.getElementById(id);
const iconPaths = {
  grid:"M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
  send:"M3 4l18 8-18 8 3-8zm3 8h15",
  list:"M8 5h13M8 12h13M8 19h13M3 5h.5M3 12h.5M3 19h.5",
  book:"M12 6Q7 3 2 5v14q5-2 10 1 5-3 10-1V5Q17 3 12 6v14",
  refresh:"M20 9a8.5 8.5 0 1 0 .1 6M20 4v5h-5",
  plus:"M12 4v16M4 12h16",
  arrow:"M4 12h16m-6-6 6 6-6 6",
  close:"M5 5l14 14M19 5 5 19",
  spark:"M10 4q1 8 8 9-7 1-8 9-1-8-8-9 7-1 8-9ZM19 2v6M16 5h6",
  download:"M4 15v5h16v-5M12 3v12m-5-5 5 5 5-5",
  exit:"M10 4H4v16h6m-1-8h12m-5-5 5 5-5 5",
  check:"M4 12l5 5L20 6",
  repeat:"M20 7H6L3 10m1 7h14l3-3M16 3l4 4-4 4M8 13l-4 4 4 4",
  server:"M3 4h18v6H3zM3 14h18v6H3zM7 7h1m-1 10h1",
  layers:"M2 7l10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5",
  messages:"M3 6l9-4 9 4-9 5zM3 6v12l9 4 9-4V6M12 11v11M8 4l9 5v4",
  ack:"M21 12a9 9 0 1 1-5-8M8 12l4 4 9-10",
  lag:"M4 20V10m6 10V4m6 16v-7m5 7H2",
  clock:"M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0M12 7v5l3 2",
  pending:"M3 5h18v14H3zM3 13h5l2 3h4l2-3h5",
  dead:"M12 3 2 21h20L12 3ZM12 10v4m0 3v.5",
  storage:"M3 6c0-4 18-4 18 0s-18 4-18 0v12c0 4 18 4 18 0V6M3 12c0 4 18 4 18 0",
  down:"M6 9l6 6 6-6",
  up:"M6 15l6-6 6 6"
};
const svg = key => `<svg aria-hidden="true" viewBox="0 0 24 24"><path d="${iconPaths[key]}"></path></svg>`;
const icon = (key, cls="") => `<i class="${cls}">${svg(key)}</i>`;
document.querySelectorAll("[data-i]").forEach(el => {el.innerHTML=svg(el.dataset.i);});
const esc = value => String(value ?? "").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const html = (el,value) => { if (el._last!==value) { el.innerHTML=value; el._last=value; } };
const fmt = n => typeof n==="number" ? n.toLocaleString("en-US") : "–";
const stamp = ms => new Date(ms).toTimeString().slice(0,8);
const nodeName = n => `N0${n}`;
const sum = (a,key) => a.reduce((total,item)=>total+item[key],0);
const kib = size => size<1024 ? `${size} B` : `${(size/1024).toFixed(1)} KiB`;
const empty = (key,tip,action="") => `<div class="empty">${icon(key)}<p>${esc(tip)}</p>${action}</div>`;
const table = (head,rows) => `<div class="table-wrap"><table><thead><tr>${head.map(label=>`<th>${label}</th>`).join("")}</tr></thead><tbody>${rows}</tbody></table></div>`;
const badge = kind => `<span class="tag ${esc(kind)}">${esc(kind)}</span>`;
const pages = {overview:"集群概览",work:"消息工作台",events:"事件记录"};
const roles = {LEADER:"主节点",FOLLOWER:"从节点",CANDIDATE:"候选",QUARANTINED:"已隔离",OFFLINE:"失联"};
const state = {ports:[], cluster:"",leader:0, nodes:[],business:null,confirmed:false,
    page:"overview",expanded:"",last:null,delivery:null,items:[],pending:null,dead:null,
    updating:null,writing:false,noticeTimer:0,stamp:0,skew:0,recordsShown:false};
const topic = () => $("topic").value;
const group = () => $("group").value.trim();
const member = () => $("member").value.trim();
const selection = () => ({topic:topic(),group:group(),member:member()});
const chosen = () => state.business?.groups.find(g=>g.topic===topic() && g.group===group());
const now = () => Date.now()+state.skew;
const requestId = () => "web-"+Array.from(crypto.getRandomValues(new Uint8Array(12)), b=>b.toString(16).padStart(2,"0")).join("");
const sleep = ms => new Promise(resolve=>setTimeout(resolve,ms));

// 只访问启动清单中的回环端口。禁止重定向，用集群标记防止误投到重用端口。
async function exchange(port,path,data,timeout=2200) {
  const controller=new AbortController();
  const timer=setTimeout(()=>controller.abort(),timeout);
  try {
    const headers={};
    if (data) { headers["X-Dukou-Client"]="1"; headers["Content-Type"]="application/json"; }
    if (data && state.cluster) headers["X-Dukou-Cluster"]=state.cluster;
    const response=await fetch(`http://127.0.0.1:${port}${path}`,{method:data?"POST":"GET",headers,
      body:data?JSON.stringify(data):undefined,credentials:"omit",redirect:"error",cache:"no-store",signal:controller.signal});
    const reply=await response.json();
    if (reply.cluster && state.cluster && reply.cluster!==state.cluster) throw new Error("集群身份发生变化");
    return reply;
  } finally { clearTimeout(timer); }
}
async function api(data,write=false) {
  let error="暂时没有主节点";
  const end=Date.now()+(write?5600:2900);
  while (Date.now()<end) {
    const queue=[1,2,3].sort((a,b)=>Number(b===state.leader)-Number(a===state.leader));
    while (queue.length && Date.now()<end) {
      const n=queue.shift();
      let r;
      try { r=await exchange(state.ports[n-1],write?"/v1/command":"/v1/view",data,Math.min(2100,end-Date.now())); }
      catch { error="节点未响应"; continue; }
      if (r.ok) { state.leader=n; return r; }
      if (!["NOT_LEADER","NO_QUORUM","UNAVAILABLE","BUSY"].includes(r.code)) throw new Error(r.error||"请求被拒绝");
      error=r.error;
      const j=queue.indexOf(r.leader);
      if (j>0) queue.unshift(...queue.splice(j,1));
    }
    await sleep(130);
  }
  const e=new Error(error+(write?"。本次写入结果未知，请用原请求重试。":"。业务数据暂未得到多数派确认。"));
  e.uncertain=write;
  throw e;
}
function tell(msg,problem=false) {
  const dlg=document.querySelector("dialog[open] .dialog-error");
  if (dlg && problem) {dlg.hidden=false;dlg.textContent=msg;return;}
  const box=$("notice");
  box.classList.toggle("warn",problem);
  box.textContent=msg;
  box.hidden=false;
  clearTimeout(state.noticeTimer);
  if (state.pending) {
    const again=document.createElement("button"); again.textContent="原请求重试";
    again.onclick=()=>write(state.pending.data,state.pending.done);
    box.append(again);
  } else if(!problem) state.noticeTimer=setTimeout(()=>{box.hidden=true;},4700);
}
async function write(data,done) {
  if (state.writing) return;
  if (state.pending && state.pending.data!==data) { tell("请先确认上一次结果未知的请求。",true);return; }
  if ("topic" in data && !data.topic) { tell("请先创建或选择主题。",true);return; }
  if (!data.requestId) data.requestId=requestId();
  state.writing=true;
  document.body.setAttribute("aria-busy","true");
  try {
    const answer=await api(data,true);
    state.pending=null;
    await done(answer);
    await refresh(true);
  } catch (error) {
    state.pending=error.uncertain?{data,done}:null;
    if (state.pending) document.querySelector("dialog[open]")?.close();
    tell(error.message,true);
  } finally {
    state.writing=false;
    document.body.removeAttribute("aria-busy");
    updateDelivery();
  }
}
async function reload() {
  try {
    if (!state.ports.length) {
      const init=await exchange(Number(location.port),"/v1/status",null,1100);
      if (init.ports.length!==3 || init.ports.some(p=>!Number.isInteger(p)||p<1024||p>65535)) throw new Error("启动清单无效");
      state.ports=init.ports;
      state.cluster=init.cluster;
    }
    state.nodes=await Promise.all(state.ports.map(async(port,i)=>{
      try {return await exchange(port,"/v1/status",null,650);}
      catch {return {node:i+1,ok:false,role:"OFFLINE"};}
    }));
    state.leader=state.nodes.find(n=>n.ok && n.ready)?.node || state.leader;
    if (!state.business) drawNetwork();
    const data=await api({op:"overview"});
    state.business=data;
    state.skew=data.time-Date.now();
    state.confirmed=true;
    state.stamp=Date.now();
    $("alert").hidden=true;
    render();
    if (state.page==="work") await loadDead();
  } catch (e) {
    state.confirmed=false;
    $("alert").textContent=(e.message||"无法连接集群")+" "+(state.stamp?`下方保留 ${stamp(state.stamp)} 的业务快照。`:"请确认本地实例仍在运行。");
    $("alert").hidden=false;
    drawNetwork();
  }
}
async function refresh(force=false) {
  if (state.updating) {
    await state.updating;
    if (!force || state.updating) return;
  }
  state.updating=reload().finally(()=>{ state.updating=null; });
  await state.updating;
}

function nodeCard(n,master=false) {
  if (!n) return "";
  const role=roles[n.role]||"不可用";
  const data=n.ok?`提交 ${fmt(n.commitIndex)}`:"未响应";
  return `<div class="node ${master?"master":""} ${n.ok?"":"offline"}" data-node="${n.node}">
    <div class="node-row">${icon("server")}<b>${nodeName(n.node)}</b><em>${role}</em></div>
    <div class="node-data"><span class="mono">:${state.ports[n.node-1]}</span><span>${data}</span></div></div>`;
}
function drawNetwork() {
  const count=state.nodes.filter(n=>n.ok).length;
  $("network").classList.toggle("off",count<3);
  html($("network"),`<i class="dot"></i>${count} / 3 在线`);
  $("readMode").textContent=state.confirmed?`业务视图经 ${nodeName(state.leader)} 多数派确认 · 节点状态为本地采样`:"等待多数派确认";
  if (!state.nodes.length) return;
  const primary=state.nodes.find(n=>n.ok && n.ready && n.node===state.leader);
  const active=primary || state.nodes.find(n=>n.ok) || state.nodes[0];
  const rest=state.nodes.filter(n=>n!==active);
  const lag=rest.map(n=>primary&&n.ok?Math.max(0,primary.commitIndex-n.commitIndex):null);
  const divergent=primary && rest.some(n=>n.ok && n.commitIndex===primary.commitIndex && n.prefixHash!==primary.prefixHash);
  const healthy=primary && count===3 && state.confirmed && !divergent;
  const title=!state.confirmed?"等待多数派确认":!primary?"正在选举":count<3?"部分节点离线":divergent?"提交摘要不一致":
    lag.some(x=>x>0)||rest.some(n=>n.term!==primary.term || n.lastIndex!==primary.lastIndex || n.commitIndex!==primary.commitIndex)?"副本追赶中":"副本已同步";
  const status=state.confirmed?"多数派已确认":"正在核对主节点";
  const main=primary?nodeName(primary.node):"—";
  const storage=primary?`主节点 WAL · ${kib(primary.walBytes)} / ${primary.walMaxBytes>>20} MiB`:"主节点 WAL 暂不可用";
  const wires=`<div class="wires"><svg viewBox="0 0 160 180" preserveAspectRatio="none" aria-hidden="true">
      <path class="${lag[0]===null?"cut":""}" d="M0 90C66 90 60 40 104 40H160"/>
      <path class="${lag[1]===null?"cut":""}" d="M0 90C66 90 60 140 104 140H160"/>
      <circle cx="0" cy="90" r="3.5"/><circle cx="160" cy="40" r="3.5"/><circle cx="160" cy="140" r="3.5"/>
    </svg>${lag.map((l,i)=>`<span class="lag${i}">${l===null?"待连接":`差 ${l} 条`}</span>`).join("")}</div>`;
  html($("topology"),`<div class="hero-info">
    <span class="overline ${healthy?"":"issue"}"><i class="dot"></i>${status}</span>
    <div class="hero-title">${title}</div>
    <div class="hero-metrics"><div><label>主节点</label><b>${main}</b></div><div><label>任期</label><b>${fmt(primary?.term)}</b></div>
    <div><label>提交位置</label><b>${fmt(primary?.commitIndex)}</b></div></div>
    <div class="storage">${icon("storage")} ${storage}</div></div>
    <div class="diagram">${nodeCard(active,!!primary)}${wires}<div class="peers">${rest.map(n=>nodeCard(n)).join("")}</div></div>`);
  const rows=state.nodes.map(n=>`<tr><td class="mono">${nodeName(n.node)} · :${state.ports[n.node-1]}</td>
    <td>${roles[n.role]||"不可用"}</td><td>${fmt(n.term)}</td><td>${fmt(n.lastIndex)}</td><td>${fmt(n.commitIndex)}</td>
    <td>${primary&&n.ok?Math.max(0,primary.commitIndex-n.commitIndex):"–"}</td>
    <td>${n.ok?kib(n.walBytes):"–"}</td><td>${n.ok?esc(n.recovery):esc(n.error||"无法连接")}<div class="hash mono">${esc(n.prefixHash?.slice(0,14))}</div></td></tr>`).join("");
  html($("nodeDetails"),table(["节点 / 端口","角色","任期","日志末尾","已提交","提交差距","WAL","恢复 / 前缀摘要"],rows));
}

function renderOverview(data) {
  const g=data.groups;
  const metrics=[
    ["messages","消息总数",fmt(data.sent),"","含手动重投的新消息"],
    ["ack","累计确认",fmt(data.acked),"","所有组成功确认的总次数"],
    ["lag","消费积压",fmt(sum(g,"lag")),"metric-blue","各组未完成数之和，含待确认、延迟、退避"],
    ["pending","待确认",fmt(sum(g,"inflight")),"","已领取且未完成的投递"],
    ["clock","延迟 / 退避",`${sum(data.topics,"delayed")} <small>/</small> ${sum(g,"backoff")}`,"metric-orange","尚未到期的消息数 / 各组退避等待数"],
    ["dead","死信",fmt(sum(g,"dead")),"metric-red","各组尚未重投的死信数"]
  ];
  html($("stats"),metrics.map(([glyph,label,value,color,tip])=>`<div class="metric" title="${tip}">
    <div class="metric-top">${icon(glyph,color)}${label}</div><strong>${value}</strong></div>`).join(""));
  $("topicCount").textContent=data.topics.length;
  $("groupCount").textContent=g.length;
  const rows=data.topics.map((t,i)=>`<tr class="interactive" data-open="${t.topic}">
    <td><button class="name" title="打开 ${t.topic}">${icon("layers","tone"+i%4)}${t.topic}</button></td>
    <td><div class="chips">${t.ends.map((last,p)=>`<span class="chip" title="分区 ${p} 的下一偏移量">P${p}<b>${last}</b></span>`).join("")}</div></td>
    <td class="num">${fmt(t.messages)}</td><td class="num">${t.delayed}</td><td class="right">${icon("arrow","chevron")}</td></tr>`).join("");
  html($("topicTable"),rows?table(["主题名","分区与末端位置","消息数","延迟",""],rows):
    empty("layers","还没有主题，创建后就能开始收发。",'<button class="text" id="emptyCreate">创建第一个主题 →</button>'));
  const groups=g.map(row=>{
    const id=row.topic+":"+row.group, expanded=state.expanded===id;
    const memberInfo=row.members.map(m=>`${m.member} → ${m.assigned.map(p=>"P"+p).join("、")||"待分配"}`).join("　");
    const positions=row.partitions.map(part=>`<span class="chip">P${part.partition} <b>${part.cursor} / ${part.end}</b></span>`).join("");
    return `<tr data-expand="${id}" class="interactive">
      <td><button class="name" aria-expanded="${expanded}">${row.group}${icon(expanded?"up":"down","chevron")}</button><p class="sub">${row.topic}</p></td>
      <td class="num">${row.members.length}</td><td class="num">${row.lag}</td><td class="num">${row.inflight}</td>
      <td class="num">${row.backoff+row.retryReady}</td><td>${row.dead?`<span class="tag dead">${row.dead}</span>`:"0"}</td>
      <td class="right"><button class="text" data-open="${row.topic}" data-group="${row.group}">消费</button></td></tr>
      ${expanded?`<tr class="more"><td colspan="7"><p>第 ${row.generation} 代 · ${memberInfo||"暂无活跃成员"}</p>
      <p class="hint">连续位点 / 分区末端</p><div class="chips">${positions}</div></td></tr>`:""}`;
  }).join("");
  html($("groupTable"),groups?table(["组名 / 主题","成员","积压","待确认","重试","死信",""],groups):
    empty("pending","在工作台加入消费组或拉取消息后，这里会显示独立进度。"));
  const lines=data.events.slice(0,Math.min(10,Math.max(4,data.topics.length+data.groups.length+2))).map(e=>`<div class="event">
    <i class="bullet ${esc(e.kind)}"></i><div><div class="row">${badge(e.kind)}<span>${esc(e.topic||"集群")}${e.group?" / "+esc(e.group):""}</span></div>
    <p>${esc(e.detail)}</p></div><time>${stamp(e.time)}</time></div>`).join("");
  html($("recent"),lines||empty("list","尚无事件"));
}
function options(id,names,all="") {
  const el=$(id), prev=el.value;
  const values=names.map(n=>`<option value="${esc(n)}">${esc(n)}</option>`).join("");
  html(el,(all?`<option value="">${all}</option>`:"")+values);
  if (names.includes(prev)) el.value=prev;
}
function renderEvents(data) {
  const names=data.topics.map(t=>t.topic);
  options("eventTopic",names,"全部主题");
  options("eventKind",["主题","写入","领取","确认","退避","死信","重投","分配","任期"],"全部类型");
  const filter=$("eventTopic").value, kind=$("eventKind").value;
  const rows=data.events.filter(e=>(!filter||e.topic===filter)&&(!kind||e.kind===kind));
  $("eventCount").textContent=rows.length;
  const events=rows.map(e=>`<tr><td><time>${stamp(e.time)}</time></td><td class="index">#${e.index}</td>
    <td>${badge(e.kind)}</td><td class="mono">${esc(e.topic||"—")}</td><td class="mono">${esc(e.group||"—")}</td>
    <td class="event-detail">${esc(e.detail)}</td></tr>`).join("");
  html($("eventList"),events?table(["本机时间","提交位置","事件","主题","消费组","详情"],events):empty("list","当前筛选条件没有事件。"));
}
function renderWork() {
  const data=state.business;
  if (!data) return;
  const current=data.topics.find(t=>t.topic===topic());
  $("contextInfo").textContent=current?`${current.ends.length} 个分区 · ${current.messages} 条消息 · ${current.delayed} 条延迟`:"尚无主题，请先创建一个。";
  $("exampleTopic").hidden=!!current;
  $("topic").disabled=!current;
  const names=[...new Set(["shipping","audit",...data.groups.filter(g=>g.topic===topic()).map(g=>g.group)])];
  html($("groupOptions"),names.map(name=>`<option value="${name}"></option>`).join(""));
  html($("quickGroups"),"切换组 "+names.map(name=>`<button type="button" class="${group()===name?"selected":""}" data-choose="${name}">${name}</button>`).join(""));
  const row=chosen();
  $("activeGroup").textContent=row?`${row.topic} / ${row.group} · 第 ${row.generation} 代`:"";
  const nums=row?[["可领",row.ready],["积压",row.lag],["待确认",row.inflight],["延迟",row.delayed],["退避",row.backoff],
    ["重试就绪",row.retryReady],["已确认",row.acked],["死信",row.dead]]:[];
  html($("workStats"),row?`<div class="work-stats">${nums.map(([title,value])=>`<div>${title}<b>${value}</b></div>`).join("")}</div>`:
    empty("pending","当前主题中尚无此组的进度。点击「加入 / 续租」或「拉取一条」建立消费组。"));
  if (!row?.dead) html($("deadList"),"");
  updateDelivery();
}
function render() {
  const data=state.business;
  $("updated").textContent=`更新于 ${stamp(state.stamp)}`;
  drawNetwork();
  options("topic",data.topics.map(t=>t.topic));
  renderOverview(data);
  renderWork();
  renderEvents(data);
}
async function loadDead() {
  const row=chosen();
  if (!row?.dead) { html($("deadList"),"");return; }
  const answer=await api({op:"dead",topic:row.topic,group:row.group,after:0,limit:50});
  if (topic()!==row.topic || group()!==row.group) return;
  const rows=answer.items.map(m=>`<tr><td class="mono">${m.messageId}</td><td>${esc(m.businessId)}</td>
    <td>${esc(m.reason)} · ${m.attempt} 次</td><td><pre class="payload">${esc(m.body)}</pre></td>
    <td><button class="text" data-redrive="${m.messageId}">重新投递</button></td></tr>`).join("");
  html($("deadList"),rows?`<h3>待处理死信${answer.more?"（前 50 条）":""}</h3>`+table(["消息号","业务 ID","最后失败","内容","操作"],rows):"");
}
function updateDelivery() {
  const d=state.delivery;
  const left=d?Math.max(0,(d.until-now())/1000):0;
  const same=d && d.topic===topic() && d.group===group() && d.member===member();
  const expired=d && (left===0 || (same && chosen() && chosen().generation>d.generation));
  if (expired) {
    state.delivery=null;
    $("consumerHint").textContent="投递已超时或成员代次改变。请等待退避结束后重新拉取。";
  }
  const live=!!state.delivery;
  $("ackButtons").hidden=!live;
  $("delivery").classList.toggle("live",live);
  $("poll").disabled=live;
  for(const id of ["group","member","topic"]) $(id).disabled=live || (id==="topic" && !topic());
  $("quickGroups").querySelectorAll("button").forEach(b=>b.disabled=live);
  $("create").disabled=live;
  if (!live) {
    html($("delivery"),empty("pending","等待领取消息"));
    return;
  }
  html($("delivery"),`<div class="flex between"><strong class="mono">${d.messageId} · P${d.partition} / ${d.offset}</strong>
    <span class="tag ${left<2?"warn":""}">剩余 ${left.toFixed(1)} 秒</span></div>
    <pre>${esc(d.body)}</pre><p class="hint">${esc(d.businessId)} · 第 ${d.attempt} 次 · ${esc(d.delivery)}</p>`);
}
function fill() {
  const id="ORDER-"+new Date().toISOString().slice(11,23).replace(/\D/g,"");
  $("biz").value=id; $("key").value="shop-7";
  $("body").value=JSON.stringify({order:id,event:"包裹已出库",items:2},null,2);
  countBytes();
}
function countBytes() {
  $("byteCount").textContent=`${new TextEncoder().encode($("body").value).length} / 4096 字节`;
}
function switchGroup() {
  $("consumerHint").textContent="拉取会自动加入当前组，组间进度独立。";
  renderWork();
  loadDead().catch(e=>tell(e.message,true));
}
function switchTopic() {
  $("records").hidden=true;
  $("sentResult").textContent="多数派提交后显示消息号和分区位置。";
  $("sentResult").classList.remove("ok");
  switchGroup();
}
function openWork(name,groupName) {
  if (state.delivery && (name!==topic() || (groupName && groupName!==group()))) {
    tell("请先处理工作台里待确认的消息，再切换主题或消费组。",true);return;
  }
  $("topic").value=name;
  if (groupName) $("group").value=groupName;
  switchTopic();
  location.hash="work";
}
function route() {
  const hash=location.hash.slice(1);
  state.page=Object.prototype.hasOwnProperty.call(pages,hash)?hash:"overview";
  for (const id of Object.keys(pages)) $(id).hidden=id!==state.page;
  for (const item of document.querySelectorAll("[data-route]")) {
    if (item.dataset.route===state.page) item.setAttribute("aria-current","page");else item.removeAttribute("aria-current");
  }
  $("pageTitle").textContent=pages[state.page];
  document.title=pages[state.page]+" · 渡口 MQ";
  window.scrollTo(0,0);
  if (state.business) render();
  refresh();
}

function openDialog(id) {
  const dlg=$(id);
  dlg.querySelector(".dialog-error").hidden=true;dlg.showModal();
}
function createTopic(name,partitions) {
  write({op:"create",topic:name,partitions},async r=>{
    $("newTopic").close();
    await refresh(true);
    $("topic").value=r.topic;
    switchTopic();
    tell(`主题 ${r.topic} 已就绪，共 ${r.partitions} 个分区。`);
  });
}
$("create").onclick=()=>openDialog("newTopic");
$("topicForm").onsubmit=e=>{
  e.preventDefault();
  createTopic($("newName").value.trim(),Number($("parts").value));
};
$("exampleTopic").onclick=()=>createTopic("orders",3);
$("fill").onclick=fill;
$("body").oninput=countBytes;
$("topic").onchange=switchTopic;
$("group").oninput=switchGroup;
$("producer").onsubmit=e=>{
  e.preventDefault();
  const body=$("body").value;
  if (new TextEncoder().encode(body).length>4096) {tell("消息正文不能超过 4096 个 UTF-8 字节。",true); return;}
  const delayMs=Number($("delay").value);
  write({op:"send",topic:topic(),businessId:$("biz").value.trim(),key:$("key").value,body,delayMs},r=>{
    const info=`${r.duplicate?"重复请求已去重":"已提交"} ${r.messageId} · P${r.partition} / ${r.offset} · ${delayMs?"到期 "+stamp(r.availableAt):"立即可投递"}`;
    $("sentResult").textContent=info;
    $("sentResult").classList.add("ok");
    $("records").hidden=true;
    $("notice").hidden=true;
  });
};
$("join").onclick=()=>{
  write({op:"join",...selection()},r=>{
    $("consumerHint").textContent=`第 ${r.generation} 代 · ${r.assigned.length?"负责 "+r.assigned.map(i=>"P"+i).join("、"):"未分配到分区"} · 成员租约至 ${stamp(r.memberUntil)}`;
  });
};
$("leave").onclick=()=>{
  write({op:"leave",...selection()},r=>{
    state.delivery=null;
    $("consumerHint").textContent=`已退出。当前代次 ${r.generation}，原有的投递号不再有效。`;
  });
};
$("poll").onclick=()=>{
  const target=selection();
  write({op:"poll",...target,limit:1},r=>{
    const m=r.messages[0];
    if (m) {
      $("topic").value=target.topic;
      $("group").value=target.group;
      $("member").value=target.member;
      state.delivery={...m,...target};
    }
    $("consumerHint").textContent=m ? `第 ${r.generation} 代 · 请在租约内确认，超时后将退避或进入死信。` :
      r.assigned.length?"暂无可领取消息。请检查延迟、退避、其他成员的分配和未确认投递。":"当前成员还未分到分区。";
    updateDelivery();
    if (m) $("ackButtons").scrollIntoView({block:"nearest"});
  });
};
for (const op of ["ack","nack"]) {
  $(op).onclick=()=>{
    const d=state.delivery;
    if (!d) return;
    write({op,topic:d.topic,group:d.group,member:d.member,delivery:d.delivery},r=>{
      state.delivery=null;
      const msg=op==="ack"?`${d.messageId} 已确认，P${d.partition} 连续位点 ${r.cursor??"已更新"}。`:
        r.dead?`${d.messageId} 已进入死信，请在组内进度中处理。`:`${d.messageId} 进入退避，${stamp(r.retryAt)} 后可重试。`;
      $("consumerHint").textContent=msg; tell(msg);
    });
  };
}
$("redrive").onclick=()=>{
  write({op:"redrive",...state.dead},r=>{
    $("redriveModal").close();
    tell(`已从 ${r.source} 重投为 ${r.messageId}，请在原组拉取。`);
  });
};
$("loadRecords").onclick=async()=>{
  if (!topic()) {tell("请选择主题。",true);return;}
  const current=topic();
  try {
    let records=[],after=0,more=true;
    while (more) {
      const page=await api({op:"records",topic:current,after,limit:100});
      if (topic()!==current) return;
      records=records.concat(page.items);
      more=page.more;after=page.after;
      if (records.length>=300) break;
    }
    const rows=records.reverse().map(m=>`<tr><td class="mono">${m.messageId}</td><td>P${m.partition} / ${m.offset}</td>
      <td>${esc(m.businessId)}</td><td>${esc(m.key)}</td><td>${stamp(m.availableAt)}</td>
      <td><pre class="payload">${esc(m.body)}</pre></td></tr>`).join("");
    html($("records"),(more?"<h3>仅列出最早 300 条，完整记录请用命令行查询。</h3>":"")+
      (rows?table(["消息","位置","业务 ID","键","可投递时间","正文"],rows):empty("list","此主题暂无消息。")));
    $("records").hidden=false;
  } catch(e) {tell(e.message,true);}
};
document.addEventListener("click",e=>{
  const el=e.target.closest("[data-open],[data-choose],[data-expand],[data-close],[data-redrive],#emptyCreate");
  if (!el) return;
  const d=el.dataset;
  if (el.id==="emptyCreate") openDialog("newTopic");
  if ("close" in d) el.closest("dialog").close();
  if (d.open) openWork(d.open,d.group);
  if (d.expand) {
    state.expanded=state.expanded===d.expand?"":d.expand;
    renderOverview(state.business);
  }
  if (d.choose && !state.delivery) { $("group").value=d.choose; switchGroup(); }
  if (d.redrive) {
    state.dead={topic:topic(),group:group(),messageId:d.redrive};
    $("redriveText").textContent=`为 ${group()} 组把 ${d.redrive} 作为新消息追加到原分区末尾。其他组不会再次收到它。`;
    openDialog("redriveModal");
  }
});
$("eventTopic").onchange=$("eventKind").onchange=()=>{if(state.business)renderEvents(state.business);};
$("reload").onclick=()=>refresh(true);
window.addEventListener("hashchange",route);
fill();route();
setInterval(()=>{if (!document.hidden) refresh();},1500);
setInterval(()=>{if (state.delivery) updateDelivery();},200);
document.addEventListener("visibilitychange",()=>{if (!document.hidden)refresh();});
