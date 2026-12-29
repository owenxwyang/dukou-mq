<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; base-uri 'none'">
<title>渡口 MQ · 实测报告</title>
<style>
:root{font:15px/1.65 -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;color:#1c3439;background:#f2f6f4;--mono:"SFMono-Regular",Menlo,monospace;--line:#dde7e2;--green:#067663;--blue:#546bc5;--muted:#5d7679}
*{box-sizing:border-box}body,h1,h2,h3,p{margin:0}a{color:var(--green);text-underline-offset:4px}button,input,select{font:inherit;color:inherit;cursor:pointer}button,select{border:1px solid #d1dfd8;background:#fff;border-radius:8px;padding:7px 13px}button[aria-pressed=true]{background:var(--green);color:white;border-color:var(--green)}button:focus-visible,select:focus-visible{outline:3px solid #82c6b6;outline-offset:3px}
main,header>div{width:min(1150px,92%);margin:auto}
header{background:#113840;color:white;padding:30px 0 35px;position:relative}
header>div{display:flex;flex-wrap:wrap;align-items:center;gap:16px;justify-content:space-between}
header p{color:#b8ded8;font-size:14px}
h1{font-size:clamp(27px,4vw,36px);font-weight:630;letter-spacing:-.03em;margin:9px 0 3px}
.logo{font-weight:650;letter-spacing:.04em;color:#a8efcf}
.head-label{border-radius:7px;padding:5px 12px;font-size:13px;background:#225259;color:#d1f9f0;border:1px solid #467473}
main{padding:26px 0 42px}
section,.metric{background:white;border:1px solid var(--line);border-radius:15px;min-width:0}
section{padding:24px 27px;margin-top:18px}
h2{font-size:21px;line-height:1.4}h3{font-size:16px}
.between,.legend,.controls,.links{display:flex;align-items:center;flex-wrap:wrap;gap:10px}
.between{justify-content:space-between}
.note,small,footer{font-size:13px;color:var(--muted)}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:15px}
.metric{padding:19px 22px}.metric h3{font-size:14px;font-weight:520;color:#4a6669}
.big{font:560 29px/1.3 var(--mono);letter-spacing:-.05em;margin:7px 0}
.green{color:var(--green)}.blue{color:var(--blue)}
.legend{font-size:13px;gap:20px;margin-top:18px}
.legend b:before{display:inline-block;content:"";border-radius:50%;height:9px;width:9px;background:currentColor;margin-right:6px}
#graph{margin:9px 0 0;min-height:150px;touch-action:pan-y}
#graph svg{width:100%;height:auto;display:block;overflow:visible}
#graph text{font:13px var(--mono);fill:var(--muted)}
.slider{display:grid;grid-template-columns:100px 1fr auto;gap:20px;align-items:center;padding:13px 17px;border-radius:10px;background:#f3f7f5}
.slider strong{font-family:var(--mono)}input{width:100%;min-width:90px;accent-color:var(--green)}.slider span{font:550 14px var(--mono)}
.intro{font-size:14px;color:#486266;margin-top:9px}
.table{overflow:auto;margin:16px 0 10px}
table{border-collapse:collapse;width:100%;font-size:13px;text-align:left}
td,th{white-space:nowrap;padding:12px;border-bottom:1px solid var(--line);font-variant-numeric:tabular-nums}th{background:#f3f7f6;font-weight:520;color:#4b6667}
td:first-child,th:first-child{padding-left:15px}
.raw{display:flex;align-items:center;flex-wrap:wrap;gap:13px;font-size:13px;margin-top:14px}
.flow{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-top:15px}
.flow>div{padding:16px;border:1px solid #cde7dc;background:#f2faf6;border-radius:11px;overflow-wrap:anywhere}
code,.mono{font:13px/1.6 var(--mono);overflow-wrap:anywhere}
.flow code{color:#0e6553}
.flow h3{font-size:14px;margin-bottom:6px}
select{max-width:100%;font-family:var(--mono);font-size:13px}
.status{font-size:12px;color:var(--green);background:#def4e9;border-radius:5px;padding:2px 8px;white-space:nowrap}
.case{display:grid;grid-template-columns:80px 1fr auto;gap:15px;border-top:1px solid var(--line);padding:13px 0;align-items:start}
.case p{font-weight:530;font-size:14px}.case .note{font-weight:400;font-size:12px;margin-top:3px}
.case time{font:13px/1.8 var(--mono);color:#617977}
#cases{margin-top:16px}
.links{font-size:13px;gap:16px}
details{border-top:1px solid var(--line);margin-top:15px;padding-top:14px}
summary{cursor:pointer;font-weight:550}
footer{padding:24px 2px 6px;overflow-wrap:anywhere}
@media(max-width:760px){.grid,.flow{grid-template-columns:1fr 1fr;gap:9px}.metric,section{padding:17px}.big{font-size:23px}.slider{grid-template-columns:60px 1fr;gap:8px}.slider>span{grid-column:1/-1}.case{grid-template-columns:62px 1fr auto;gap:6px}.controls{gap:5px}.controls button{font-size:13px;padding:6px 9px}.legend{gap:9px}.case time{font-size:11px}.case p{font-size:13px}.metric h3{font-size:13px}#graph{min-height:90px}#graph text{font-size:15px}}
@media print{body{background:white}header{background:white;color:#123}.logo,header p{color:#385959}.controls,.slider input{display:none}section,.case{break-inside:avoid}}
</style>
</head>
<body>
<header><div><div><div class="logo">渡口 MQ　/　本机实验记录</div><h1>批量拉取如何影响消息延迟？</h1>
<p id="subtitle"></p></div><div class="head-label">同机三进程　·　多数派落盘</div></div></header>
<main>
<noscript>请启用本地 JavaScript，或直接读取同目录的 combined.json 与各轮 CSV 文件。</noscript>
<div class="grid" id="metrics"></div>
<section>
<div class="between"><h2>延迟分布</h2><div class="controls" id="modes">
<button data-field="commitMs">生产至提交</button><button data-field="endToEndMs" aria-pressed="true">端到端</button><button data-field="ackMs">生产至 ACK</button>
</div></div>
<p class="intro" id="meaning"></p>
<div class="legend"><b class="green">拉取 1 条</b><b class="blue">拉取 8 条</b><span class="note">纵轴为毫秒，横轴为百分位</span></div>
<div id="graph"></div>
<div class="slider"><strong id="rank">P95</strong><input aria-label="选择百分位" id="pct" type="range" min="1" max="99" value="95"><span id="values"></span></div>
<div class="table" id="latencies"></div>
<p class="note">合并各轮原始样本后，按最近秩法取值。P95 表示至少 95% 的样本延迟不超过该值。图形展示 P1 至 P99，包含尾部样本的完整时间戳见下方 CSV。</p>
</section>
<section>
<h2>测量条件与各轮复核</h2><p class="intro" id="method"></p>
<div class="table" id="runs"></div>
<p class="note" id="explain"></p>
<div id="raw"></div>
</section>
<section>
<div class="between"><h2>从生产回执追到消费效果</h2><select id="id" aria-label="选择已确认消息"></select></div>
<p class="intro" id="ids"></p><div id="flow" class="flow"></div>
<p class="note" id="hash"></p>
<div class="raw"><a href="verify/id-sets.json">逐 ID 对账</a><a href="verify/committed.json">已提交指令</a><a href="verify/summary.json">故障判定</a><a href="verify/timeline.jsonl">原始时间线</a></div>
</section>
<section>
<div class="between"><h2>故障实验时间线</h2><span class="status" id="count"></span></div>
<p class="intro">这些事件来自独立故障验收，不计入稳态延迟和吞吐。时间以这一轮实验启动为起点。</p>
<div id="cases"></div>
</section>
<section>
<h2>结论能用到哪里</h2>
<p class="intro">实验比较同一台机器上相同窗口、相同正文和持久化语义下的两种领取批量。所有 ACK 都逐条写入，批量拉取减少了每个窗口内的拉取指令数。结果包含 Python 客户端、回环 HTTP、JVM、文件系统和操作系统调度的共同影响。</p>
<p class="intro">这组数字不能代表跨主机网络、持续高并发、断电耐久性或生产容量。三节点共用一台电脑、同一时钟和同一块本地存储。故障实验没有覆盖机器断电和多盘故障。</p>
<div class="raw"><a href="combined.json">合并统计及制品摘要</a></div>
</section>
<footer id="foot"></footer>
</main>
<script type="application/json" id="experiments">@@EXPERIMENTS@@</script>
<script>
"use strict";
const $=id=>document.getElementById(id);
const data=JSON.parse($("experiments").textContent);
const runs=data.rounds, ref=runs[0], [one,eight]=data.combined;
const esc=s=>String(s).replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const count=one.samples+eight.samples;
const colors=["#087b65","#526cc9"];
function table(head,rows){return "<table><thead><tr>"+head.map(k=>"<th>"+esc(k)+"</th>").join("")+"</tr></thead><tbody>"+
rows.map(row=>"<tr>"+row.map(v=>"<td>"+esc(v)+"</td>").join("")+"</tr>").join("")+"</tbody></table>";}
$("subtitle").textContent=runs.length+" 轮独立运行 · "+count+" 条实测 · 正文 "+ref.payloadBytes+" 字节 · 每个窗口 "+ref.window+" 条";
$("metrics").innerHTML=[["每次拉取 1 条",one.throughput,"条 / 秒 · 完整收发","green"],["每次拉取 8 条",eight.throughput,"条 / 秒 · 完整收发","blue"],
["本次吞吐变化",((eight.throughput/one.throughput-1)*100).toFixed(1)+"%","相对单条拉取",""],["成功样本",one.successful+eight.successful,
"超时 "+(one.timeouts+eight.timeouts)+" · 失败 "+(one.failures+eight.failures),""]].map(([title,num,caption,cls])=>
`<div class="metric"><h3>${esc(title)}</h3><div class="big ${cls}">${esc(num)}</div><small>${esc(caption)}</small></div>`).join("");
const series=data.series;
for (const byBatch of Object.values(series)) for (const item of Object.values(byBatch)) item.sort((a,b)=>a-b);
let field="endToEndMs";
const measures={commitMs:["至提交","从生产者开始发送，到收到多数派提交成功回复。"],endToEndMs:["端到端","从生产者开始发送，到消费者收到包含该消息的拉取回复。包含在窗口中等待其他消息的时间。"],
ackMs:["至 ACK","从生产者开始发送，到客户端收到该消息的成功 ACK 回复。"]};
function percentile(arr,p){return arr[Math.ceil(arr.length*p/100)-1]/1000000;}
function draw(){
  $("meaning").textContent=measures[field][1];
  const p=Number($("pct").value);
  const narrow=window.innerWidth<760, w=narrow?520:1050, h=narrow?295:274;
  const x=i=>54+(w-79)*(i-1)/98;
  const values=[series[1][field],series[8][field]];
  const top=Math.ceil(Math.max(...values.map(a=>percentile(a,99)))*1.05);
  const y=v=>h-35-(h-53)*v/top;
  let markup=`<svg role="img" aria-label="两种拉取批量的延迟分布" viewBox="0 0 ${w} ${h}">`;
  for(let i=0;i<=4;i++){
    const v=i*top/4;
    markup+=`<path d="M54 ${y(v)}H${w-25}" stroke="#e0eae4"/><text text-anchor="end" x="46" y="${y(v)+4}">${Number(v.toFixed(2))}</text>`;
  }
  for(const n of [1,25,50,75,99]) markup+=`<text x="${x(n)}" y="${h-10}" text-anchor="middle">P${n}</text>`;
  markup+=`<path d="M${x(p)} 12V${h-35}" stroke="#829e9e" stroke-dasharray="4 4"/>`;
  values.forEach((a,i)=>{
    const points=Array.from({length:99},(_,j)=>x(j+1)+","+y(percentile(a,j+1))).join(" ");
    markup+=`<polyline points="${points}" stroke="${colors[i]}" stroke-width="2.8" fill="none" stroke-linejoin="round"/>
    <circle cx="${x(p)}" cy="${y(percentile(a,p))}" r="5" stroke="white" stroke-width="2" fill="${colors[i]}"/>`;
  });
  $("graph").innerHTML=markup+"</svg>";
  $("rank").textContent="P"+p;
  $("values").innerHTML=values.map((a,i)=>`<b class="${i?"blue":"green"}">${i?8:1} 条　${percentile(a,p).toFixed(3)} ms</b>`).join("　");
}
$("modes").addEventListener("click",e=>{
  if(!e.target.dataset.field)return;field=e.target.dataset.field;
  for(const b of $("modes").children)b.setAttribute("aria-pressed",String(b===e.target));
  draw();
});
$("pct").oninput=draw;window.onresize=draw;draw();
$("latencies").innerHTML=table(["每次拉取","口径","P50 (ms)","P95 (ms)","P99 (ms)","实测条数"],Object.keys(measures).flatMap(key=>
 [one,eight].map(profile=>[profile.batch+" 条",measures[key][0],...["p50","p95","p99"].map(k=>profile[key][k].toFixed(3)),profile.samples])));
$("method").textContent=`${ref.os} / ${ref.arch}，Python ${ref.python}。每轮新建三 JVM 集群，单请求并发、单分区。两种拉取方式各预热 ${ref.warmupPerBatch} 条，按 ${ref.order.join(" → ")} 交错测量，每块 ${ref.blockSize} 条。每个窗口先依次发送 ${ref.window} 条，再拉取并逐条 ACK。`;
const runRows=runs.map((r,i)=>[i+1,r.measureStartUtc.slice(11,23),r.measureEndUtc.slice(11,23),
  ...r.profiles.map(p=>p.throughput.toFixed(2)),r.sdkRetries,r.cases.find(c=>"failoverMs" in c).failoverMs,r.cases.find(c=>"recoveryMs" in c).recoveryMs]);
$("runs").innerHTML=table(["轮次","开始 UTC","结束 UTC","1 条 / 吞吐","8 条 / 吞吐","SDK 重试","切主 ms","追平 ms"],runRows);
$("explain").textContent=`实测日期 ${ref.measureStartUtc.slice(0,10)} UTC。吞吐为成功消息总数除以该配置每块从首条发送到最后 ACK 的总秒数。两种配置的累计区间分别是 ${one.seconds} 秒和 ${eight.seconds} 秒。切主从发起强杀至新主首次成功写入，追平从启动旧主到三个提交摘要一致，均另行测量。`;
$("raw").innerHTML=runs.map((r,i)=>`<div class="raw">第 ${i+1} 轮<a href="bench-${i+1}/samples.csv">原始样本 CSV</a><a href="bench-${i+1}/summary.json">统计 JSON</a><a href="bench-${i+1}/timeline.jsonl">时间线</a></div>`).join("");
const ids=data.ids, all=Object.keys(ids.confirmed).sort((a,b)=>Number(a.slice(1))-Number(b.slice(1)));
$("ids").textContent=`故障实验对账主题 stream 共 ${all.length} 条确认成功的消息。切换消息号，核对生产者成功回执、磁盘提交记录和两个消费组记录的业务 ID。`;
$("id").innerHTML=all.map(id=>`<option value="${esc(id)}">${esc(id)} · ${esc(ids.confirmed[id])}</option>`).join("");
function flow(){
 const id=$("id").value;
 $("flow").innerHTML=[["生产者已确认",ids.confirmed],["WAL #"+id.slice(1),ids.wal],["shipping 组",ids.effects.shipping],["audit 组",ids.effects.audit]].map(([name,source])=>
 `<div><h3>${esc(name)}</h3><code>${esc(source[id])}</code></div>`).join("");
 const n=data.nodes[0];
 $("hash").textContent=`日志时间 ${new Date(data.commitTimes[id.slice(1)]).toISOString()}。三份文件各 ${n.commit} 条指令、${n.walBytes} 字节，SHA-256 一致。`;
}
$("id").onchange=flow;flow();
$("count").textContent=data.verify.cases.length+" 项通过 · 种子 "+data.verify.seed;
const labels={failoverMs:"切主",catchupMs:"追赶",recoveryMs:"恢复",lag:"落后条数",write:"写入结果",read:"读取结果",reason:"拒绝原因",count:"消息数",effectFiles:"业务回执数",message:"消息号",rejectedBusinessId:"已回滚业务号"};
$("cases").innerHTML=data.history.filter(e=>e.verdict==="PASS"&&e.event.startsWith("通过")).map(e=>{
 const details=Object.keys(labels).filter(k=>k in e).map(k=>labels[k]+" "+e[k]+(k.endsWith("Ms")?" ms":"")).join(" · ");
 return `<div class="case"><time>${(e.elapsedMs/1000).toFixed(2)} s</time><div><p>${esc(e.event.replace("通过 · ",""))}</p>${details?`<p class="note">${esc(details)}</p>`:""}</div><span class="status">通过</span></div>`;
}).join("");
$("foot").textContent="渡口 MQ · 已冻结的离线实验结果　/　JAR SHA-256　"+ref.jarSHA256;
</script>
</body>
</html>
