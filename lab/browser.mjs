// 使用 Chrome 的匿名调试管道。所有访问都限于本次实验的三个本地端口。
import {spawn} from "node:child_process";
import {writeFile} from "node:fs/promises";
import {createInterface} from "node:readline";
import {join} from "node:path";
import {once} from "node:events";
import assert from "node:assert/strict";

const [url, output, tmp] = process.argv.slice(2);
assert.match(url,/^http:\/\/127\.0\.0\.1:\d+\/$/);
const input = createInterface({input: process.stdin, terminal:false});
const sleep = ms=>new Promise(done=>setTimeout(done,ms));
const emit = fields => process.stdout.write(JSON.stringify(fields)+"\n");
const pass = (title,more={})=>emit({action:"pass",title,...more});
async function control(action) {
  const reply=once(input,"line"); emit({action});
  const [line]=await reply; assert.equal(line,"ready");
}
const chrome = spawn("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",[
  "--headless=new","--user-data-dir="+join(tmp,"profile"),"--remote-debugging-pipe",
  "--no-first-run","--no-default-browser-check","--disable-sync","--disable-background-networking",
  "--disable-extensions","--disable-component-update","--disable-default-apps","--disable-breakpad",
  "--disable-client-side-phishing-detection","--disable-domain-reliability","--no-proxy-server",
  "--disable-features=OptimizationHints,MediaRouter,Translate,AutofillServerCommunication,ChromeWhatsNewUI",
  "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1","--password-store=basic","--use-mock-keychain",
  "--disable-gpu","--renderer-process-limit=2","--lang=zh-CN","about:blank"
],{env:{...process.env,TMPDIR:tmp},stdio:["ignore","ignore","pipe","pipe","pipe"]});
let errors="",id=0,session,buff=Buffer.alloc(0);
const pending=new Map(), problems=[], external=[];
chrome.stderr.on("data",chunk=>{errors=(errors+chunk.toString()).slice(-3000);});
chrome.stdio[4].on("data",chunk=>{
  buff=Buffer.concat([buff,chunk]);
  for (;;) {
    const end=buff.indexOf(0);
    if (end<0) break;
    const obj=JSON.parse(buff.subarray(0,end).toString("utf8"));buff=buff.subarray(end+1);
    if (obj.id) {
      const pair=pending.get(obj.id);
      if (pair) {
        pending.delete(obj.id); clearTimeout(pair.timer);
        if(obj.error) pair.reject(Error(obj.error.message)); else pair.resolve(obj.result);
      }
    } else if (obj.method==="Runtime.exceptionThrown") problems.push(obj.params.exceptionDetails.exception?.description||obj.params.exceptionDetails.text);
    else if (obj.method==="Network.requestWillBeSent") {
      const req=obj.params.request.url;
      if (!req.startsWith("http://127.0.0.1:") && !req.startsWith("data:")) external.push(req);
    }
  }
});
function call(method,params={},sid=session) {
  return new Promise((resolve,reject)=>{
    const idx=++id, packet={id:idx,method,params}; if(sid) packet.sessionId=sid;
    const timer=setTimeout(()=>{pending.delete(idx);reject(new Error("浏览器通信超时 "+method));},10000);
    pending.set(idx,{resolve,reject,timer});
    chrome.stdio[3].write(JSON.stringify(packet)+"\0");
  });
}
async function js(expression) {
  const out=await call("Runtime.evaluate",{expression,returnByValue:true,awaitPromise:true});
  if(out.exceptionDetails) throw Error(out.exceptionDetails.exception?.description||out.exceptionDetails.text);
  return out.result.value;
}
async function until(expression,limit=6500){
  const end=Date.now()+limit;
  while(Date.now()<end) {
    if(await js(expression)) return;
    await sleep(70);
  }
  const body=await js("document.body.innerText");
  throw new Error("页面状态等待超时 "+expression+"\n"+body.slice(0,1700));
}
async function click(selector) {
  const rect=await js(`(()=>{const e=document.querySelector(${JSON.stringify(selector)});
    if(!e || e.disabled || !e.getClientRects().length) return null;
    e.scrollIntoView({block:'center',inline:'center'});const r=e.getBoundingClientRect();
    return {x:r.left+r.width/2,y:r.top+r.height/2};
  })()`);
  assert(rect, "无法点击 "+selector);
  for (const type of ["mousePressed","mouseReleased"]) await call("Input.dispatchMouseEvent",{...rect,type,button:"left",clickCount:1});
  await sleep(90);
}
async function fill(selector,value) {
  await js(`(()=>{const e=document.querySelector(${JSON.stringify(selector)});e.value=${JSON.stringify(value)};
    e.dispatchEvent(new Event("input",{bubbles:true}));e.dispatchEvent(new Event("change",{bubbles:true}));})()`);
}
async function width(w,h) {
  await call("Emulation.setDeviceMetricsOverride",{width:w,height:h,deviceScaleFactor:1,mobile:w<=500});
  await sleep(160);
  assert(await js("document.documentElement.scrollWidth<=innerWidth+1"),"页面出现整体横向溢出 "+w);
}
async function snap(name,max=2600) {
  await js("window.scrollTo(0,0)"); await sleep(100);
  const size=await js("({width:innerWidth,height:document.documentElement.scrollHeight})");
  const {data}=await call("Page.captureScreenshot",{format:"png",captureBeyondViewport:true,
    clip:{x:0,y:0,width:size.width,height:Math.min(size.height,max),scale:1}});
  await writeFile(join(output,name+".png"),Buffer.from(data,"base64"));
}
async function idle(){await until("!document.body.hasAttribute('aria-busy')");}
async function send(id,delay="0"){
  await fill("#biz",id); await fill("#key","shop-7");
  await fill("#body",id==="PKG-003"?"包裹 <b>安全展示文本</b>":JSON.stringify({order:id,event:"包裹已出库",items:2},null,2));
  await fill("#delay",delay);await click("#publish");await idle();
  await until("document.querySelector('#sentResult').innerText.includes('已提交')");
}
async function poll(){await click("#poll");await idle();await until("!document.getElementById('ackButtons').hidden");}
async function ack(ok=true){await click(ok?"#ack":"#nack");await idle();await until("document.getElementById('ackButtons').hidden");}

try {
  const ver=await call("Browser.getVersion");
  const {targetId}=await call("Target.createTarget",{url:"about:blank"});
  session=(await call("Target.attachToTarget",{targetId,flatten:true})).sessionId;
  await call("Page.enable");await call("Runtime.enable");await call("Network.enable");
  await width(1440,980);
  await call("Page.navigate",{url});
  await until("document.querySelectorAll('[data-node]').length===3 && document.querySelector('#topicCount').textContent==='0'");
  await snap("empty");
  pass("空集群首次连接，正确显示三节点与零主题",{browser:ver.product});
  await control("seed");
  await click("#reload");
  await until("document.querySelector('#topicCount').textContent==='3' && document.querySelector('#groupCount').textContent==='4'");
  await snap("overview");
  await width(390,844);
  assert(await js("Array.from(document.querySelectorAll('#topicTable .name,#groupTable .name')).every(e=>e.getBoundingClientRect().height<=36)"),"窄屏名称挤成多行");
  await snap("mobile");
  await width(1440,980);
  pass("真实三节点、主题、分区与四组指标，桌面和窄屏无整体横向溢出");
  await click("#create"); await fill("#newName","orders"); await fill("#parts","4");
  await click("#confirmTopic");await idle();
  await until("document.querySelector('#newTopic .dialog-error').innerText.includes('分区数不同')");
  pass("同名主题不同分区数时页面给出拒绝原因");
  await fill("#newName","parcels");await fill("#parts","3");
  await click("#confirmTopic");await idle();
  await until("!document.getElementById('newTopic').open && document.getElementById('topicCount').textContent==='4'");
  await click("[data-route=work]");
  await until("document.getElementById('topic').value==='parcels' && !document.getElementById('work').hidden");
  await send("PKG-001");
  await poll();await snap("workbench");
  await ack();
  await click("[data-choose=audit]"); await poll(); await ack();
  pass("页面创建新主题、发送、两组分别领取并确认");
  await click("[data-choose=shipping]");
  await send("PKG-002","3000");
  await click("#poll");await idle();
  await until("document.getElementById('consumerHint').textContent.includes('暂无')");
  await sleep(3070);
  for(const delay of [600,1100,0]) {
    await poll();await ack(false);
    if(delay) await sleep(delay);
  }
  await until("!!document.querySelector('[data-redrive]')");
  await snap("dead-letter");
  await click("[data-redrive]");await click("#redrive");await idle();
  await poll();await ack();
  pass("延迟期间不可见，三次 NACK 入死信，手动重投后确认");
  await click("[data-route=events]");await fill("#eventTopic","parcels");await fill("#eventKind","重投");
  await until("document.querySelectorAll('#eventList tbody tr').length===1");
  await fill("#eventKind","");await snap("events",1350);
  pass("事件记录按主题和动作过滤");
  await control("switch");
  await click("[data-route=overview]");await click("#reload");
  await until("document.getElementById('network').innerText.includes('2 / 3') && document.getElementById('readMode').innerText.includes('多数派确认')");
  await snap("failover");
  await click("[data-route=work]");await send("PKG-003");
  await control("restore");await click("#reload");
  await until("document.querySelector('#network').innerText.includes('3 / 3')");
  await click("#loadRecords");
  await until("document.querySelectorAll('#records tbody tr').length===4");
  assert(await js("!document.querySelector('#records b') && document.querySelector('#records').innerText.includes('<b>安全展示文本</b>')"),"正文未以纯文本展示");
  await width(375,812);
  await js("document.querySelector('#records').scrollIntoView({block:'center'})");
  await sleep(200);
  assert(await js("document.querySelector('#records tbody tr').getBoundingClientRect().width<=innerWidth"),"窄屏消息记录超出可视宽度");
  await snap("work-mobile",3400);
  await width(1280,920);
  pass("页面所在主进程退出后自动改连，继续发送，恢复后三节点在线");
  await click(".guide-link");
  await until("document.querySelector('h1')?.textContent.includes('一次订单')");
  await snap("guide");
  assert.deepEqual(problems,[]); assert.deepEqual(external,[]);
  pass("指引页可打开，无脚本异常或页面外部资源请求");
} catch(error) {
  console.error(error,problems,errors);
  process.exitCode=1;
} finally {
  input.close();
  if(chrome.exitCode===null) {
    const exited=once(chrome,"exit");
    const stop=setTimeout(()=>{if(chrome.exitCode===null)chrome.kill("SIGTERM");},4000);
    try{await call("Browser.close",{},null);}catch{}
    await exited;clearTimeout(stop);
  }
}
