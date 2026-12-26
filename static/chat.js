// AI チャットの本体 (Console と OpsManager で共通)。pageChat(host) が host の中に描く。
// 使う側が用意するもの: esc()・authCfg()/ensureToken()/loginRedirect() (auth.js)・decide(id,act) (承認ボタン)
const SV={"box": "<path d=\"M21 8l-9-5-9 5v8l9 5 9-5z\"/><path d=\"M3 8l9 5 9-5M12 13v8\"/>", "network": "<circle cx=\"6\" cy=\"6\" r=\"2.6\"/><circle cx=\"18\" cy=\"6\" r=\"2.6\"/><circle cx=\"12\" cy=\"18\" r=\"2.6\"/><path d=\"M8.3 7.4l2.6 8.2M15.7 7.4l-2.6 8.2M8.6 6h6.8\"/>", "globe": "<circle cx=\"12\" cy=\"12\" r=\"9\"/><path d=\"M3 12h18M12 3c3.2 3 3.2 15 0 18M12 3c-3.2 3-3.2 15 0 18\"/>", "pulse": "<path d=\"M3 12h4l3-8 4 16 3-8h4\"/>", "users": "<circle cx=\"9\" cy=\"8\" r=\"3.2\"/><path d=\"M3 20c0-3.3 2.7-6 6-6s6 2.7 6 6\"/><circle cx=\"17\" cy=\"9\" r=\"2.4\"/><path d=\"M17.5 14.2c2.4.4 4 2.3 4 4.8\"/>", "layers": "<path d=\"M12 3l9 5-9 5-9-5z\"/><path d=\"M3 13l9 5 9-5\"/>", "flag": "<path d=\"M5 21V4\"/><path d=\"M5 4h11l-2 4 2 4H5\"/>", "trophy": "<path d=\"M8 4h8v5a4 4 0 0 1-8 0z\"/><path d=\"M8 6H4v1a3 3 0 0 0 4 3M16 6h4v1a3 3 0 0 1-4 3\"/><path d=\"M12 13v4M8.5 20h7M10 17h4\"/>", "list": "<path d=\"M8 6h13M8 12h13M8 18h13M3.5 6h.01M3.5 12h.01M3.5 18h.01\"/>", "grid": "<rect x=\"3.5\" y=\"3.5\" width=\"7\" height=\"7\" rx=\"1.5\"/><rect x=\"13.5\" y=\"3.5\" width=\"7\" height=\"7\" rx=\"1.5\"/><rect x=\"3.5\" y=\"13.5\" width=\"7\" height=\"7\" rx=\"1.5\"/><rect x=\"13.5\" y=\"13.5\" width=\"7\" height=\"7\" rx=\"1.5\"/>", "check": "<circle cx=\"12\" cy=\"12\" r=\"9\"/><path d=\"M8 12.5l2.7 2.7L16 9.5\"/>", "circle": "<circle cx=\"12\" cy=\"12\" r=\"9\"/>", "app": "<rect x=\"3\" y=\"4\" width=\"18\" height=\"16\" rx=\"2.5\"/><path d=\"M3 9h18M7 6.5h.01M10 6.5h.01\"/>", "plug": "<path d=\"M9 3v5M15 3v5\"/><path d=\"M6 8h12v3a6 6 0 0 1-12 0z\"/><path d=\"M12 17v4\"/>"};
const I=(n,s=18)=>`<svg class="si" width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${SV[n]}</svg>`;
Object.assign(SV,{
  chart:'<rect x="4" y="11" width="4" height="9" rx="1.2"/><rect x="10" y="4" width="4" height="16" rx="1.2"/><rect x="16" y="8" width="4" height="12" rx="1.2"/>',
  search:'<circle cx="11" cy="11" r="6.5"/><path d="M16 16l5 5"/>',
  alert:'<path d="M12 3.5l9.5 16.5h-19z"/><path d="M12 10v4.5M12 17.6h.01"/>',
  x:'<circle cx="12" cy="12" r="9"/><path d="M9 9l6 6M15 9l-6 6"/>',
  bulb:'<path d="M9 18h6M10 21h4"/><path d="M12 3a6 6 0 0 0-3.6 10.8c.6.5 1 1.2 1 2V16h5.2v-.2c0-.8.4-1.5 1-2A6 6 0 0 0 12 3z"/>',
  doc:'<path d="M7 3h7l4 4v14H7z"/><path d="M14 3v4h4M10 12h5M10 16h5"/>',
  tool:'<path d="M14.5 6.5a4 4 0 0 0-5 5L4 17l3 3 5.5-5.5a4 4 0 0 0 5-5l-2.5 2.5-2.5-.5-.5-2.5z"/>',
  pin:'<path d="M12 21s6-5.6 6-11a6 6 0 0 0-12 0c0 5.4 6 11 6 11z"/><circle cx="12" cy="10" r="2.2"/>',
  bolt:'<path d="M13 3L5 13.5h6L10 21l8-10.5h-6z"/>',
  lock:'<rect x="5" y="11" width="14" height="9" rx="2"/><path d="M8 11V8a4 4 0 0 1 8 0v3"/>',
  user:'<circle cx="12" cy="8" r="3.6"/><path d="M5 20c0-3.9 3.1-7 7-7s7 3.1 7 7"/>',
  tag:'<path d="M3.5 12.2V4.5h7.7l9 9-7.7 7.7z"/><circle cx="8" cy="9" r="1.2"/>',
  diff:'<circle cx="6.5" cy="6" r="2.4"/><circle cx="17.5" cy="18" r="2.4"/><path d="M6.5 8.4V15a3 3 0 0 0 3 3h5.6M17.5 15.6V9a3 3 0 0 0-3-3H9"/><path d="M11.5 3.5L9 6l2.5 2.5M12.5 15.5L15 18l-2.5 2.5"/>',
  db:'<ellipse cx="12" cy="6" rx="7.5" ry="3"/><path d="M4.5 6v6c0 1.7 3.4 3 7.5 3s7.5-1.3 7.5-3V6"/><path d="M4.5 12v6c0 1.7 3.4 3 7.5 3s7.5-1.3 7.5-3v-6"/>'
});
/* AI の返事の先頭の絵文字 → デザインしたアイコンバッジ (名前, グラデーションの 2 色) */
const CHE={"📊":["chart","#6366f1","#8b5cf6"],"📋":["list","#0ea5e9","#2563eb"],"📁":["layers","#f59e0b","#f97316"],"🗂":["layers","#f59e0b","#f97316"],
 "🔍":["search","#14b8a6","#0ea5e9"],"🔎":["search","#14b8a6","#0ea5e9"],"✅":["check","#10b981","#059669"],"⚠":["alert","#f59e0b","#ef4444"],
 "❌":["x","#ef4444","#dc2626"],"💡":["bulb","#eab308","#f59e0b"],"📝":["doc","#64748b","#475569"],"🔧":["tool","#64748b","#334155"],"🛠":["tool","#64748b","#334155"],
 "📌":["pin","#ef4444","#f43f5e"],"🚀":["bolt","#8b5cf6","#ec4899"],"⚡":["bolt","#f59e0b","#ef4444"],"🔒":["lock","#334155","#0f172a"],"👤":["user","#0ea5e9","#6366f1"],
 "🏷":["tag","#a855f7","#6366f1"],"📦":["box","#f59e0b","#d97706"],"🗄":["db","#06b6d4","#0891b2"],"🌐":["globe","#0ea5e9","#14b8a6"]};
const CHE_RE=new RegExp("^\\s*("+Object.keys(CHE).join("|")+")\\uFE0F?\\s*");
const chBadge=e=>{const c=CHE[e];return c?`<span class="chi" style="background:linear-gradient(135deg,${c[1]},${c[2]})">${I(c[0],15)}</span>`:""};
/* 先頭の絵文字を切り出す: [バッジ HTML, 残りのテキスト] */
const chLead=t=>{const m=String(t).match(CHE_RE);return m?[chBadge(m[1]),String(t).slice(m[0].length)]:["",t]};

// ---- AI チャット (Console に組み込み。orchestrator の API を直接使う) ----
const LSG=(k,d)=>{try{const v=JSON.parse(localStorage.getItem(k));return v==null?d:v}catch(e){return d}},LSS=(k,v)=>localStorage.setItem(k,JSON.stringify(v));
const LVL=[["low","低"],["medium","中"],["high","高"],["max","最高"]];
const CHAT={busy:false,pending:"",threads:LSG("dm.threads",[]),set:Object.assign({ucl:15,acl:30,lvl:"low",think:false},LSG("dm.chatset",{})),tasks:[],hidden:LSG("dm.hiddenTasks",[]),notes:[],unread:0,open:{}};
CHAT.active=(CHAT.threads[0]||{}).id||null;CHAT.cur={think:CHAT.set.think,lvl:CHAT.set.lvl};
const curThread=()=>CHAT.threads.find(t=>t.id==CHAT.active)||null,saveThreads=()=>LSS("dm.threads",CHAT.threads.slice(0,100).map(t=>Object.assign({},t,{messages:t.messages.map(m=>m.typing?Object.assign({},m,{typing:false,shown:undefined}):m)})));
function newThread(title){const n=Date.now(),t={id:crypto.randomUUID(),title:title||"新しい会話",messages:[],createdAt:n,updatedAt:n};CHAT.threads.unshift(t);CHAT.active=t.id;saveThreads();return t}
function chatMd(src){
  const inl=x=>esc(x).replace(/`([^`\n]+)`/g,"<code>$1</code>").replace(/\*\*([^*\n]+)\*\*/g,"<b>$1</b>").replace(/(^|[^*])\*([^*\n]+)\*(?!\*)/g,"$1<i>$2</i>").replace(/\[([^\]\n]+)\]\((https?:[^)\s]+)\)/g,'<a href="$2" target="_blank" rel="noreferrer">$1</a>').replace(/\\n/g,"<br>");
  const cells=l=>{l=l.trim();if(l[0]=="|")l=l.slice(1);if(l.endsWith("|")&&!l.endsWith("\\|"))l=l.slice(0,-1);return l.split(/(?<!\\)\|/).map(c=>c.trim().replace(/\\\|/g,"|").replace(/(\\n)+/g," ").replace(/\s#{1,6}\s*/g," ").replace(/^#{1,6}\s*/,""))};
  const isSep=l=>/^\s*\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)*\|?\s*$/.test(l)&&l.includes("-");
  const L=String(src||"").replace(/\r/g,"").split("\n"),out=[];let i=0;
  while(i<L.length){const l=L[i];
    if(/^```/.test(l)){const b=[];i++;while(i<L.length&&!/^```/.test(L[i]))b.push(L[i++]);i++;out.push("<pre>"+esc(b.join("\n"))+"</pre>");continue}
    if(l.includes("|")&&i+1<L.length&&isSep(L[i+1])){const h=cells(l),rows=[];i+=2;const same=x=>x.length==h.length&&x.every((c,k)=>c==h[k]);
      for(;;){while(i<L.length&&L[i].includes("|")&&L[i].trim()&&!(i+1<L.length&&isSep(L[i+1])))rows.push(cells(L[i++]));
        if(i+1<L.length&&L[i].includes("|")&&isSep(L[i+1])&&same(cells(L[i]))){i+=2;continue}   // 同じ見出しの表が続く場合は 1 つにまとめる (見出しは先頭だけ)
        break}
      out.push('<div class="cmdt"><table><thead><tr>'+h.map(c=>"<th>"+inl(c)+"</th>").join("")+"</tr></thead><tbody>"+rows.map(r=>"<tr>"+h.map((_,k)=>"<td>"+inl(r[k]||"")+"</td>").join("")+"</tr>").join("")+"</tbody></table></div>");continue}
    let m;if(m=l.match(/^(#{1,6})\s+(.*)$/)){const n=Math.min(m[1].length+1,5),[bd,rest]=chLead(m[2]);out.push(`<h${n}>${bd}${inl(rest)}</h${n}>`);i++;continue}
    if(/^\s*([-*_])\s*(\1\s*){2,}$/.test(l)){out.push("<hr>");i++;continue}
    if(/^\s*[-*+]\s+/.test(l)){const it=[];while(i<L.length&&/^\s*[-*+]\s+/.test(L[i])){const [bd,rest]=chLead(L[i++].replace(/^\s*[-*+]\s+/,""));it.push("<li>"+bd+inl(rest)+"</li>")}out.push("<ul>"+it.join("")+"</ul>");continue}
    if(/^\s*\d+[.)]\s+/.test(l)){const it=[];while(i<L.length&&/^\s*\d+[.)]\s+/.test(L[i]))it.push("<li>"+inl(L[i++].replace(/^\s*\d+[.)]\s+/,""))+"</li>");out.push("<ol>"+it.join("")+"</ol>");continue}
    if(/^>\s?/.test(l)){const b=[];while(i<L.length&&/^>\s?/.test(L[i]))b.push(L[i++].replace(/^>\s?/,""));out.push("<blockquote>"+inl(b.join("\n")).replace(/\n/g,"<br>")+"</blockquote>");continue}
    if(!l.trim()){i++;continue}
    const b=[];while(i<L.length&&L[i].trim()&&!/^(```|#{1,6}\s|\s*[-*+]\s|\s*\d+[.)]\s|>)/.test(L[i])&&!(L[i].includes("|")&&i+1<L.length&&isSep(L[i+1])))b.push(L[i++]);
    out.push("<p>"+inl(b.join("\n")).replace(/\n/g,"<br>")+"</p>")}
  return out.join("")}
/* 返事の下に、かかった時間とトークン数を出す (例: 12.3 秒 · 1,234 tokens)。どちらも無ければ、何も出さない */
const chMeta=m=>{if(m.role!="assistant")return"";const p=[];if(m.ms>0)p.push((m.ms/1000).toFixed(1)+" 秒");if(m.tokenUsage>0)p.push(Number(m.tokenUsage).toLocaleString("en-US")+" tokens");
  return p.length?`<div class="chmeta" style="font-size:.75em;opacity:.65;margin-top:4px;font-variant-numeric:tabular-nums">${p.join(" · ")}</div>`:""};
const jst=t=>{const d=new Date(t);return isNaN(d)?(t||""):d.toLocaleString((window.LOCALE?LOCALE():"ja-JP"),{timeZone:"Asia/Tokyo"})};
const BTN="padding:3px 10px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--fg);cursor:pointer";
const UIC="width:24px;height:22px;padding:0;border:1px solid var(--line);border-radius:5px;background:transparent;color:var(--mut);cursor:pointer;font-size:13px;line-height:1";
async function chatCopy(btn,text){let ok=false;try{await navigator.clipboard.writeText(text);ok=true}catch(e){try{const ta=document.createElement("textarea");ta.value=text;ta.style.cssText="position:fixed;opacity:0";document.body.appendChild(ta);ta.select();ok=document.execCommand("copy");ta.remove()}catch(e2){}}
  const o=btn.textContent;btn.textContent=ok?"✓":"✕";btn.style.color=ok?"var(--ok)":"var(--down)";btn.title=ok?"コピーしました":"コピーできませんでした";setTimeout(()=>{btn.textContent=o;btn.style.color="";btn.title="依頼文をコピー"},1500);return ok}
// 巻き戻し: サーバ側 (PostgresSaver) に巻き戻し API は無く、履歴は thread_id 単位のため、元の会話を残したまま
// 「その依頼より前」までを新しい会話 (新 thread_id) として分岐し、依頼文を入力欄へ戻す。
function chatRewind(mid){if(CHAT.busy)return;const t=curThread();if(!t)return;const i=t.messages.findIndex(m=>m.id==mid);if(i<0)return;const txt=t.messages[i].content,now=Date.now();
  const nt={id:crypto.randomUUID(),title:(t.title||"会話").replace(/ \(巻き戻し\)$/,"")+" (巻き戻し)",messages:t.messages.slice(0,i).map(m=>Object.assign({},m,{typing:undefined,shown:undefined})),createdAt:now,updatedAt:now,branchOf:t.id};
  CHAT.threads.unshift(nt);CHAT.active=nt.id;saveThreads();drawThreads();drawLog();const inp=document.getElementById("chatin");if(inp){inp.value=txt;inp.focus();inp.setSelectionRange(txt.length,txt.length)}}
const BTNON="padding:3px 10px;border:1px solid var(--acc);border-radius:6px;background:var(--accbg);color:var(--acc);cursor:pointer;font-weight:700";
function drawThreads(){const el=document.getElementById("thlist");if(!el)return;
  el.innerHTML=CHAT.threads.map(t=>`<div data-t="${t.id}" style="display:flex;align-items:center;gap:4px;padding:7px 9px;border-radius:7px;cursor:pointer;margin-bottom:3px;${t.id==CHAT.active?"background:var(--accbg);color:var(--acc);font-weight:700":""}"><span style="flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${esc(t.title)}">${esc(t.title)}</span><span class="mut" data-del="${t.id}" title="削除" style="padding:0 4px">×</span></div>`).join("")||'<div class="mut" style="padding:8px">会話はまだありません</div>';
  el.querySelectorAll("[data-t]").forEach(x=>x.onclick=e=>{if(e.target.dataset.del){if(!confirm("この会話を削除しますか?"))return;CHAT.threads=CHAT.threads.filter(t=>t.id!=e.target.dataset.del);if(CHAT.active==e.target.dataset.del)CHAT.active=null;saveThreads()}else CHAT.active=x.dataset.t;drawThreads();drawLog()})}
function drawLog(){const box=document.getElementById("chatlog");if(!box)return;const t=curThread();
  const msg=(m,i)=>{const lim=m.role=="user"?CHAT.set.ucl:CHAT.set.acl,long=(m.content||"").split("\n").length>lim,open=CHAT.open[m.id];
    return `<div class="msgrow" data-role="${m.role}" style="display:flex;flex-direction:column;align-items:${m.role=="user"?"flex-end":"flex-start"};margin:8px 0"><div style="max-width:96%;min-width:0;padding:9px 13px;border-radius:12px;background:${m.role=="user"?"var(--acc)":"var(--card)"};color:${m.role=="user"?"#fff":"var(--fg)"};border:1px solid ${m.err?"var(--down)":"var(--line)"}"><div class="cmd-wrap" id="bt-${m.id}" style="${long&&!open?"display:-webkit-box;-webkit-box-orient:vertical;-webkit-line-clamp:"+lim+";overflow:hidden":""}">${chatMd(m.typing?(m.shown||""):m.content)}</div>${long?`<a href="#" data-more="${m.id}" style="font-size:.85em;opacity:.8">${open?"折りたたむ":"続きを表示"}</a>`:""}${chMeta(m)}</div>${m.role=="user"?`<div class="umact" style="display:flex;gap:4px;margin-top:3px"><button data-rw="${m.id}" title="この依頼の時点まで巻き戻して編集・再送信 (元の会話は残り、新しい会話として分岐します)" aria-label="巻き戻し" style="${UIC}">↶</button><button data-cp="${m.id}" title="依頼文をコピー" aria-label="コピー" style="${UIC}">⧉</button></div>`:""}</div>`};
  box.innerHTML=((t&&t.messages.length)?t.messages.map(msg).join(""):'<div class="mut" style="padding:20px">質問を入力してください。例:「サイトAのトピック一覧を見せて」「承認待ちの提案は?」</div>')+(CHAT.busy?`<div style="display:flex;margin:8px 0"><div style="padding:9px 14px;border-radius:12px;background:var(--card);border:1px solid var(--line)"><div style="display:flex;align-items:center;gap:10px"><span style="display:inline-flex;gap:3px"><i class="pdot"></i><i class="pdot" style="animation-delay:-.12s"></i><i class="pdot" style="animation-delay:-.24s"></i></span><span id="pendmeta" class="mut" style="font-size:.85em;font-style:italic;font-variant-numeric:tabular-nums">考え中… ${CHAT.pt||0} tokens / ${((Date.now()-(CHAT.t0||Date.now()))/1000).toFixed(1)}s</span></div>${CHAT.pending&&CHAT.pending!="考えています…"?`<div class="mut" style="margin-top:6px;font-size:.85em">${esc(CHAT.pending)}</div>`:""}</div></div>`:"");
  box.querySelectorAll("[data-rw]").forEach(b=>b.onclick=()=>chatRewind(b.dataset.rw));
  box.querySelectorAll("[data-cp]").forEach(b=>b.onclick=()=>{const m=((curThread()||{}).messages||[]).find(x=>x.id==b.dataset.cp);if(m)chatCopy(b,m.content)});
  box.querySelectorAll("[data-more]").forEach(a=>a.onclick=e=>{e.preventDefault();CHAT.open[a.dataset.more]=!CHAT.open[a.dataset.more];drawLog()});box.scrollTop=box.scrollHeight}
function drawOpts(){const el=document.getElementById("chatopts");if(!el)return;
  const pill=(on)=>`padding:3px 12px;border:0;border-radius:14px;cursor:pointer;background:${on?"var(--acc)":"transparent"};color:${on?"#fff":"var(--fg)"}`;
  el.innerHTML=`<span class="mut" style="font-size:.85em">利用モデル: <span id="chatmodel">${esc(CHAT.model||"…")}</span></span><span class="mut">|</span><button id="optth" style="padding:2px 12px;border:1px solid var(--line);border-radius:14px;background:${CHAT.cur.think?"var(--accbg)":"var(--card)"};color:${CHAT.cur.think?"var(--acc)":"var(--fg)"};cursor:pointer" title="Thinking (推論過程) のオン/オフ">Thinking: ${CHAT.cur.think?"ON":"OFF"}</button><span style="display:inline-flex;background:var(--bg);border-radius:16px;padding:2px" role="group" aria-label="応答の長さ">`+LVL.map(([k,l])=>`<button data-l="${k}" style="${pill(CHAT.cur.lvl==k)}" title="応答の長さ: ${l}">${l}</button>`).join("")+`</span><button id="optset" style="${BTN};margin-left:auto">設定</button>`;
  document.getElementById("optth").onclick=()=>{CHAT.cur.think=!CHAT.cur.think;drawOpts()};el.querySelectorAll("[data-l]").forEach(b=>b.onclick=()=>{CHAT.cur.lvl=b.dataset.l;drawOpts()});document.getElementById("optset").onclick=()=>{
    // 設定の画面 (openSettings) は Console にだけある。OpsManager では、Console の AI チャットへ移る
    if(typeof openSettings=="function")openSettings();else location.href=(window.CHAT_BASE||"/console")+"#/chat"}}
async function chatSend(){const inp=document.getElementById("chatin"),txt=inp.value.trim();if(!txt||CHAT.busy)return;
  // 二重送信を防ぐ: 確認を通ったら、await の前に、すぐ busy を立てて入力欄を空にする
  // (await の後だと、応答が遅いときに押し直した Enter / ボタンが、同じ文を、もう 1 回送る)
  CHAT.busy=true;inp.value="";
  let cfg,tk;try{cfg=await authCfg();tk=await ensureToken()}catch(e){CHAT.busy=false;inp.value=txt;throw e}
  if(!tk){CHAT.busy=false;sessionStorage.setItem("dm_pend",txt);sessionStorage.setItem("dm_ret","#/chat");await loginRedirect();return}   // 戻ってきたら自動で送る
  const t=curThread()||newThread(),now=Date.now();
  if(!t.messages.length)t.title=txt.slice(0,24);t.messages.push({id:crypto.randomUUID(),role:"user",content:txt,createdAt:now});t.updatedAt=now;CHAT.pending="考えています…";CHAT.t0=Date.now();CHAT.pt=0;clearInterval(CHAT.tick);CHAT.tick=setInterval(()=>{CHAT.pt+=Math.floor(Math.random()*3)+1;const e=document.getElementById("pendmeta");if(e)e.textContent="考え中… "+CHAT.pt+" tokens / "+((Date.now()-CHAT.t0)/1000).toFixed(1)+"s"},220);saveThreads();drawThreads();drawLog();
  let out;try{const h={"Content-Type":"application/json",Authorization:"Bearer "+tk};
    const res=await fetch(cfg.apiUrl+"/api/v1/chat",{method:"POST",headers:h,body:JSON.stringify({message:txt,thread_id:t.id,enable_thinking:CHAT.cur.think,max_tokens_level:CHAT.cur.lvl})});
    if(res.status==401||res.status==403){sessionStorage.removeItem(AUTHK);throw new Error(res.status==401?"ログインの有効期限が切れました。もう一度送信してください":"この操作の権限がありません")}
    if(!res.ok||!res.body)throw new Error("HTTP "+res.status);
    const rd=res.body.getReader(),dec=new TextDecoder();let buf="",final=null;
    while(!final){const {done,value}=await rd.read();if(done)break;buf+=dec.decode(value,{stream:true});let i;
      while((i=buf.indexOf("\n\n"))!==-1){const raw=buf.slice(0,i);buf=buf.slice(i+2);const line=raw.split("\n").find(l=>l.startsWith("data:"));if(!line)continue;
        const d=JSON.parse(line.slice(5).trim());if(d.error)throw new Error(d.error);if(d.status&&!d.reply){CHAT.pending=d.status;drawLog();continue}final=d;break}}
    if(!final)throw new Error("応答がありませんでした");out={content:final.reply||"(空の応答)",tokenUsage:final.token_usage||0,ms:Date.now()-CHAT.t0}
  }catch(e){out={content:"エラー: "+e.message,err:true}}
  clearInterval(CHAT.tick);const am=Object.assign({id:crypto.randomUUID(),role:"assistant",createdAt:Date.now()},out);if(!out.err&&out.content.length<4000){am.typing=true;am.shown=""}
  t.messages.push(am);t.updatedAt=Date.now();CHAT.pending="";CHAT.busy=false;saveThreads();drawLog();drawSide();
  if(am.typing){let i=0;const step=Math.max(1,Math.ceil(am.content.length/400)),id=setInterval(()=>{i+=step;am.shown=am.content.slice(0,i);const e=document.getElementById("bt-"+am.id);if(e)e.innerHTML=chatMd(am.shown);const bx=document.getElementById("chatlog");if(bx&&curThread()&&curThread().id==t.id)bx.scrollTop=bx.scrollHeight;
    if(i>=am.content.length){clearInterval(id);delete am.typing;delete am.shown;saveThreads();drawLog()}},12)}}
function drawTasks(){const el=document.getElementById("chattasks");if(!el)return;const ST={ok:["OK","var(--ok)"],changed:["変更あり","var(--warn)"],error:["エラー","var(--down)"]};
  el.innerHTML=`<h3 style="margin:14px 0 8px;font-size:1em">定期チェック実行履歴</h3>`+(CHAT.tasks.length?CHAT.tasks.slice(0,10).map(k=>{const st=ST[k.status]||[k.status,"var(--mut)"];return `<div data-k="${esc(k.id)}" style="border:1px solid var(--line);border-radius:8px;padding:6px 9px;margin-bottom:6px;background:var(--card);cursor:pointer;font-size:.88em"><div style="display:flex;gap:6px;align-items:center"><b style="color:${st[1]}">${esc(st[0])}</b><span class="mut" style="flex:1">${(TCNT[TKEY(k)]||1)>1?"最終 "+new Date(k.timestamp).toLocaleTimeString((window.LOCALE?LOCALE():"ja-JP"),{hour:"2-digit",minute:"2-digit"})+` · <b>×${TCNT[TKEY(k)]} 回</b>`:new Date(k.timestamp).toLocaleTimeString((window.LOCALE?LOCALE():"ja-JP"),{hour:"2-digit",minute:"2-digit",second:"2-digit"})}</span><span class="mut" data-x="${esc(k.id)}" title="削除">×</span></div><div style="overflow:hidden;display:-webkit-box;-webkit-box-orient:vertical;-webkit-line-clamp:3">${esc(k.message)}</div></div>`}).join(""):'<div class="mut">まだ実行履歴はありません</div>');
  el.querySelectorAll("[data-k]").forEach(d=>d.onclick=e=>{const id=d.dataset.k;if(e.target.dataset.x){CHAT.hidden.push(id);LSS("dm.hiddenTasks",CHAT.hidden.slice(-200));CHAT.tasks=CHAT.tasks.filter(x=>x.id!=id);drawTasks();return}
    const k=CHAT.tasks.find(x=>x.id==id);if(!k)return;let t=CHAT.threads.find(x=>x.title=="定期チェック")||newThread("定期チェック");CHAT.active=t.id;
    t.messages.push({id:crypto.randomUUID(),role:"assistant",createdAt:Date.now(),content:`### 定期チェック実行結果\n\n- **タスク**: ${k.task_name}\n- **対象**: ${k.fqn}\n- **ステータス**: ${k.status}\n- **時刻**: ${new Date(k.timestamp).toLocaleString((window.LOCALE?LOCALE():"ja-JP"))}\n\n${k.message}`});saveThreads();drawThreads();drawLog()})}
const TKEY=t=>[t.task_name,t.fqn,t.status,t.message].join("|"),TCNT={},TCOUNTED=new Set();
function taskMerge(items){const m=new Map(CHAT.tasks.map(t=>[t.id,t]));items.forEach(t=>{if(CHAT.hidden.includes(t.id))return;m.set(t.id,t);if(!TCOUNTED.has(t.id)){TCOUNTED.add(t.id);TCNT[TKEY(t)]=(TCNT[TKEY(t)]||0)+1}});const seen=new Set();
  CHAT.tasks=[...m.values()].sort((a,b)=>String(b.timestamp).localeCompare(String(a.timestamp))).filter(t=>{const k=TKEY(t);if(seen.has(k))return false;seen.add(k);return true}).slice(0,50)}
async function drawSide(){const el=document.getElementById("chatside");if(!el)return;
  const ps=await fetch("/api/proposals").then(r=>r.json()).then(j=>j.proposals||[]).catch(()=>[]);const open=ps.filter(p=>p.status=="open");
  el.innerHTML=`<h3 style="margin:0 0 8px;font-size:1em">承認待ち (${open.length})</h3>`+(open.length?open.map(p=>{const simple=p.kind=="topic_added"||p.kind=="topic_removed";
    return `<div style="border:1px solid #e6c84a;border-left-width:4px;border-radius:8px;padding:8px 10px;margin-bottom:8px;background:var(--pendbg,#fff8d6)"><div style="font-size:.92em">${esc(p.title)}</div><div style="margin-top:6px;display:flex;gap:6px;flex-wrap:wrap">`+(simple?`<button class="appr" data-d="${p.id}" data-a="approve" style="font-weight:700">承認</button><button data-d="${p.id}" data-a="reject">却下</button>`:"")+`<a href="${window.CHAT_BASE||""}#/changes" class="mut" style="align-self:center">詳細レビュー</a></div></div>`}).join(""):'<div class="mut">承認待ちはありません</div>')+'<div id="chattasks"></div>';
  el.querySelectorAll("[data-d]").forEach(b=>b.onclick=async()=>{const k=ps.find(x=>x.id==b.dataset.d);
    if(b.dataset.a=="approve"&&!confirm((k.kind=="topic_added"?"次のトピックを OpenMetadata / Console / Developer Hub に登録します。\n":"次のトピックを登録から外します。\n")+k.title))return;
    b.disabled=true;await decide(b.dataset.d,b.dataset.a);drawSide()});drawTasks()}
async function pageChat(host){const cfg=await authCfg();
  (host||document.querySelector("#main")).innerHTML=`<style>.cmd-wrap p{margin:4px 0 8px}.cmd-wrap h2,.cmd-wrap h3,.cmd-wrap h4,.cmd-wrap h5{margin:12px 0 6px;font-size:1.05em}.cmd-wrap ul,.cmd-wrap ol{margin:4px 0 8px;padding-left:22px}.cmd-wrap pre{overflow:auto;background:rgba(127,127,127,.12);padding:8px;border-radius:6px;margin:6px 0}.cmd-wrap code{background:rgba(127,127,127,.15);padding:1px 5px;border-radius:4px}.cmd-wrap blockquote{margin:6px 0;padding:2px 10px;border-left:3px solid var(--line);color:var(--mut)}.cmd-wrap hr{border:0;border-top:1px solid var(--line)}.cmd-wrap a{color:var(--acc)}.cmdt{overflow:auto;margin:6px 0 10px;max-width:100%}.cmdt table{width:auto;min-width:100%;font-size:.88em;border-radius:6px}.cmdt th,.cmdt td{padding:6px 10px;vertical-align:top;border-bottom:1px solid var(--line);text-align:left}.cmdt th{background:var(--bg);white-space:nowrap}.cmdt td{min-width:90px;max-width:340px;overflow-wrap:anywhere}.pdot{width:6px;height:6px;border-radius:50%;background:#999;display:inline-block;animation:pbounce 1.1s infinite ease-in-out both}@keyframes pbounce{0%,80%,100%{transform:scale(.6);opacity:.5}40%{transform:scale(1);opacity:1}}</style><div class="crumb">${window.CHAT_CRUMB||"Datamesh Console › AI チャット"}</div><h1>AI チャット</h1><p class="sub" id="chatsub">データメッシュについて質問できます。承認待ちの提案も、ここから承認・却下できます${authToken()?"":' · <a href="#" id="chatlogin">ログイン</a> すると操作者が記録されます'}</p>
  <div style="display:flex;gap:14px;align-items:flex-start;flex-wrap:wrap"><div style="width:210px;flex:none"><button id="thnew" class="appr" style="width:100%;font-weight:700;margin-bottom:8px">＋ 新しい会話</button><div id="thlist"></div></div>
  <div style="flex:1 1 380px;min-width:300px"><div id="chatlog" style="height:calc(100vh - 380px);min-height:300px;overflow:auto;border:1px solid var(--line);border-radius:10px;padding:6px 12px;background:var(--bg)"></div>
  <div style="margin-top:10px;border:1px solid var(--line);border-radius:14px;background:var(--card);padding:10px 14px"><div id="chatopts" style="display:flex;gap:8px;align-items:center;margin-bottom:8px;flex-wrap:wrap"></div>
  <div style="display:flex;gap:10px;align-items:center"><textarea id="chatin" rows="3" placeholder="メッセージを入力... (Enterキーを2回連続で送信、またはボタンをクリック)" style="flex:1;padding:10px 12px;border:1px solid var(--line);border-radius:12px;background:var(--card);color:var(--fg);font:inherit;resize:vertical"></textarea><button id="chatgo" title="送信" style="width:44px;height:44px;border:0;border-radius:50%;background:var(--acc);color:#fff;cursor:pointer;display:grid;place-items:center"><svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor"><path d="M2 21l21-9L2 3v7l15 2-15 2z"/></svg></button></div></div></div>
  <div id="chatside" style="width:300px;flex:none"></div></div>`;
  const li=document.getElementById("chatlogin");if(li)li.onclick=e=>{e.preventDefault();sessionStorage.setItem("dm_ret","#/chat");loginRedirect()};
  document.getElementById("thnew").onclick=()=>{newThread();drawThreads();drawLog();document.getElementById("chatin").focus()};
  document.getElementById("chatgo").onclick=chatSend;let enters=0;document.getElementById("chatin").onkeydown=e=>{if(e.isComposing)return;if(e.key!="Enter"||e.shiftKey){enters=0;return}enters++;if(enters>=2){e.preventDefault();enters=0;const v=e.target.value.replace(/\n+$/,"");e.target.value=v;chatSend()}};
  drawThreads();drawOpts();drawLog();drawSide();
  const pend=sessionStorage.getItem("dm_pend");if(pend&&authToken()){sessionStorage.removeItem("dm_pend");document.getElementById("chatin").value=pend;chatSend()}
  fetch(cfg.apiUrl+"/api/v1/model").then(r=>r.json()).then(j=>{CHAT.model=j.chat||"";drawOpts()}).catch(()=>{})}
// ---- SSE の購読 (Console と OpsManager で共通。切れたら 5 秒後に再接続) ----
function chatSse(path,cb){let stop=false;(async()=>{const c=await authCfg();while(!stop){try{const tk=await ensureToken();if(!tk){await new Promise(r=>setTimeout(r,15000));continue}
    const res=await fetch(c.apiUrl+path,{headers:{Accept:"text/event-stream",Authorization:"Bearer "+tk}});if(res.status==401||res.status==403)sessionStorage.removeItem(AUTHK);if(!res.ok||!res.body)throw new Error(res.status);
    const rd=res.body.getReader(),dec=new TextDecoder();let buf="";for(;;){const {done,value}=await rd.read();if(done)break;buf+=dec.decode(value,{stream:true});let i;
      while((i=buf.indexOf("\n\n"))!==-1){const raw=buf.slice(0,i);buf=buf.slice(i+2);const line=raw.split("\n").find(l=>l.startsWith("data:"));if(!line)continue;try{cb(JSON.parse(line.slice(5).trim()))}catch(e){}}}
  }catch(e){}await new Promise(r=>setTimeout(r,5000))}})();return()=>{stop=true}}
// OpsManager 用: 定期チェックの履歴を読み込み、新しい結果を受け取り、承認待ちを 30 秒ごとに更新する。
// (Console は、同じことを、chatLive() でヘッダーの通知と一緒にやっている。重ねて呼ばないこと)
async function chatTasksLive(){if(CHAT.tlive)return;CHAT.tlive=true;const c=await authCfg();if(!c.apiUrl)return;
  setInterval(()=>{if(!document.hidden&&document.getElementById("chatside"))drawSide()},30000);
  const tk=await ensureToken();if(!tk)return;
  const r=await fetch(c.apiUrl+"/api/v1/scheduled-tasks/recent",{headers:{Authorization:"Bearer "+tk}}).then(r=>r.ok?r.json():{}).catch(()=>({}));
  taskMerge(r.tasks||[]);drawTasks();
  chatSse("/api/v1/scheduled-tasks/stream",t=>{taskMerge([t]);drawTasks()})}
