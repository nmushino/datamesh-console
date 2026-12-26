// デモの操作と効果のカウンター (F-20 / F-21)
let demoTimer=null;
async function pageDemo(){
  clearTimeout(demoTimer);
  let d;
  try{d=await (await fetch("/api/demo")).json()}catch(e){$("#main").innerHTML="状態を取得できません";return}
  if(route.p!="demo")return;
  const active=Object.entries(d.active);
  const ops=d.ops.map(o=>`<div style="display:flex;justify-content:space-between;align-items:center;gap:12px;padding:8px 0;border-top:1px solid var(--line)"><span>${esc(o.label)}${o.available?"":' <span class="mut">(未対応、または接続先がありません)</span>'}</span>${o.available?`<button data-op="${o.id}" ${active.length&&o.id!="burst"?"disabled":""}>実行</button>`:""}</div>`).join("");
  const run=active.map(([op,r])=>`<div class="card" style="border-color:var(--down);margin-bottom:12px"><b>実行中: ${esc((d.ops.find(o=>o.id==op)||{}).label||op)}</b> <span>残り ${Math.max(0,Math.ceil((r.until-Date.now())/1000))} 秒</span> <button data-restore="${op}">今すぐ戻す</button>${r.error?`<div style="color:var(--down)">${esc(r.error)}</div>`:""}</div>`).join("");
  const counters=d.counters.map(c=>`<tr><td>${esc(c.label)}</td><td>${c.value==null?'<span class="mut">未計測</span>':esc(c.value)}</td></tr>`).join("");
  const hist=d.history.map(h=>`<tr><td>${esc(jst(h.started))}</td><td>${esc(h.op)}</td><td>${esc(h.by||"")}</td><td>${h.op=="burst"?`送信 ${h.sent} 件、失敗 ${h.failed} 件`:`${Math.round((h.restored-h.started)/1000)} 秒で復旧`}</td></tr>`).join("");
  $("#main").innerHTML=`<h1>デモ操作</h1><p class="sub">回線の切断は拠点間の複製の一時停止で、アプリの停止は台数を 0 にして起こします。${d.autoRestoreSec} 秒で自動的に戻ります。</p>${run}
  <h2>壊してみる</h2><div class="card">${ops}<div id="demomsg" aria-live="polite"></div></div>
  <h2>効果のカウンター</h2><div class="card" style="padding:0"><table style="border:0"><tbody>${counters}</tbody></table></div>
  <h2>操作の記録</h2><div class="card" style="padding:0"><table style="border:0"><thead><tr><th>日時</th><th>操作</th><th>実行した人</th><th>結果</th></tr></thead><tbody>${hist||'<tr><td colspan="4" class="mut">まだありません</td></tr>'}</tbody></table></div>`;
  const send=async path=>{const ah=await authHeaders();if(!ah)return;
    const r=await fetch(path,{method:"POST",headers:ah});
    if(!r.ok){$("#demomsg").textContent=(await r.json().catch(()=>({}))).error||"実行できません";return}
    pageDemo()};
  document.querySelectorAll("[data-op]").forEach(b=>b.onclick=()=>{b.disabled=true;send("/api/demo/"+b.dataset.op+"/run")});
  document.querySelectorAll("[data-restore]").forEach(b=>b.onclick=()=>send("/api/demo/"+b.dataset.restore+"/restore"));
  if(active.length)demoTimer=setTimeout(pageDemo,2000);
}
