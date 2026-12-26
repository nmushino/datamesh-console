// カオスモンキーテスト (F-20 / F-21)
let demoTimer=null;
async function pageDemo(){
  clearTimeout(demoTimer);
  let d;
  try{d=await (await fetch("/api/demo")).json()}catch(e){$("#main").innerHTML="状態を取得できません";return}
  if(route.p!="demo")return;
  const active=Object.entries(d.active);
  const label=id=>(d.ops.find(o=>o.id==id)||{}).label||id;
  const blocked=active.length||d.busy;
  const ops=d.ops.map(o=>`<div style="display:flex;justify-content:space-between;align-items:center;gap:12px;padding:8px 0;border-top:1px solid var(--line)"><span>${esc(o.label)}${o.available?"":' <span class="mut">(未対応、または接続先がありません)</span>'}</span>${o.available?`<button data-op="${o.id}" ${blocked?"disabled":""}>実行</button>`:""}</div>`).join("");
  const hyps=d.ops.filter(o=>o.hypothesis).map(o=>`<tr><td>${esc(o.label)}</td><td>${esc(o.hypothesis)}</td></tr>`).join("");
  const run=active.map(([op,r])=>`<div class="card" style="border-color:var(--down);margin-bottom:12px"><b>実行中: ${esc(label(op))}</b> <span>残り ${Math.max(0,Math.ceil((r.until-Date.now())/1000))} 秒</span> <button data-restore="${op}">今すぐ戻す</button>${r.error?`<div style="color:var(--down)">${esc(r.error)}</div>`:""}</div>`).join("");
  const val=(m,k,u)=>m&&m[k]!=null?esc(m[k])+u:'<span class="mut">未計測</span>';
  const exps=d.experiments.map(x=>{const p=x.phases;
    const rows=[["errorRate","エラー率"," %"],["p95","応答時間 (95%)"," ms"],["throughput","スループット"," 件/秒"]].map(([k,n,u])=>`<tr><td>${n}</td><td>${val(p.before,k,u)}</td><td>${val(p.during,k,u)}</td><td>${val(p.after,k,u)}</td></tr>`).join("");
    return `<div class="card" style="margin-bottom:12px"><div><b>${esc(label(x.op))}</b> <span class="mut">${esc(jst(x.started))} ${esc(x.by)}</span> — <b style="color:var(--${x.verdict=="反証"?"down":x.verdict=="仮説どおり"?"ok":"mut"})">${esc(x.verdict)}</b></div>${x.error?`<div style="color:var(--down)">${esc(x.error)}</div>`:""}
    <table><thead><tr><th>指標</th><th>実行前</th><th>実行中</th><th>復旧後</th></tr></thead><tbody>${rows}</tbody></table>
    <div>原因と直すこと: ${x.note?esc(x.note):'<span class="mut">未記入</span>'} <button data-note="${x.id}">記録する</button></div></div>`}).join("");
  const counters=d.counters.map(c=>`<tr><td>${esc(c.label)}</td><td>${c.value==null?'<span class="mut">未計測</span>':esc(c.value)}</td></tr>`).join("");
  $("#main").innerHTML=`<h1>カオスモンキーテスト</h1><p class="sub">わざと障害と負荷を起こして、仮説どおりに動くかを確かめます。回線の切断とアプリの停止は、${d.autoRestoreSec} 秒で自動的に戻ります。</p>${run}
  <h2>1. 定常状態の定義</h2><div class="card"><div>確認用の注文を ${d.probeCount} 件続けて送り、注文の受付を測ります。正常の範囲は、次のとおりです。</div>
  <ul><li>エラー率: ${esc(d.limits.errorRate)} % 以下</li><li>応答時間 (95%): ${esc(d.limits.p95)} ms 以下</li><li>スループット (受け付けた件数/秒): 参考値 (判定には使いません)</li></ul>
  <div class="mut">確認用の注文 (注文者名「テスト」) は、売上の集計にも入ります。${d.measurable?"":" 注文の送り先がないので、今は測れません。"}</div></div>
  <h2>2. 仮説の設定</h2><div class="card" style="padding:0"><table style="border:0"><thead><tr><th>操作</th><th>仮説 (定常状態が続く)</th></tr></thead><tbody>${hyps}</tbody></table></div>
  <p class="mut">対照群は作れないので、実行前の値と比べます。最後まで欠けなく処理されたかは、この画面では確かめません。</p>
  <h2>3. 現実的な変数の導入</h2><div class="card"><div style="padding-bottom:8px"><button data-op="random" ${blocked?"disabled":""}>ランダムに 1 つ止める</button></div>${ops}<div id="demomsg" aria-live="polite"></div></div>
  <h2>4. 反証と改善</h2>${exps||'<div class="card mut">まだ実験していません</div>'}
  <p class="mut">反証になったら、原因を特定し、冗長化、タイムアウト、アラート、手順書を見直して、もう一度実行します。</p>
  <h2>効果のカウンター</h2><div class="card" style="padding:0"><table style="border:0"><tbody>${counters}</tbody></table></div>`;
  const send=async(path,body)=>{const ah=await authHeaders();if(!ah)return;
    const r=await fetch(path,{method:"POST",headers:Object.assign({"Content-Type":"application/json"},ah),body:JSON.stringify(body||{})});
    if(!r.ok){$("#demomsg").textContent=(await r.json().catch(()=>({}))).error||"実行できません";return}
    pageDemo()};
  document.querySelectorAll("[data-op]").forEach(b=>b.onclick=()=>{b.disabled=true;send("/api/demo/"+b.dataset.op+"/run")});
  document.querySelectorAll("[data-restore]").forEach(b=>b.onclick=()=>send("/api/demo/"+b.dataset.restore+"/restore"));
  document.querySelectorAll("[data-note]").forEach(b=>b.onclick=()=>{const note=prompt("原因と直すこと");if(note!==null)send("/api/demo/"+b.dataset.note+"/note",{note})});
  if(blocked||d.experiments.some(x=>x.verdict=="未判定"&&!x.error&&Date.now()-x.started<150000))demoTimer=setTimeout(pageDemo,2000);
}
