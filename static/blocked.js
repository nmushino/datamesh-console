// 配備前に止めた変更と、影響を受ける利用者 (F-26)
async function pageBlocked(){
  let list=[];
  try{list=(await (await fetch("/api/blocked")).json()).changes}catch(e){$("#main").innerHTML="止めた変更を取得できません";return}
  if(route.p!="blocked")return;
  const names=a=>a.length?a.map(esc).join(", "):'<span class="mut">なし</span>';
  const rows=list.map(c=>`<tr><td>${esc(jst(c.ts))}</td><td>${esc(c.dataProduct)}</td><td>${esc(c.summary)}<div class="mut">${esc(c.ruleOrGateId)} ${esc(c.artifactRef)}</div></td><td>${c.affected?`<div>データプロダクト: ${names(c.affected.products)}</div><div>利用者: ${names(c.affected.apps)}</div>`:'<span class="mut">特定できません</span>'}</td><td>${c.decision?`却下<div class="mut">${esc(c.decision.by)} ${esc(c.decision.reason)}</div>`:`<button data-rej="${esc(c.eventId)}">却下を記録</button>`}</td></tr>`).join("");
  $("#main").innerHTML=`<div class="crumb">Datamesh Console › 変更検知</div>${chgTabs("blocked")}<h1>止めた変更</h1><p class="sub">配備の前の検査が止めた変更です。影響を受けるのは、変更元を直接または間接に使うデータプロダクトと利用者です。</p>
  <div class="card" style="padding:0"><table style="border:0"><thead><tr><th>日時</th><th>変更元</th><th>内容</th><th>影響を受ける先</th><th>所有者の判断</th></tr></thead><tbody>${rows||'<tr><td colspan="5" class="mut">止めた変更はありません</td></tr>'}</tbody></table></div>`;
  document.querySelectorAll("[data-rej]").forEach(b=>b.onclick=async()=>{
    const reason=prompt("却下の理由");if(reason===null)return;
    const ah=await authHeaders();if(!ah)return;
    const r=await fetch(`/api/blocked/${b.dataset.rej}/reject`,{method:"POST",headers:Object.assign({"Content-Type":"application/json"},ah),body:JSON.stringify({reason})});
    if(r.ok)pageBlocked();else alert((await r.json().catch(()=>({}))).error||"記録できません")});
}
