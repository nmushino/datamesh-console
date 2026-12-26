// データプロダクトの利用申請と承認 (F-12)
const ACCESS_ST={pending:"承認待ち",approved:"承認済み",rejected:"却下"};
const accessNote='<p class="sub">Kafka には認証がないため、承認は接続を制限しません。だれが何の目的で使うかを残し、承認した利用者は地図と影響分析に載ります。</p>';

async function pageAccess(){
  const q=route.q.product||"";
  let list=[];
  try{list=(await (await fetch("/api/access-requests")).json()).requests}catch(e){$("#main").innerHTML="申請の一覧を取得できません";return}
  if(route.p!="access")return;
  const title=id=>(prod(id)||{title:id}).title;
  const rows=list.map(r=>`<tr><td><a href="#/products/${esc(r.product)}">${esc(title(r.product))}</a></td><td>${esc(r.applicant)} <span class="mut">(${esc(domOf(r.team).name)})</span></td><td>${esc(r.purpose)}</td><td>${ACCESS_ST[r.status]}${r.decidedBy?`<div class="mut">${esc(r.decidedBy)} ${esc(r.reason||"")}</div>`:""}</td><td>${r.status=="pending"?`<button data-ok="${esc(r.id)}">承認</button> <button data-ng="${esc(r.id)}">却下</button>`:r.status=="approved"?`<button data-conn="${esc(r.product)}">接続情報</button>`:""}</td></tr>`).join("");
  const opt=(items,sel)=>items.map(([v,t])=>`<option value="${esc(v)}" ${v==sel?"selected":""}>${esc(t)}</option>`).join("");
  $("#main").innerHTML=`<h1>利用申請</h1>${accessNote}
  <h2>申請する</h2><div class="card"><form id="accform" style="display:grid;gap:8px;max-width:560px">
   <label>データプロダクト <select name="product" required>${opt(CAT.products.map(p=>[p.id,p.title]),q)}</select></label>
   <label>利用者 (チームやアプリの名前) <input name="applicant" maxlength="60" required></label>
   <label>所属のドメイン <select name="team" required>${opt(CAT.domains.map(d=>[d.id,d.name]))}</select></label>
   <label>利用の目的 <textarea name="purpose" maxlength="500" required></textarea></label>
   <div><button>申請する</button> <span id="accmsg" aria-live="polite"></span></div></form></div>
  <h2>申請の一覧</h2><div class="card" style="padding:0"><table style="border:0"><thead><tr><th>データプロダクト</th><th>利用者</th><th>目的</th><th>状態</th><th></th></tr></thead><tbody>${rows||'<tr><td colspan="5" class="mut">申請はありません</td></tr>'}</tbody></table></div>
  <div id="accconn"></div>`;
  $("#accform").onsubmit=async ev=>{ev.preventDefault();
    const r=await fetch("/api/access-requests",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(Object.fromEntries(new FormData(ev.target)))});
    if(r.ok)pageAccess();else $("#accmsg").textContent=(await r.json().catch(()=>({}))).error||"申請できません"};
  const decide=async(id,act)=>{
    const reason=act=="reject"?prompt("却下の理由"):"";
    if(reason===null)return;
    const ah=await authHeaders();if(!ah)return;
    const r=await fetch(`/api/access-requests/${id}/${act}`,{method:"POST",headers:Object.assign({"Content-Type":"application/json"},ah),body:JSON.stringify({reason})});
    if(r.ok){CAT=await (await fetch("/api/catalog")).json();pageAccess()}else alert((await r.json().catch(()=>({}))).error||"処理できません")};
  document.querySelectorAll("[data-ok]").forEach(b=>b.onclick=()=>decide(b.dataset.ok,"approve"));
  document.querySelectorAll("[data-ng]").forEach(b=>b.onclick=()=>decide(b.dataset.ng,"reject"));
  document.querySelectorAll("[data-conn]").forEach(b=>b.onclick=async()=>{
    const list=await (await fetch("/api/samples/"+encodeURIComponent(b.dataset.conn))).json();
    $("#accconn").innerHTML=`<h2>接続情報とサンプルコード: ${esc(title(b.dataset.conn))}</h2><div id="apisamples"></div>`;
    renderSamples(list);$("#accconn").scrollIntoView()});
}
