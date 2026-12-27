// データプロダクトの利用申請と承認 (F-12)
const ACCESS_ST={pending:"承認待ち",approved:"承認済み",rejected:"却下"};
const accessNote='<p class="sub">だれが何の目的で使うかを残し、管理者が変更検知で承認した利用者は、データメッシュ構成と影響分析に載ります。</p>';

(()=>{if(document.getElementById("acccss"))return;const st=document.createElement("style");st.id="acccss";st.textContent=`
.accard{padding:22px 24px}
.accf{display:grid;grid-template-columns:1fr 1fr;gap:16px 20px;max-width:760px}
.accfield{display:flex;flex-direction:column;gap:6px;min-width:0}.accwide{grid-column:1/-1}
.accfield>span{font-size:calc(12px*var(--fs,1));font-weight:700;color:var(--mut);letter-spacing:.02em}
.accfield input,.accfield select,.accfield textarea{width:100%;font:inherit;padding:10px 12px;border:1px solid var(--line);border-radius:10px;background:var(--card);color:var(--fg);transition:border-color .15s,box-shadow .15s}
.accfield textarea{min-height:96px;resize:vertical}
.accfield input:focus,.accfield select:focus,.accfield textarea:focus{outline:none;border-color:var(--acc);box-shadow:0 0 0 3px var(--accbg)}
.accfield input::placeholder,.accfield textarea::placeholder{color:var(--mut);opacity:.7}
.accact{grid-column:1/-1;display:flex;align-items:center;gap:14px}
.accbtn{display:inline-flex;align-items:center;gap:8px;padding:10px 24px;border:0;border-radius:999px;background:linear-gradient(135deg,#6a4ce2,#4f2fe0);color:#fff;font:inherit;font-weight:700;letter-spacing:.02em;cursor:pointer;box-shadow:0 2px 8px rgba(79,47,224,.35);transition:transform .12s,box-shadow .12s,filter .12s}
.accbtn:hover{transform:translateY(-1px);box-shadow:0 6px 16px rgba(79,47,224,.4);filter:brightness(1.05)}.accbtn:active{transform:none;box-shadow:0 1px 4px rgba(79,47,224,.4)}
.accbtn:focus-visible{outline:none;box-shadow:0 0 0 3px var(--accbg),0 0 0 5px var(--acc)}.accbtn:disabled{opacity:.6;cursor:wait;transform:none}
#accmsg{color:var(--down);font-size:calc(13px*var(--fs,1))}
@media(max-width:640px){.accf{grid-template-columns:1fr}}`;document.head.appendChild(st)})();

async function pageAccess(){
  const q=route.q.product||"";
  let list=[];
  try{list=(await (await fetch("/api/access-requests")).json()).requests}catch(e){$("#main").innerHTML="申請の一覧を取得できません";return}
  if(route.p!="access")return;
  const title=id=>(prod(id)||{title:id}).title;
  const rows=list.map(r=>`<tr><td><a href="#/products/${esc(r.product)}">${esc(title(r.product))}</a></td><td>${esc(r.applicant)} <span class="mut">(${esc(domOf(r.team).name)})</span></td><td>${esc(r.purpose)}</td><td>${ACCESS_ST[r.status]}${r.decidedBy?`<div class="mut">${esc(r.decidedBy)} ${esc(r.reason||"")}</div>`:""}</td><td>${r.status=="pending"?(isAdmin()?`<a href="#/changes">変更検知で承認</a>`:`<span class="mut">管理者の承認待ち</span>`):r.status=="approved"?`<button data-conn="${esc(r.product)}">接続情報</button>`:""}</td></tr>`).join("");
  const opt=(items,sel)=>items.map(([v,t])=>`<option value="${esc(v)}" ${v==sel?"selected":""}>${esc(t)}</option>`).join("");
  $("#main").innerHTML=`<h1>利用申請</h1>${accessNote}
  <h2>申請する</h2><div class="card accard"><form id="accform" class="accf">
   <label class="accfield"><span>データプロダクト</span><select name="product" required>${opt(CAT.products.map(p=>[p.id,p.title]),q)}</select></label>
   <label class="accfield"><span>所属のドメイン</span><select name="team" required>${opt(CAT.domains.map(d=>[d.id,d.name]))}</select></label>
   <label class="accfield accwide"><span>利用者 (チームやアプリの名前)</span><input name="applicant" maxlength="60" required placeholder="例: sales-dashboard"></label>
   <label class="accfield accwide"><span>利用の目的</span><textarea name="purpose" maxlength="500" required></textarea></label>
   <div class="accact"><button class="accbtn" type="submit"><svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M22 2 11 13"/><path d="M22 2 15 22l-4-9-9-4z"/></svg>申請する</button><span id="accmsg" aria-live="polite"></span></div></form></div>
  <h2>申請の一覧</h2><div class="card" style="padding:0"><table style="border:0"><thead><tr><th>データプロダクト</th><th>利用者</th><th>目的</th><th>状態</th><th></th></tr></thead><tbody>${rows||'<tr><td colspan="5" class="mut">申請はありません</td></tr>'}</tbody></table></div>
  <div id="accconn"></div>`;
  $("#accform").onsubmit=async ev=>{ev.preventDefault();const bt=ev.target.querySelector(".accbtn");bt.disabled=true;
    const r=await fetch("/api/access-requests",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(Object.fromEntries(new FormData(ev.target)))});
    if(r.ok)pageAccess();else{bt.disabled=false;$("#accmsg").textContent=(await r.json().catch(()=>({}))).error||"申請できません"}};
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
