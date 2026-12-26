// Keycloak ログイン (Console と OpsManager で共通)。承認・却下とチャットの送信で使う
// ---- Keycloak ログイン (Console の利用はログインが前提。管理者は全機能、利用者はデータプロダクト・データメッシュ・利用申請だけ) ----
const AUTHK="dm_tok";
// 認証が済むまで、画面 (ヘッダー・メニュー) を隠す。ログイン画面へ移る前に、一瞬ヘッダーが見えるのを防ぐ (10 秒たっても済まないときは、出す)
(function(){const st=document.createElement("style");st.textContent="html.dm-pend body{visibility:hidden}";document.head.appendChild(st);document.documentElement.classList.add("dm-pend");setTimeout(()=>window.dmReveal&&window.dmReveal(),10000)})();
window.dmReveal=()=>document.documentElement.classList.remove("dm-pend");
async function authCfg(){return window._ac||(window._ac=await fetch("/api/auth-config").then(r=>r.json()))}
const b64u=buf=>btoa(String.fromCharCode(...new Uint8Array(buf))).replace(/\+/g,"-").replace(/\//g,"_").replace(/=+$/,"");
async function loginRedirect(){const c=await authCfg();if(!c.issuer){alert("認証の設定(OIDC_ISSUER)がありません");return false}
  const ver=b64u(crypto.getRandomValues(new Uint8Array(32))),ch=b64u(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(ver))),st=b64u(crypto.getRandomValues(new Uint8Array(12)));
  sessionStorage.setItem("dm_ver",ver);sessionStorage.setItem("dm_st",st);sessionStorage.setItem("dm_ret",location.hash||"#/alerts");if(window.LOGIN_BACK||window.CHAT_BACK)sessionStorage.setItem("dm_back",window.LOGIN_BACK||window.CHAT_BACK);
  location.href=c.issuer+"/protocol/openid-connect/auth?"+new URLSearchParams({client_id:c.clientId,redirect_uri:location.origin+"/console",response_type:"code",scope:"openid",state:st,code_challenge:ch,code_challenge_method:"S256"});return true}
async function handleAuthCallback(){const q=new URLSearchParams(location.search);if(!q.get("code"))return;
  const c=await authCfg();if(q.get("state")!==sessionStorage.getItem("dm_st"))return;
  const r=await fetch(c.issuer+"/protocol/openid-connect/token",{method:"POST",headers:{"Content-Type":"application/x-www-form-urlencoded"},body:new URLSearchParams({grant_type:"authorization_code",client_id:c.clientId,code:q.get("code"),redirect_uri:location.origin+"/console",code_verifier:sessionStorage.getItem("dm_ver")||""})}).then(r=>r.json());
  if(r.access_token)sessionStorage.setItem(AUTHK,JSON.stringify({t:r.access_token,exp:Date.now()+((r.expires_in||300)-20)*1000}));
  const bk=sessionStorage.getItem("dm_back");if(bk){sessionStorage.removeItem("dm_back");location.replace(bk);return}      // OpsManager など、別のページから始めたログインは、そこへ戻す
  history.replaceState(null,"",location.pathname+(sessionStorage.getItem("dm_ret")||"#/alerts"))}
function authToken(){try{const o=JSON.parse(sessionStorage.getItem(AUTHK)||"null");return o&&o.exp>Date.now()?o.t:null}catch(e){return null}}
let _ens=null;   // 期限切れのトークンを、非表示フレームで静かに更新する (Keycloak のセッションが生きていれば画面遷移なし)
function ensureToken(){const t=authToken();if(t)return Promise.resolve(t);if(_ens)return _ens;
  return _ens=(async()=>{try{const c=await authCfg();if(!c.issuer)return null;
    const ver=b64u(crypto.getRandomValues(new Uint8Array(32))),ch=b64u(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(ver))),st=b64u(crypto.getRandomValues(new Uint8Array(12)));
    sessionStorage.setItem("dm_ver",ver);sessionStorage.setItem("dm_st",st);
    const f=document.createElement("iframe");f.style.display="none";f.src=c.issuer+"/protocol/openid-connect/auth?"+new URLSearchParams({client_id:c.clientId,redirect_uri:location.origin+"/console",response_type:"code",scope:"openid",state:st,code_challenge:ch,code_challenge_method:"S256",prompt:"none"});
    document.body.appendChild(f);for(let i=0;i<40&&!authToken();i++)await new Promise(r=>setTimeout(r,200));f.remove();return authToken()}finally{_ens=null}})()}
async function authHeaders(){const t=authToken();if(!t){await loginRedirect();return null}return{Authorization:"Bearer "+t}}

// ---- ログイン前提 ----
// /api/* には、いつもトークンを付ける (期限が切れていたら、静かに更新する)。ログインが要らない設定のときは、何も付けない
window._fetch0=window.fetch.bind(window);
window.fetch=async function(u,o){const url=typeof u==="string"?u:(u&&u.url)||"",isApi=/^\/?api\//.test(url)&&!/^\/?api\/(auth-config|me)\b/.test(url);
  if(isApi){o=Object.assign({},o||{});const h=new Headers(o.headers||{});
    if(!h.has("Authorization")){const t=authToken()||(window.ME&&window.ME.required?await ensureToken().catch(()=>null):null);if(t)h.set("Authorization","Bearer "+t)}
    o.headers=h}
  const r=await window._fetch0(u,o);
  if(r.status===401&&isApi&&window.ME&&window.ME.required){try{if((await r.clone().json()).login)gotoLogin()}catch(e){}}
  return r};
// ログインへ。戻ってもまだ入れないとき (client の設定の誤りなど) に、ぐるぐる回らないよう、20 秒以内の 2 回目は止める
async function gotoLogin(){const last=+sessionStorage.getItem("dm_lt")||0;
  if(Date.now()-last<20000){dmReveal();document.body.innerHTML='<div style="font:16px system-ui;max-width:560px;margin:15vh auto;padding:0 20px"><h2>ログインできませんでした</h2><p>Keycloak のログインが完了しないか、この画面を使う権限がありません。管理者に確認してください。</p><p><a href="/console">もう一度ログインする</a></p></div>';sessionStorage.removeItem("dm_lt");return}
  sessionStorage.setItem("dm_lt",String(Date.now()));await loginRedirect()}
// 画面を出す前に呼ぶ。入れれば true (window.ME = {name, admin, required})。入れなければ、ログインへ移して false
async function authGate(){const c=await authCfg();if(!c.issuer){window.ME={name:"",admin:true,required:false};dmReveal();return true}
  let r=await window._fetch0("/api/me");
  if(r.ok){const me=await r.json();if(!me.required){window.ME=me;dmReveal();return true}}
  let t=authToken()||await ensureToken();if(!t){await gotoLogin();return false}
  r=await window._fetch0("/api/me",{headers:{Authorization:"Bearer "+t}});
  if(!r.ok){await gotoLogin();return false}
  window.ME=await r.json();sessionStorage.removeItem("dm_lt");mountUser();dmReveal();return true}

// ログインしている人の名前と、ログアウトのボタン (ヘッダーの右側)
function mountUser(){if(!window.ME||!window.ME.required||document.getElementById("whoami"))return;
  if(!document.getElementById("whocss")){const c=document.createElement("style");c.id="whocss";
    c.textContent="#whoami{display:flex;align-items:center;gap:8px;margin-left:8px;font-size:13px;white-space:nowrap}"
    +"#whoami .av{width:28px;height:28px;border-radius:50%;background:var(--accbg,#e8eefc);color:var(--acc,#4f2fe0);display:inline-flex;align-items:center;justify-content:center;font-size:12px;font-weight:700;flex:none}"
    +"#whoami .rb{padding:1px 8px;border-radius:99px;font-size:11px;font-weight:700;border:1px solid var(--line,#ccc);background:var(--bg,#eee)}#whoami .rb.adm{background:var(--accbg,#e8eefc);color:var(--acc,#4f2fe0)}"
    +"#whoami .lo{width:34px;height:34px;display:inline-flex;align-items:center;justify-content:center;border:1px solid var(--line,#ccc);border-radius:8px;background:var(--card,#fff);color:var(--fg,#000);cursor:pointer;padding:0}#whoami .lo:hover{border-color:var(--acc,#4f2fe0);color:var(--acc,#4f2fe0)}"
    +"#whoami .dv{width:1px;height:22px;background:var(--line,#ccc)}"
    +"@media(max-width:900px){#whoami .nm,#whoami .rb{display:none}}";document.head.appendChild(c)}
  const w=document.createElement("div");w.id="whoami";
  const nm=window.ME.name||"",adm=!!window.ME.admin,rl=adm?"管理者":"利用者";
  const dv=document.createElement("span");dv.className="dv";
  const av=document.createElement("span");av.className="av";av.textContent=(nm.trim()[0]||"?").toUpperCase();av.title=nm+" ("+rl+")";av.setAttribute("data-no-i18n","");
  const name=document.createElement("span");name.className="nm";name.textContent=nm;name.setAttribute("data-no-i18n","");
  const role=document.createElement("span");role.className="rb"+(adm?" adm":"");role.textContent=rl;
  const b=document.createElement("button");b.type="button";b.className="lo";b.title="ログアウト";b.setAttribute("aria-label","ログアウト");b.onclick=logout;
  b.innerHTML='<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M14 8V6a2 2 0 0 0-2-2H6a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2h6a2 2 0 0 0 2-2v-2"/><path d="M9 12h12l-3-3m3 3-3 3"/></svg>';
  w.append(dv,av,name,role,b);
  const lb=document.getElementById("langbtn"),st=document.getElementById("st"),top=document.querySelector(".top");
  if(lb&&lb.parentNode)lb.after(w);else if(st&&st.parentNode)st.after(w);else if(top)top.appendChild(w)}
// ログアウト: この画面のトークンを消し、Keycloak のセッションも終わらせて、Console へ戻る (戻ると、ログイン画面になる)
async function logout(){const c=await authCfg();for(const k of Object.keys(sessionStorage))if(k===AUTHK||k.startsWith("dm_"))sessionStorage.removeItem(k);
  if(!c.issuer){location.href="/console";return}
  location.href=c.issuer+"/protocol/openid-connect/logout?"+new URLSearchParams({client_id:c.clientId,post_logout_redirect_uri:location.origin+"/console"})}
