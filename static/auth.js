// Keycloak ログイン (Console と OpsManager で共通)。承認・却下とチャットの送信で使う
// ---- Keycloak ログイン (Console の利用はログインが前提。管理者は全機能、利用者はデータプロダクト・データメッシュ・利用申請だけ) ----
const AUTHK="dm_tok";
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
  if(Date.now()-last<20000){document.body.innerHTML='<div style="font:16px system-ui;max-width:560px;margin:15vh auto;padding:0 20px"><h2>ログインできませんでした</h2><p>Keycloak のログインが完了しないか、この画面を使う権限がありません。管理者に確認してください。</p><p><a href="/console">もう一度ログインする</a></p></div>';sessionStorage.removeItem("dm_lt");return}
  sessionStorage.setItem("dm_lt",String(Date.now()));await loginRedirect()}
// 画面を出す前に呼ぶ。入れれば true (window.ME = {name, admin, required})。入れなければ、ログインへ移して false
async function authGate(){const c=await authCfg();if(!c.issuer){window.ME={name:"",admin:true,required:false};return true}
  let r=await window._fetch0("/api/me");
  if(r.ok){const me=await r.json();if(!me.required){window.ME=me;return true}}
  let t=authToken()||await ensureToken();if(!t){await gotoLogin();return false}
  r=await window._fetch0("/api/me",{headers:{Authorization:"Bearer "+t}});
  if(!r.ok){await gotoLogin();return false}
  window.ME=await r.json();sessionStorage.removeItem("dm_lt");mountUser();return true}

// ログインしている人の名前と、ログアウトのボタン (ヘッダーの右側)
function mountUser(){if(!window.ME||!window.ME.required||document.getElementById("whoami"))return;
  const w=document.createElement("div");w.id="whoami";w.style.cssText="display:flex;align-items:center;gap:8px;margin-left:8px;font-size:13px;white-space:nowrap";
  const name=document.createElement("span");name.textContent=window.ME.name||"";name.title=window.ME.admin?"管理者":"利用者";
  const role=document.createElement("span");role.textContent=window.ME.admin?"管理者":"利用者";role.style.cssText="padding:1px 8px;border-radius:99px;font-size:11px;font-weight:700;background:"+(window.ME.admin?"var(--accbg,#e8eefc)":"var(--bg,#eee)")+";border:1px solid var(--line,#ccc)";
  const b=document.createElement("button");b.type="button";b.textContent="ログアウト";b.className="bt";b.style.cssText="padding:4px 10px;border:1px solid var(--line,#ccc);border-radius:8px;background:var(--card,#fff);color:var(--fg,#000);cursor:pointer";b.onclick=logout;
  w.append(name,role,b);const g=document.getElementById("st"),top=document.querySelector(".top");
  if(g&&g.parentNode)g.parentNode.insertBefore(w,g);else if(top)top.appendChild(w)}
// ログアウト: この画面のトークンを消し、Keycloak のセッションも終わらせて、Console へ戻る (戻ると、ログイン画面になる)
async function logout(){const c=await authCfg();for(const k of Object.keys(sessionStorage))if(k===AUTHK||k.startsWith("dm_"))sessionStorage.removeItem(k);
  if(!c.issuer){location.href="/console";return}
  location.href=c.issuer+"/protocol/openid-connect/logout?"+new URLSearchParams({client_id:c.clientId,post_logout_redirect_uri:location.origin+"/console"})}
