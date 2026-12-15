// Keycloak ログイン (Console と OpsManager で共通)。承認・却下とチャットの送信で使う
// ---- Keycloak ログイン (承認・却下のときだけ要る。見るだけならログイン不要) ----
const AUTHK="dm_tok";
async function authCfg(){return window._ac||(window._ac=await fetch("/api/auth-config").then(r=>r.json()))}
const b64u=buf=>btoa(String.fromCharCode(...new Uint8Array(buf))).replace(/\+/g,"-").replace(/\//g,"_").replace(/=+$/,"");
async function loginRedirect(){const c=await authCfg();if(!c.issuer){alert("認証の設定(OIDC_ISSUER)がありません");return false}
  const ver=b64u(crypto.getRandomValues(new Uint8Array(32))),ch=b64u(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(ver))),st=b64u(crypto.getRandomValues(new Uint8Array(12)));
  sessionStorage.setItem("dm_ver",ver);sessionStorage.setItem("dm_st",st);sessionStorage.setItem("dm_ret",location.hash||"#/alerts");if(window.CHAT_BACK)sessionStorage.setItem("dm_back",window.CHAT_BACK);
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
