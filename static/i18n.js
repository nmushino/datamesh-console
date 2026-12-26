// 日英の切り替え (Console と OpsManager で共通)。
// 画面の文字は、日本語で書いてあり、英語にするときは、画面に出た文字を、辞書 (i18n-en.js) で置き換える。
//   - 文字の全体が辞書にあれば、それを使う。無ければ、パターン (I18N_PAT) と、辞書の語句を、長い順に置き換える。
//   - 辞書に無い日本語は、そのまま残る (サーバーが作る文・AI の返事・ユーザーが書いた文は、訳さない)。
//   - 言語は、localStorage の "lang" (ja / en)。未選択なら、ブラウザの言語に合わせる。
(function () {
  const KEY = "lang", JA = /[ぁ-んァ-ヶ一-龥]/;
  const pick = () => { const v = localStorage.getItem(KEY); if (v === "ja" || v === "en") return v; return (navigator.language || "ja").toLowerCase().startsWith("ja") ? "ja" : "en"; };
  let lang = pick();
  const D = window.I18N_EN || {}, PAT = window.I18N_PAT || [];
  const esc = s => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const keys = Object.keys(D).filter(k => k.length > 1).sort((a, b) => b.length - a.length);   // 1 文字の語句は、全体が一致したときだけ
  const RE = keys.length ? new RegExp(keys.map(esc).join("|"), "g") : null;
  window.LANG = () => lang;
  window.LOCALE = () => lang === "en" ? "en-US" : "ja-JP";

  function tr(s) {
    if (!JA.test(s)) return s;
    const t = s.trim(), lead = s.slice(0, s.indexOf(t)), tail = s.slice(s.indexOf(t) + t.length);
    if (D[t] !== undefined) return lead + D[t] + tail;
    let r = s;
    if (RE) r = r.replace(RE, m => D[m]);
    for (const [re, rep] of PAT) r = r.replace(re, rep);
    return r;
  }
  window.t = tr;   // 画面を作るコードから、使ってもよい: t("日本語")

  const SKIP = n => { for (let e = n.nodeType === 1 ? n : n.parentNode; e; e = e.parentNode) { if (e.nodeType !== 1) continue; const g = e.tagName; if (g === "SCRIPT" || g === "STYLE" || g === "TEXTAREA" || g === "NOSCRIPT") return true; if (e.hasAttribute && e.hasAttribute("data-no-i18n")) return true; if (e.classList && e.classList.contains("msgrow")) return true } return false };
  const orig = new WeakMap(), out = new WeakMap();           // 文字のノード: 元の文 / 訳した文
  const aorig = new WeakMap();                              // 要素: {属性: [元, 訳]}
  const ATTRS = ["placeholder", "title", "aria-label", "alt"];

  function doText(n) {
    if (lang !== "en" || SKIP(n)) return;
    const cur = n.data; if (out.get(n) === cur || !JA.test(cur)) return;
    orig.set(n, cur); const r = tr(cur); out.set(n, r); if (r !== cur) n.data = r;
  }
  function doAttrs(e) {
    if (lang !== "en" || SKIP(e)) return;
    for (const a of ATTRS) {
      const v = e.getAttribute(a); if (v == null || !JA.test(v)) continue;
      const m = aorig.get(e) || {}; if (m[a] && m[a][1] === v) continue;
      const r = tr(v); m[a] = [v, r]; aorig.set(e, m); if (r !== v) e.setAttribute(a, r);
    }
  }
  function walk(root) {
    if (root.nodeType === 3) return doText(root);
    if (root.nodeType !== 1) return;
    doAttrs(root);
    const w = document.createTreeWalker(root, NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT);
    let n; while ((n = w.nextNode())) n.nodeType === 3 ? doText(n) : doAttrs(n);
  }
  function revert() {
    const w = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT);
    let n; while ((n = w.nextNode())) {
      if (n.nodeType === 3) { if (orig.has(n) && n.data === out.get(n)) n.data = orig.get(n); }
      else { const m = aorig.get(n); if (m) for (const a in m) if (n.getAttribute(a) === m[a][1]) n.setAttribute(a, m[a][0]); }
    }
  }
  function apply() { document.documentElement.lang = lang; document.title = lang === "en" ? tr(document.title) : (window._title0 || document.title); walk(document.body); }

  window.setLang = function (l) {
    if (l !== "ja" && l !== "en") return;
    localStorage.setItem(KEY, l);
    if (l === lang) return;
    if (lang === "en") revert();
    lang = l; apply(); drawBtn();
    window.dispatchEvent(new Event("lang-changed"));
  };

  // alert / confirm / prompt も訳す
  for (const f of ["alert", "confirm", "prompt"]) { const o = window[f].bind(window); window[f] = (m, ...r) => o(lang === "en" && typeof m === "string" ? tr(m) : m, ...r); }

  // グラフの凡例・軸の文字 (canvas の中なので、描く前に訳す)
  function chartPlugin() {
    if (!window.Chart || window.Chart._i18n) return; window.Chart._i18n = 1;
    window.Chart.register({ id: "i18n", beforeUpdate(c) {
      if (lang !== "en") return; const d = c.data; if (!d) return;
      if (Array.isArray(d.labels)) d.labels = d.labels.map(x => typeof x === "string" ? tr(x) : x);
      (d.datasets || []).forEach(s => { if (typeof s.label === "string") s.label = tr(s.label) });
    } });
  }

  // ヘッダーの切り替えスイッチ (JA | EN。選んでいる側が青)
  function drawBtn() {
    let g = document.getElementById("langbtn");
    if (!g) {
      if (!document.getElementById("langcss")) {
        const c = document.createElement("style"); c.id = "langcss";
        c.textContent = "#langbtn{display:inline-flex;vertical-align:middle;margin-left:8px;border:2px solid var(--fg,#1d2433);border-radius:999px;overflow:hidden;background:var(--card,#fff);font-weight:700;font-size:12px;letter-spacing:.03em}"
          + "#langbtn button{all:unset;cursor:pointer;text-align:center;padding:5px 11px;min-width:30px;box-sizing:content-box;background:var(--unkbg,#eceff3);color:var(--mut,#6b7686);transition:background .18s,color .18s}"
          + "#langbtn button[aria-pressed=true]{background:#2b7fb8;color:#fff;box-shadow:inset 0 -2px 0 rgba(0,0,0,.14)}"
          + "#langbtn button:not([aria-pressed=true]):hover{color:var(--fg,#1d2433)}"
          + "#langbtn button:focus-visible{outline:2px solid #2b7fb8;outline-offset:2px}"
          + "@media (prefers-reduced-motion:reduce){#langbtn button{transition:none}}";
        document.head.appendChild(c);
      }
      g = document.createElement("span"); g.id = "langbtn"; g.setAttribute("role", "group"); g.setAttribute("aria-label", "Language / 言語"); g.setAttribute("data-no-i18n", "");
      for (const [v, t] of [["ja", "JA"], ["en", "EN"]]) {
        const b = document.createElement("button"); b.type = "button"; b.dataset.l = v; b.textContent = t;
        b.title = v === "ja" ? "日本語" : "English"; b.onclick = () => { if (lang !== v) window.setLang(v) };
        g.appendChild(b);
      }
      const st = document.getElementById("st"), top = document.querySelector(".top");
      if (st && st.parentNode) st.parentNode.insertBefore(g, st); else if (top) top.appendChild(g); else return;
    }
    g.querySelectorAll("button").forEach(b => b.setAttribute("aria-pressed", b.dataset.l === lang ? "true" : "false"));
  }

  // 辞書にまだ無い日本語 (開発用。画面に出ているものを返す): i18nMissing()
  window.i18nMissing = function () {
    const s = new Set(), w = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    let n; while ((n = w.nextNode())) { if (SKIP(n)) continue; const v = n.data.trim(); if (v && JA.test(v)) s.add(v) }
    document.querySelectorAll("[placeholder],[title],[aria-label]").forEach(e => { if (SKIP(e)) return; ATTRS.forEach(a => { const v = e.getAttribute(a); if (v && JA.test(v)) s.add(v) }) });
    return [...s];
  };

  function start() {
    window._title0 = document.title;
    chartPlugin(); drawBtn();
    new MutationObserver(ms => {
      if (lang !== "en") return;
      for (const m of ms) {
        if (m.type === "childList") m.addedNodes.forEach(walk);
        else if (m.type === "characterData") doText(m.target);
        else if (m.type === "attributes") doAttrs(m.target);
      }
    }).observe(document.body, { childList: true, subtree: true, characterData: true, attributes: true, attributeFilter: ATTRS });
    if (lang === "en") apply(); else document.documentElement.lang = "ja";
    // 設定ダイアログなど、あとから出る部品の、切り替えボタンの位置を直す
    setTimeout(drawBtn, 500);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start); else start();
})();
