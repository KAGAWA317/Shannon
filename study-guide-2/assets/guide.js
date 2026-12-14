/* Shannon Study Guide 2 — 离线交互脚本
 *
 * 职责只有四件：
 *   1. 把页面上的 data-path / data-line 解析成 zed:// 链接（只在 file: 下、且能确定仓库根时）。
 *   2. 复制 path:line 到剪贴板（复制失败时如实提示，不显示假的「已复制」）。
 *   3. 主题切换（跟随系统 / 强制明 / 强制暗），记忆在 localStorage。
 *   4. 键盘上下站导航。
 *
 * 不依赖任何网络资源。脚本不运行时，页面上的 path:line 文本仍然可读、可手选。
 */
(function () {
  'use strict';

  var docEl = document.documentElement;

  /* ------------------------------------------------------------------ *
   * 一、仓库根解析
   * ------------------------------------------------------------------ */

  // 构建时写入：从当前页面目录到仓库根的相对路径，例如 "../../"。
  function repoRootRel() {
    return docEl.getAttribute('data-repo-root') || './';
  }

  // 返回 Windows 风格的仓库绝对路径（正斜杠），例如 "D:/F/ZedProjects/Shannon"。
  // 无法可靠确定时返回 null —— 此时不生成任何 zed:// 链接。
  function repoRootAbs() {
    if (location.protocol !== 'file:') return null;
    var url;
    try {
      url = new URL(repoRootRel(), location.href);
    } catch (e) {
      return null;
    }
    if (url.protocol !== 'file:') return null;

    var p;
    try {
      p = decodeURIComponent(url.pathname);
    } catch (e) {
      return null; // 非法百分号编码，宁可不生成也不猜
    }

    // file:///D:/a/b  ->  pathname "/D:/a/b"  ->  "D:/a/b"
    if (/^\/[A-Za-z]:\//.test(p)) {
      p = p.slice(1);
    } else if (/^\/[A-Za-z]:$/.test(p)) {
      p = p.slice(1) + '/';
    } else {
      // 非 Windows 盘符形态（POSIX），保留绝对路径语义
      if (p.charAt(0) !== '/') return null;
    }

    // 去掉尾部斜杠（根目录 "/" 除外）
    p = p.replace(/\/+$/, '');
    if (!p) return null;
    return p;
  }

  /* ------------------------------------------------------------------ *
   * 二、zed:// 链接构造
   * ------------------------------------------------------------------ */

  // 分段编码：保留盘符冒号与路径分隔符语义，逐段处理空格、中文、#、%、& 等。
  function encodeZedPath(absPath) {
    var parts = absPath.split('/');
    var out = [];
    for (var i = 0; i < parts.length; i++) {
      var seg = parts[i];
      if (seg === '') { out.push(''); continue; }
      var enc = encodeURIComponent(seg);
      // encodeURIComponent 会把 "D:" 编码成 "D%3A"；盘符冒号必须保持字面。
      if (i === 0 && /^[A-Za-z]%3A$/.test(enc)) {
        enc = seg.charAt(0) + ':';
      }
      out.push(enc);
    }
    return out.join('/');
  }

  function buildZedUrl(absRepoRoot, relPath, line, col) {
    if (!absRepoRoot) return null;
    if (!relPath) return null;
    // 只允许仓库内相对路径；拒绝绝对路径、盘符注入和路径穿越。
    if (/^[A-Za-z]:/.test(relPath)) return null;
    if (relPath.charAt(0) === '/') return null;
    var norm = relPath.replace(/\\/g, '/');
    var depth = 0;
    var segs = norm.split('/');
    for (var i = 0; i < segs.length; i++) {
      if (segs[i] === '..') { depth--; if (depth < 0) return null; }
      else if (segs[i] !== '.' && segs[i] !== '') { depth++; }
    }
    var abs = absRepoRoot + '/' + norm;
    var ln = parseInt(line, 10);
    if (!isFinite(ln) || ln < 1) return null;
    var c = parseInt(col, 10);
    if (!isFinite(c) || c < 1) c = 1;
    return 'zed://file/' + encodeZedPath(abs) + ':' + ln + ':' + c;
  }

  /* ------------------------------------------------------------------ *
   * 三、按钮接线
   * ------------------------------------------------------------------ */

  var rootAbs = repoRootAbs();

  function eachJumpButton(fn) {
    var nodes = document.querySelectorAll('a[data-path][data-line]');
    for (var i = 0; i < nodes.length; i++) fn(nodes[i]);
  }

  function wireJumps() {
    eachJumpButton(function (a) {
      var rel = a.getAttribute('data-path');
      var line = a.getAttribute('data-line');
      var col = a.getAttribute('data-col') || '1';
      var url = buildZedUrl(rootAbs, rel, line, col);

      if (url) {
        a.setAttribute('href', url);
        a.setAttribute('data-zed-url', url);
        a.removeAttribute('aria-disabled');
      } else {
        // 无法确定本地根：不生成假链接，保留手选文本。
        a.setAttribute('href', '#');
        a.setAttribute('aria-disabled', 'true');
        a.setAttribute('data-zed-unavailable', '1');
      }

      a.addEventListener('click', function (ev) {
        if (a.getAttribute('data-zed-unavailable') === '1') {
          ev.preventDefault();
          showToast('这个页面不是从本地磁盘打开，或无法确定仓库位置。请手动复制下面的 path:line 在 Zed 里定位。');
          return;
        }
        // 交给浏览器交给系统协议处理器；不阻止默认行为。
      });
    });
  }

  /* ------------------------------------------------------------------ *
   * 四、复制
   * ------------------------------------------------------------------ */

  function copyText(text, onOk, onFail) {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(onOk, function () { legacyCopy(text, onOk, onFail); });
      return;
    }
    legacyCopy(text, onOk, onFail);
  }

  function legacyCopy(text, onOk, onFail) {
    var ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.top = '-1000px';
    document.body.appendChild(ta);
    ta.select();
    var ok = false;
    try { ok = document.execCommand('copy'); } catch (e) { ok = false; }
    document.body.removeChild(ta);
    if (ok) onOk(); else onFail();
  }

  function wireCopy() {
    var nodes = document.querySelectorAll('[data-copy]');
    for (var i = 0; i < nodes.length; i++) {
      (function (el) {
        el.addEventListener('click', function (ev) {
          ev.preventDefault();
          var text = el.getAttribute('data-copy');
          copyText(text, function () {
            el.classList.add('copied');
            setTimeout(function () { el.classList.remove('copied'); }, 1400);
          }, function () {
            showToast('浏览器不允许自动复制。请手动选中这段文字：' + text);
          });
        });
      })(nodes[i]);
    }
  }

  /* ------------------------------------------------------------------ *
   * 五、轻提示
   * ------------------------------------------------------------------ */

  var toastEl = null, toastTimer = null;
  function showToast(msg) {
    if (!toastEl) {
      toastEl = document.createElement('div');
      toastEl.setAttribute('role', 'status');
      toastEl.style.cssText =
        'position:fixed;left:50%;bottom:1.2rem;transform:translateX(-50%);' +
        'max-width:min(38rem,90vw);padding:.6rem .9rem;border-radius:8px;' +
        'background:var(--bg-sink);color:var(--fg);border:1px solid var(--line-strong);' +
        'font-size:.84rem;line-height:1.6;z-index:200;box-shadow:0 4px 18px rgba(0,0,0,.18);';
      document.body.appendChild(toastEl);
    }
    toastEl.textContent = msg;
    toastEl.style.display = 'block';
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(function () { toastEl.style.display = 'none'; }, 5200);
  }

  /* ------------------------------------------------------------------ *
   * 六、主题
   * ------------------------------------------------------------------ */

  var THEME_KEY = 'sg2-theme';
  function applyTheme(mode) {
    if (mode === 'light' || mode === 'dark') {
      docEl.setAttribute('data-theme', mode);
    } else {
      docEl.removeAttribute('data-theme');
    }
    var btn = document.querySelector('[data-theme-toggle]');
    if (btn) {
      var label = mode === 'light' ? '浅色' : mode === 'dark' ? '深色' : '跟随系统';
      btn.textContent = '主题：' + label;
      btn.setAttribute('data-mode', mode || 'auto');
    }
  }

  function initTheme() {
    var saved = null;
    try { saved = localStorage.getItem(THEME_KEY); } catch (e) { saved = null; }
    applyTheme(saved || 'auto');

    var btn = document.querySelector('[data-theme-toggle]');
    if (!btn) return;
    btn.addEventListener('click', function () {
      var cur = btn.getAttribute('data-mode') || 'auto';
      var next = cur === 'auto' ? 'light' : cur === 'light' ? 'dark' : 'auto';
      try {
        if (next === 'auto') localStorage.removeItem(THEME_KEY);
        else localStorage.setItem(THEME_KEY, next);
      } catch (e) { /* 隐私模式下忽略 */ }
      applyTheme(next);
    });
  }

  /* ------------------------------------------------------------------ *
   * 七、键盘导航
   * ------------------------------------------------------------------ */

  function initKeyboard() {
    document.addEventListener('keydown', function (ev) {
      if (ev.altKey && (ev.key === 'ArrowLeft' || ev.key === 'ArrowRight')) {
        var sel = ev.key === 'ArrowLeft' ? 'a[rel="prev"]' : 'a[rel="next"]';
        var link = document.querySelector('.stepnav ' + sel) || document.querySelector(sel);
        if (link && link.getAttribute('href') && link.getAttribute('href') !== '#') {
          ev.preventDefault();
          location.href = link.getAttribute('href');
        }
      }
    });
  }

  /* ------------------------------------------------------------------ *
   * 八、启动
   * ------------------------------------------------------------------ */

  function boot() {
    wireJumps();
    wireCopy();
    initTheme();
    initKeyboard();
    // 供外部检查器读取：本次页面实际解析出的仓库根
    docEl.setAttribute('data-resolved-repo-root', rootAbs || '');
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', boot);
  } else {
    boot();
  }

  // 暴露少量内部函数，便于浏览器端检查器核对，不影响正常使用。
  window.SG2 = {
    repoRootAbs: repoRootAbs,
    buildZedUrl: buildZedUrl,
    encodeZedPath: encodeZedPath
  };
})();
