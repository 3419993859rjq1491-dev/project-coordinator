// Inlined only in the MCP App resource. One connection and project per view.
const coordinatorBridge = (() => {
  const host = window.parent;
  const inflight = new Map();
  let sequence = 0, handshake, entryReady, project = '', picker, closed = false, messaging = false;
  let boundRoot = '', extendedMessage = false;
  const validId = id => typeof id === 'string' &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(id);
  const post = message => host.postMessage({jsonrpc: '2.0', ...message}, '*');

  function abortable(promise, signal) {
    if (!signal) return promise;
    if (signal.aborted) return Promise.reject(signal.reason);
    return new Promise((resolve, reject) => {
      const abort = () => reject(signal.reason);
      signal.addEventListener('abort', abort, {once: true});
      promise.then(resolve, reject).finally(() => signal.removeEventListener('abort', abort));
    });
  }

  async function request(method, params, timeout, signal) {
    signal?.throwIfAborted();
    if (closed) throw Error('面板已关闭，请重新打开。');
    const id = ++sequence;
    let timer;
    try {
      return await abortable(new Promise((resolve, reject) => {
        inflight.set(id, {resolve, reject});
        timer = setTimeout(() => reject(new DOMException('连接超时，请刷新后重试。', 'TimeoutError')), timeout);
        post({id, method, params});
      }), signal);
    } finally {
      clearTimeout(timer);
      inflight.delete(id);
    }
  }

  // Coordinates are local CSS pixels. Choose the largest clear vertical
  // interval without requesting more space or changing the host's layout.
  let occlusions = [];
  function fitHost() {
    if (closed) return;
    const height = window.innerHeight;
    let top = 0, best = 0, space = 0;
    for (const rect of occlusions) {
      if (rect.x >= window.innerWidth || rect.x + rect.width <= 0 ||
          rect.y >= height || rect.y + rect.height <= 0) continue;
      if (rect.y - top > space) {
        best = top;
        space = rect.y - top;
      }
      top = Math.max(top, rect.y + rect.height);
    }
    if (height - top > space) {
      best = top;
      space = height - top;
    }
    const style = document.documentElement.style;
    style.setProperty('--host-top', best + 'px');
    style.setProperty('--host-bottom', (space ? height - best - space : 0) + 'px');
  }
  window.addEventListener('resize', () => { if (occlusions.length) fitHost(); });

  function context(update) {
    const html = document.documentElement;
    if (['dark', 'light'].includes(update?.theme)) {
      html.dataset.theme = update.theme;
      html.style.colorScheme = update.theme;
    }
    if (typeof update?.displayMode === 'string') html.dataset.displayMode = update.displayMode;
    const rects = update?.['openai/occludingRects'];
    if (Array.isArray(rects)) {
      occlusions = rects.filter(r => r && [r.x, r.y, r.width, r.height].every(Number.isFinite)
        && r.width > 0 && r.height > 0).sort((a, b) => a.y - b.y);
      fitHost();
    }
  }

  function bind(id) {
    if (project || !validId(id)) return;
    project = id;
    if (picker) {
      picker.box.remove();
      picker.main.inert = false;
      picker.resolve();
      // The overview's first request may time out while the user is choosing.
      if (!picker.waiters && typeof refresh === 'function') void refresh();
      picker = undefined;
    }
  }

  window.addEventListener('message', event => {
    const msg = event.data;
    if (closed || event.source !== host || msg?.jsonrpc !== '2.0') return;
    if (!msg.method) {
      const pending = inflight.get(msg.id);
      if (!pending) return;
      if (msg.error) pending.reject(Error('宿主未能完成请求，请刷新后重试。'));
      else pending.resolve(msg.result);
    } else if (msg.method === 'ui/notifications/tool-result') {
      const id = msg.params?._meta?.root;
      if (!project && validId(id)) boundRoot = id;
      else if (boundRoot !== id) boundRoot = '';
      bind(id);
      entryReady?.();
    } else if (msg.method === 'ui/notifications/host-context-changed') {
      context(msg.params);
    } else if (msg.method === 'ui/resource-teardown') {
      closed = true;
      picker?.box.remove();
      picker?.resolve();
      for (const call of inflight.values()) call.reject(Error('面板已关闭。'));
      post({id: msg.id, result: {}});
    } else if (msg.id != null) {
      post({id: msg.id, error: {code: -32601, message: 'Method not found'}});
    }
  });

  async function connect() {
    const hello = await request('ui/initialize', {
      protocolVersion: '2026-01-26',
      appInfo: {name: 'project-coordinator', version: '1.0.0'},
      appCapabilities: {},
    }, 6500);
    context(hello?.hostContext);
    const capability = hello?.hostCapabilities?.message;
    messaging = !!capability && capability.text !== false;
    extendedMessage = !!hello?.hostCapabilities?.experimental?.['openai/message'];
    // Some hosts don't send an entrypoint result. Fall back to explicit choice.
    const entry = new Promise(resolve => { entryReady = resolve; });
    post({method: 'ui/notifications/initialized', params: {}});
    await Promise.race([entry, new Promise(resolve => setTimeout(resolve, 400))]);
    entryReady = undefined;
  }

  function ready() {
    handshake ??= connect().catch(error => {handshake = undefined; throw error;});
    return handshake;
  }

  // A manual project choice grants access to its records, but does not
  // establish which conversation would receive a host message.
  function canNotify(root) {
    return !closed && messaging && !!boundRoot && root === boundRoot && project === root;
  }

  async function notify(text, root) {
    if (typeof text !== 'string' || !text.trim()) throw Error('请先输入消息。');
    await ready();
    if (!canNotify(root)) throw Error('无法确认消息会发到当前主对话。');
    const params = {role: 'user', content: [{type: 'text', text}]};
    if (extendedMessage) params._meta = {'openai/message': {target: 'active', send: true}};
    const result = await request('ui/message', params, 30000);
    if (!result || result.isError || result.error || result.accepted === false || result.success === false) {
      throw Error('主对话未接收通知。');
    }
  }

  function projectPicker(choices) {
    const node = (tag, label, css) => {
      const el = document.createElement(tag);
      el.textContent = label;
      el.style.cssText = css;
      return el;
    };
    const box = node('div', '', 'position:fixed;inset:var(--host-top) 0 var(--host-bottom);z-index:9999;overflow:auto;padding:26px 18px;background:Canvas;color:CanvasText');
    box.setAttribute('role', 'dialog');
    box.setAttribute('aria-label', '选择本地项目');
    box.append(node('h2', '选择本地项目', 'font-size:17px;margin:0 0 8px'),
      node('p', '选择要查看的主对话。仅在当前标签中使用。', 'font-size:13px;opacity:.76;line-height:1.6;margin:0 0 20px'));
    for (const item of choices) {
      if (!validId(item?.id)) continue;
      const button = node('button', String(item.name || '未命名项目'),
        'display:block;width:100%;height:auto;padding:12px;text-align:left;border:1px solid color-mix(in srgb,CanvasText 18%,transparent);border-radius:10px;margin:0 0 8px;cursor:pointer;color:inherit;white-space:normal;overflow-wrap:anywhere');
      const stamp = item.modified ? new Date(item.modified * 1000).toLocaleString('zh-CN') + ' · ' : '';
      button.append(node('small', stamp + item.id.slice(-8), 'display:block;opacity:.7;margin-top:6px'));
      button.onclick = () => bind(item.id);
      box.append(button);
    }
    // Opening the sidebar must not take focus from the host's chat input.
    // Keep the underlying controls out of the tab order until a project is chosen.
    const main = document.querySelector('main');
    main.inert = true;
    const result = {box, main, waiters: 0};
    result.promise = new Promise(resolve => { result.resolve = resolve; });
    document.body.append(box);
    return result;
  }

  async function call(path, body, signal) {
    const args = {path};
    if (project) args.root = project;
    if (body !== undefined) args.body = body;
    const result = await request('tools/call', {
      name: body === undefined ? 'coordinator_read' : 'coordinator_update', arguments: args,
    }, 30000, signal);
    const panel = result?._meta?.panel ?? result?.structuredContent?.panel;
    if (!Number.isInteger(panel?.status) || panel.status < 200 || panel.status > 599 || !panel.body) {
      throw Error('未能读取面板数据，请刷新后重试。');
    }
    return panel;
  }

  async function fetchPanel(path, {method = 'GET', body, signal}) {
    signal?.throwIfAborted();
    if (typeof path !== 'string' || !/^[a-z]/i.test(path) || path.includes(':') ||
        !['POST', 'GET'].includes(method)) throw Error('无效的面板请求。');
    await abortable(ready(), signal);
    const unbound = !project;
    const data = method === 'POST' ? JSON.parse(body) : undefined;
    let panel = await call(path, data, signal);
    const choices = panel.body.chooseProject;
    if (unbound && panel.status === 409 && Array.isArray(choices) && method === 'GET') {
      if (!project) {
        if (!choices.some(item => validId(item?.id))) throw Error('还没有项目记录，请先在主对话创建项目。');
        const current = picker ??= projectPicker(choices);
        current.waiters++;
        try { await abortable(current.promise, signal); }
        finally { current.waiters--; }
      }
      panel = await call(path, data, signal);
    }
    return Response.json(panel.body, {status: panel.status});
  }
  return {fetchPanel, notify, canNotify};
})();

async function panelFetch(path, options = {}) {
  return coordinatorBridge.fetchPanel(path, options);
}

async function notifyCoordinator(text, root) {
  return coordinatorBridge.notify(text, root);
}
