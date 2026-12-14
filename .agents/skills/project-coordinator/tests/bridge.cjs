// Run with node --test tests/bridge.cjs. No browser or Codex process required.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');

const source = fs.readFileSync(path.join(__dirname, '../assets/bridge.js'), 'utf8');
const root = '11111111-1111-4111-8111-111111111111';
const other = '22222222-2222-4222-8222-222222222222';
const tick = () => new Promise(resolve => setImmediate(resolve));
const success = body => ({_meta: {panel: {status: 200, body}}});
const choose = {_meta: {panel: {status: 409, body: {
  chooseProject: [{id: root, name: '项目 A'}, {id: other, name: '项目 B'}],
}}}};

function element(tag) {
  return {
    tag, children: [], style: {}, dataset: {}, focus() {assert.fail('The picker must not move host focus')}, setAttribute() {},
    append(...items) { this.children.push(...items); },
    querySelector(tag) { return this.children.find(child => child.tag === tag); },
    remove() { this.removed = true; },
  };
}

function setup({entry = root, capable = true, failInit = false, extended = false} = {}) {
  const sent = [], timers = new Map();
  let message, refreshes = 0;
  const main = element('main');
  const document = {body: element('body'), documentElement: element('html'), createElement: element,
    querySelector: tag => tag === 'main' ? main : null};
  const send = (payload, source = parent) => message({source, data: {jsonrpc:'2.0', ...payload}});
  const parent = {postMessage(request) {
    sent.push(structuredClone(request));
    const {method, id} = request;
    if (method === 'ui/initialize') {
      if (failInit) {
        failInit = false;
        return send({id, error: {code: -1}});
      }
      send({id, result: {hostContext: {theme: 'dark'}, protocolVersion: '2026-01-26',
        hostCapabilities: capable ? {message: {text: {}},
          experimental: extended ? {'openai/message': {}} : {}} : {}}});
    } else if (method === 'ui/notifications/initialized') {
      send({method:'ui/notifications/tool-input', params: {arguments: {}}});
      send({method:'ui/notifications/tool-result', params: {_meta: {root: entry}}});
    }
  }};
  const scope = vm.createContext({
    document, Response, DOMException, refresh: () => refreshes++,
    window: {parent, addEventListener(name, cb) {if (name === 'message') message = cb;}},
    setTimeout(fn, ms) {timers.set(fn, ms); return fn;}, clearTimeout(fn) {timers.delete(fn);},
  });
  vm.runInContext(source, scope);
  return {
    sent, send, document, fetch: scope.panelFetch,
    notify: (text, target = root) => scope.notifyCoordinator(text, target),
    refreshed: () => refreshes,
    answer: result => send({id: sent.at(-1).id, result}),
    expire: () => {for (const [fn, ms] of timers) if (ms === 30000) fn();},
  };
}

test('one handshake, scoped requests, host context and out-of-order replies', async () => {
  const host = setup();
  const a = host.fetch('data');
  const b = host.fetch('chat/worker', {method: 'POST', body: JSON.stringify({text: 'hello'})});
  await tick();
  assert.deepEqual(host.sent.map(m => m.method),
    ['ui/initialize','ui/notifications/initialized','tools/call','tools/call']);
  const [, , get, post] = host.sent;
  assert.deepEqual(get.params, {name: 'coordinator_read', arguments: {root, path: 'data'}});
  assert.deepEqual(post.params, {name: 'coordinator_update',
    arguments: {root, path: 'chat/worker', body: {text: 'hello'}}});
  const html = host.document.documentElement;
  assert.equal(html.dataset.theme, 'dark');
  host.send({method: 'ui/notifications/host-context-changed', params: {theme: 'light'}});
  assert.equal(html.style.colorScheme, 'light');
  host.send({id: get.id, result: success({fake: true})}, {});
  host.send({id: post.id, result: {structuredContent: {panel: {status: 409, body: {error:'conflict'}}}}});
  host.send({id: get.id, result: success({ready: true})});
  assert.equal((await a).ok, true);
  assert.deepEqual(await (await a).json(), {ready: true});
  assert.equal((await b).ok, false);
  assert.equal((await b).status, 409);
});

test('unbound panels wait for a deliberate choice and keep it within this instance', async () => {
  const host = setup({entry: ''});
  const request = host.fetch('data');
  await tick();
  assert.deepEqual(host.sent.at(-1).params.arguments, {path: 'data'});
  host.answer(choose);
  await tick();
  const dialog = host.document.body.children[0];
  assert.equal(host.document.querySelector('main').inert,true);
  const buttons = dialog.children.filter(el => el.tag === 'button');
  assert.equal(buttons.length, 2);
  buttons[1].onclick();
  await tick();
  assert.equal(dialog.removed, true);
  assert.equal(host.document.querySelector('main').inert,false);
  assert.equal(host.sent.at(-1).params.arguments.root, other);
  host.answer(success({ready: true}));
  assert.ok((await request).ok);
  await assert.rejects(host.notify('不能从手选项目通知', other));
  assert.equal(host.sent.some(m => m.method === 'ui/message'), false);
  host.send({method: 'ui/notifications/tool-result', params: {_meta: {root}}});
  const next = host.fetch('record', {method: 'POST', body: '{}'});
  await tick();
  assert.equal(host.sent.at(-1).params.arguments.root, other);
  host.answer(success({updated: true}));
  assert.ok((await next).ok);
});

test('choice after request expiry refreshes the overview', async () => {
  const host = setup({entry: ''});
  const controller = new AbortController();
  const pending = host.fetch('data', {signal: controller.signal});
  await tick();
  host.answer(choose);
  await tick();
  controller.abort();
  await assert.rejects(pending, {name: 'AbortError'});
  host.document.body.children[0].querySelector('button').onclick();
  assert.equal(host.refreshed(), 1);
});

test('recover after init failure, timeout, abort, and late reply', async () => {
  const host = setup({failInit: true});
  await assert.rejects(host.fetch('data'));
  const slow = host.fetch('data');
  await tick();
  host.expire();
  await assert.rejects(slow, {name: 'TimeoutError'});
  const controller = new AbortController();
  const pending = host.fetch('data', {signal: controller.signal});
  await tick();
  const lateId = host.sent.at(-1).id;
  controller.abort();
  await assert.rejects(pending, {name:'AbortError'});
  const retry = host.fetch('data');
  await tick();
  host.send({id: lateId, result: success({late:true})});
  host.answer(success({ok:true}));
  assert.deepEqual(await (await retry).json(), {ok:true});
  await assert.rejects(host.fetch('https://example.org'));
});

test('notify only on explicit call with message capability, accept no silent denial', async () => {
  const disabled = setup({capable: false});
  await assert.rejects(disabled.notify('提醒'));
  assert.equal(disabled.sent.some(m => m.method === 'ui/message'), false);
  const host = setup();
  const sent = host.notify('请接收');
  await tick();
  assert.equal(host.sent.at(-1).method, 'ui/message');
  assert.deepEqual(host.sent.at(-1).params, {role:'user', content:[{type:'text', text:'请接收'}]});
  host.answer({});
  await sent;
  const denied = host.notify('有新任务');
  await tick();
  host.send({id: host.sent.at(-1).id, error: {code:-32000, message:'denied'}});
  await assert.rejects(denied);
  const failed = host.notify('交接');
  await tick();
  host.answer({isError:true});
  await assert.rejects(failed);
});

test('extended messages explicitly send to the active conversation', async () => {
  const host = setup({extended:true});
  const sent = host.notify('空闲测试');
  await tick();
  assert.deepEqual(host.sent.at(-1).params._meta, {'openai/message':{target:'active',send:true}});
  host.answer({});
  await sent;
});

test('a different or missing host binding cannot receive queued notifications', async () => {
  const host = setup();
  await assert.rejects(host.notify('错误项目', other));
  host.send({method:'ui/notifications/tool-result', params:{_meta:{root:other}}});
  await assert.rejects(host.notify('已切换项目'));
  await assert.rejects(host.notify('旧面板', other));
  assert.equal(host.sent.some(m => m.method === 'ui/message'), false);
});
