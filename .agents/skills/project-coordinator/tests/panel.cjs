// Use Edge by default or COORDINATOR_BROWSER=chromium for Playwright's bundled browser.
// Uses the real panel with a disposable directory, no live threads or questions.
const {chromium}=require('playwright');
const {spawn}=require('node:child_process');
const {once}=require('node:events');
const {createInterface}=require('node:readline');
const assert=require('node:assert/strict');
const fixture=`
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import json, sys, time, uuid
from unittest.mock import Mock
sys.path.insert(0, str(Path('../scripts').resolve()))
import overview, records, inbox, subprocess, workspaces
subprocess.Popen = Mock(side_effect=AssertionError("Test must never start Codex"))
root, prev, one, two, active, live_turn = [str(uuid.uuid4()) for _ in range(6)]
samples = {str(uuid.uuid4()):status for status in ['ready', 'missing', 'mismatch', 'unknown']}
def git_data(status):
    repo = 'ReportStudio' if status=='dirty' else 'Sample'
    n = 0 if status=='ready' else None
    return dict(repo='D:/项目/'+repo, path='D:/很长的工作树目录/测试 123/'+repo,
        branch='codex/long-ui-feature-name-with-multiple-words' if status=='dirty' else 'codex/'+status,
        base='abcd1234'*5, status=status, checked=1700000000,
        changed=3 if status=='dirty' else n, ahead=2 if status=='dirty' else n,
        behind=0 if status=='dirty' else n)
workspaces.checked_views = lambda project: ({one:git_data('dirty'),
    **{key:git_data(status) for key,status in samples.items()}} if project==root else {})
def threads(project):
    rows = [dict(id=one if project==root else two, parent=project, path='/test',
                 status='done', updated=22, canReply=True, lastTurnId=project,
                 title='当前任务' if project==root else '历史任务', messages=[])]
    if project == root:
        rows.extend(dict(id=key, parent=project, path='/'+status, status='done',
                         updated=20, canReply=True, lastTurnId=project, title=status+'示例',
                         messages=[]) for key,status in samples.items())
        rows.append(dict(id=active, parent=project, path='/active', status='running',
                         updated=23, canReply=False, lastTurnId=live_turn,
                         title='执行中任务', messages=[]))
    return rows
def history(project, task, cursor):
    if task == active:
        return dict(id=task, messages=[dict(id='live', role='agent', text='进度消息')], nextCursor=None)
    return dict(id=task,messages=[dict(id=cursor or 'last',role='agent',
        text='历史回复' if project==prev else '最早回复' if cursor else '最新回复')],
        nextCursor=None if cursor or project==prev else 'earlier')
class FakeChat:
    def __init__(self):
        self.messages = []
        self.last = time.monotonic()
        self.busy = False
        self.turn = None
    def submit(self, project, source, turn, text, request_id):
        assert (project, source, turn) == (root, active, live_turn)
        assert not self.busy
        self.turn, self.busy = turn, True
        self.messages.append(dict(role='user', text=text))
    def view(self):
        # Return one busy snapshot, then deliver the answer on the next poll.
        result = dict(messages=list(self.messages), busy=self.busy, turnId=self.turn,
                      mode='live' if self.turn else None, error='')
        if self.busy:
            count = len(self.messages) // 2 + 1
            self.messages.append(dict(role='assistant', text=f'模拟回答{count}'))
            self.busy = False
        return result
    def close(self):
        pass
overview.read_threads, overview.read_conversation, overview.Chat = threads, history, FakeChat
with TemporaryDirectory() as tmp:
    # inbox.sqlite3 and project JSON must share this disposable root.
    records.DIRECTORY=Path(tmp).resolve()
    assert inbox._path().parent == Path(tmp).resolve()
    for project,title in [(root,'当前'),(prev,'历史')]:
        records.record_path(project).write_text(json.dumps(dict(
            focus=title+'目标',notes=['当前约定' if project==root else '旧约定'],
            threads={one:dict(owner='测试员')} if project==root else {})),encoding='utf-8')
    state=Path(tmp)/'fixture.state'
    Thread(target=overview.serve,args=(root,state),daemon=True).start()
    for _ in range(100):
        url=overview.running_url(state)
        if url: break
        time.sleep(.05)
    assert url
    print(url)
    sys.stdin.read()
`;
async function checkDispatch(page,url){
  const snapshot=await (await page.request.get(new URL('data',url).href)).json();
  assert.deepEqual(await (await page.request.get(new URL('changes',url).href)).json(),
    {root:snapshot.root,changeToken:snapshot.changeToken});
  // Control only dispatch timing. Task history, Q&A and historical views use the fixture.
  await page.clock.install({time:10000});
  await page.clock.pauseAt(11000);
  await page.addInitScript(snapshot=>{
    const original=window.fetch.bind(window);
    window.source=snapshot;
    window.arrival=snapshot.threads.pop();
    window.reads={data:0,changes:0};
    window.fetch=async(path,options)=>{
      if(window.stuck&&(path.startsWith('thread/')||path.startsWith('chat/'))){
        window.stuck.push(path.split('/')[0]);
        return new Promise((_,reject)=>options.signal.addEventListener('abort',()=>reject(options.signal.reason)));
      }
      if(path==='changes'){
        window.reads.changes++;
        if(window.hold)await new Promise(resolve=>{window.release=resolve});
        return Response.json({root:window.otherRoot||snapshot.root,changeToken:snapshot.changeToken});
      }
      if(path==='data'||path==='data?project='+snapshot.root){
        window.reads.data++;
        return Response.json(snapshot);
      }
      return original(path,options);
    };
  },snapshot);
  const advance=async(ms,data,changes)=>{
    await page.clock.runFor(ms);
    assert.deepEqual(await page.evaluate(()=>window.reads),{data,changes});
  };
  const visible=show=>page.evaluate(show=>{
    Object.defineProperty(document,'hidden',{value:!show,configurable:true});
    document.dispatchEvent(new Event('visibilitychange'));
  },show);
  await page.goto(url);
  const search=page.locator('#taskSearch'),draft=page.locator('#draft');
  await search.fill('测试员');
  await advance(2000,1,1);
  await page.evaluate(()=>{window.source.changeToken='progress'});
  await advance(2000,2,2);
  assert.ok(await search.evaluate(el=>el===document.activeElement&&el.value==='测试员'));
  await page.locator('.task').click();
  await draft.fill('保留草稿');
  await page.evaluate(()=>{
    window.source.threads.push(window.arrival);
    window.source.changeToken='dispatch';
  });
  await advance(2000,3,3);
  assert.equal(await page.textContent('#title'),'当前任务');
  assert.ok(await draft.evaluate(el=>el===document.activeElement&&el.value==='保留草稿'));
  assert.equal(await page.textContent('#switchLabel'),'新任务 1');
  assert.match(await page.locator('#threadPicker option').last().textContent(),/^新增 .*执行中任务/);
  await page.selectOption('#threadPicker',snapshot.threads.at(-1).id);
  assert.equal(await page.textContent('#switchLabel'),'切换任务');
  await page.click('#tasks');
  assert.equal(await search.inputValue(),'测试员');
  await page.evaluate(()=>{window.otherRoot='wrong';window.source.changeToken='late'});
  await advance(6000,3,4); // Invalid root backs off without a full sync.
  await visible(false);
  await advance(15000,3,4);
  await page.evaluate(()=>{window.otherRoot='';window.hold=true});
  await visible(true);
  await advance(2000,4,5);
  await page.selectOption('#project',{index:1});
  await page.getByText('历史任务',{exact:true}).first().waitFor();
  await page.evaluate(()=>{window.source.changeToken='stale';window.release()});
  await advance(4000,4,5);
  assert.equal(await page.inputValue('#project'),snapshot.projects[0].id);
  await page.evaluate(()=>{delete window.source.changeToken});
  await page.selectOption('#project',{index:0});
  // An older service without tokens still refreshes at 12, 5 and 45 seconds.
  await page.evaluate(()=>{window.source.probe={state:'pending'}});
  await advance(12000,6,5);
  await page.evaluate(()=>{window.source.probe=null;window.source.threads.pop()});
  await advance(5000,7,5);
  await advance(44999,7,5);
  await advance(1,8,5);

  // A data refresh must not restart pending detail reads before their own
  // deadlines. Use the test clock for these two native AbortSignal timers.
  await page.evaluate(()=>{
    const timeout=AbortSignal.timeout;
    AbortSignal.timeout=ms=>{
      if(ms!==9000&&ms!==19000)return timeout(ms);
      const req=new AbortController();
      setTimeout(()=>req.abort(new DOMException('Timed out','TimeoutError')),ms);
      return req.signal;
    };
    window.source.probe={state:'pending'};
    window.stuck=[];
  });
  await page.click('#refresh');
  await page.locator('.task').filter({hasText:'当前任务'}).click();
  await advance(5000,10,5);
  assert.deepEqual(await page.evaluate(()=>window.stuck),['thread','chat']);
  await page.clock.runFor(4000);
  assert.match(await page.textContent('#warning'),/分支同步失败/);
  await page.clock.runFor(10000);
  assert.match(await page.textContent('#entries'),/未能同步完整对话/);
  await page.getByRole('button',{name:/^总览/}).click({timeout:2500});
  assert.ok(await search.isVisible());
}
async function run(){
  const proc=spawn('python',['-B','-X','utf8','-u','-c',fixture],
    {cwd:__dirname,windowsHide:true,stdio:['pipe','pipe','inherit']});
  let browser;
  try{
    const lines=createInterface({input:proc.stdout});
    const [url]=await Promise.race([once(lines,'line'),once(lines,'close')]);
    assert.ok(url,'Python fixture closed before serving the panel');
    const channel=process.env.COORDINATOR_BROWSER==='chromium'?undefined:'msedge';
    browser=await chromium.launch({channel,headless:true});
    const page=await browser.newPage({viewport:{width:345,height:750}});
    // Exercise clipboard success and fallback without changing the user's clipboard.
    await page.addInitScript(()=>Object.defineProperty(navigator,'clipboard',{value:{
      writeText:async value=>{if(window.denyCopy)throw Error('denied');window.copied=value}
    }}));
    page.setDefaultTimeout(6000);
    const errors=[];
    page.on('pageerror',err=>errors.push(err.message));
    const wait=text=>page.getByText(text,{exact:true}).first().waitFor();
    const click=text=>page.getByRole('button',{name:text,exact:true}).click();
    const task=name=>page.locator('.task').filter({hasText:name}).click();
    const switchTask=async name=>{
      const target=await page.locator('#threadPicker option',{hasText:name}).getAttribute('value');
      await page.selectOption('#threadPicker',target);
      assert.equal(await page.locator('#title').textContent(),name);
    };
    const posts=[];
    page.on('request',request=>{if(request.method()==='POST')posts.push(request.url())});
    const checkSize=async()=>assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
    await page.goto(url);
    await wait('当前任务');
    assert.equal(await page.locator('#threadPicker option:enabled').count(),6);
    assert.ok(await page.locator('#original').isHidden());
    await page.locator('#more summary').click();
    assert.deepEqual(await page.locator('#morePanel kbd').allTextContents(),['Ctrl+Alt+B','Ctrl+Shift+B']);
    assert.ok(await page.locator('#original').isHidden());
    await page.keyboard.press('Escape');
    assert.ok(await page.locator('#morePanel').isHidden());
    const gitInfo=page.getByRole('dialog',{name:'Git 快照'});
    for(const [status,label] of Object.entries({ready:'无改动',missing:'工作树缺失',mismatch:'记录不符',unknown:'状态未知'})){
      const row=page.locator('.task',{hasText:status+'示例'});
      assert.equal(await row.locator('.git-state').textContent(),label);
      await row.click();
      await click('查看 Git 快照');
      assert.equal(await gitInfo.locator('.git-state').textContent(),label);
      await wait(status==='ready'?'未提交改动 0 个文件':'未提交改动 未知');
      await click('关闭');
      await page.click('#tasks');
    }
    for(const query of ['LONG-UI-feature','reportstudio']){
      await page.fill('#taskSearch',query);
      assert.equal(await page.locator('.task').count(),1);
      assert.equal(await page.locator('.task .git-state').textContent(),'有改动');
    }
    await page.fill('#taskSearch','测试员');
    assert.equal(await page.locator('.task').count(),1);
    await page.locator('.task').click();
    await wait('最新回复');
    assert.equal(await page.locator('.author svg').first().getAttribute('aria-hidden'),'true');
    await click('查看 Git 快照');
    await wait('未提交改动 3 个文件');
    await wait('领先 2 个提交 · 落后 0 个提交');
    assert.match(await gitInfo.textContent(),/核对于 .*2023/);
    await wait('快照不会实时更新。');
    await wait('D:/项目/ReportStudio');
    await wait('abcd1234'.repeat(5));
    await click('复制分支');
    assert.equal(await page.evaluate(()=>window.copied),'codex/long-ui-feature-name-with-multiple-words');
    await click('复制工作树路径');
    assert.equal(await page.evaluate(()=>window.copied),'D:/很长的工作树目录/测试 123/ReportStudio');
    await page.evaluate(()=>window.denyCopy=true);
    await click('复制基线提交');
    assert.equal(await page.evaluate(()=>getSelection().toString()),'abcd1234'.repeat(5));
    await click('关闭');
    assert.ok(await page.locator('#original').isHidden());
    await page.locator('#more summary').click();
    assert.ok(await page.locator('#original').isVisible());
    assert.equal(await page.locator('a[href^="codex://threads/"]').count(),0);
    await page.evaluate(()=>window.denyCopy=false);
    const address=page.url();
    await page.locator('#original').click();
    assert.equal(await page.evaluate(()=>window.copied),'codex://threads/'+await page.locator('#threadPicker').inputValue());
    assert.equal(page.url(),address);
    await page.keyboard.press('Escape');
    assert.ok(await page.locator('#original').isHidden());
    await click('查看更早的回复');
    await wait('最早回复');
    await checkSize();
    await page.fill('#draft','草稿仅属于当前任务');
    await click('标记已验收');
    await wait('重新打开');
    await click('重新打开');
    await wait('待你查看');
    await page.click('#tasks');
    await page.fill('#taskSearch','');
    await task('执行中任务');
    await wait('进度消息');
    assert.equal(await page.locator('#threadTools .git-line').count(),0);
    await page.click('#askMode');
    const draft=page.locator('#draft');
    const submit=async()=>{
      await page.locator('#send:enabled').waitFor();
      await draft.press('Enter');
    };
    assert.equal(await draft.inputValue(),'');
    const beforeAsk=posts.length;
    await draft.fill('进度如何');
    await draft.press('Shift+Enter');
    assert.equal(await draft.inputValue(),'进度如何\n');
    assert.equal(posts.length,beforeAsk);
    await draft.pressSequentially('OK');
    await submit();
    await wait('模拟回答1');
    assert.equal(await draft.inputValue(),'');
    await draft.fill('还有什么');
    await submit();
    await wait('模拟回答2');
    await wait('模拟回答1');
    assert.equal(posts.length,beforeAsk+2);
    await draft.fill('这条追问不交给总管');
    await page.click('#requestMode');
    assert.equal(await draft.inputValue(),'');
    await draft.fill('请增加空列表校验');
    await page.click('#askMode');
    assert.equal(await draft.inputValue(),'这条追问不交给总管');
    await page.click('#requestMode');
    assert.equal(await draft.inputValue(),'请增加空列表校验');
    await submit();
    await wait('待接收');
    await wait('请增加空列表校验');
    assert.equal(await draft.inputValue(),'');
    await checkSize();
    await click('撤回');
    await wait('已撤回');
    assert.equal(await page.getByRole('button',{name:'撤回',exact:true}).count(),0);
    await page.click('#askMode');
    assert.equal(await draft.inputValue(),'这条追问不交给总管');
    await wait('模拟回答2');
    await page.click('#requestMode');
    await draft.fill('单独保留的追加要求');
    await switchTask('当前任务');
    assert.equal(await draft.inputValue(),'草稿仅属于当前任务');
    assert.equal(await page.getByText('模拟回答1').count(),0);
    await switchTask('执行中任务');
    assert.equal(await draft.inputValue(),'单独保留的追加要求');
    assert.equal(await page.locator('#requestMode').getAttribute('aria-pressed'),'true');
    await page.click('#askMode');
    assert.equal(await draft.inputValue(),'这条追问不交给总管');
    await wait('模拟回答2');
    await wait('已撤回');
    await draft.fill('任务切换时继续回答');
    await submit();
    await page.locator('#signal.busy').waitFor();
    await switchTask('当前任务');
    await page.locator('#signal:not(.busy)').waitFor();
    assert.ok(await page.locator('#threadPicker option',{hasText:'有更新 · 执行中任务'}).count());
    await switchTask('执行中任务');
    await wait('模拟回答3');
    assert.ok(await page.locator('#signal').isHidden());
    await page.click('#tasks');
    await page.selectOption('#project',{index:1});
    await wait('历史任务');
    assert.equal(await page.locator('#threadPicker option:enabled').count(),1);
    assert.equal(await page.inputValue('#taskSearch'),'');
    await page.locator('.task').click();
    await wait('历史回复');
    assert.ok(await page.locator('footer').isHidden());
    for(const id of ['askMode','requestMode','draft','send'])assert.ok(await page.locator('#'+id).isHidden());
    await page.click('#tasks');
    await click('接续到当前项目');
    await wait('确认接续');
    await checkSize();
    await click('确认接续');
    await wait('编辑项目资料');
    await wait('旧约定');
    await wait('当前约定');
    await click('编辑项目资料');
    await page.getByLabel('待办建议',{exact:false}).fill('新建议');
    await click('保存');
    await wait('新建议');
    await click('查看上次记录');
    await click('接续到当前项目');
    await wait('确认接续');
    assert.equal(await page.getByLabel('目标',{exact:true}).inputValue(),'当前目标\n历史目标');
    await click('取消');
    await page.selectOption('#project',{index:0});
    await wait('编辑项目资料');
    await page.click('#tasks');
    await task('当前任务');
    assert.equal(await page.inputValue('#draft'),'草稿仅属于当前任务');
    await page.emulateMedia({colorScheme:'dark'});
    for(const width of [220,285,320,445,700]){
      await page.setViewportSize({width,height:610});
      await checkSize();
      assert.ok(await page.locator('#threadPicker').isVisible());
      await click('查看 Git 快照');
      assert.ok(await gitInfo.evaluate(el=>el.scrollWidth<=el.clientWidth));
      await click('关闭');
    }
    await page.setViewportSize({width:285,height:610});
    await page.click('#tasks');
    await checkSize();
    await task('执行中任务');
    await page.reload();
    await wait('已撤回');
    await wait('模拟回答2');
    await checkSize();
    const postCount=posts.length;
    await checkDispatch(page,url);
    assert.equal(posts.length,postCount);
    assert.deepEqual(errors,[]);
    console.log('PASS: Git snapshots, copy, search, paging, review, reopen, live Q&A, newline, inbox, withdraw, history, context, restore, drafts, quick switch, unread status, layout, dispatch polling');
  }finally{
    if(browser)await browser.close();
    proc.stdin.end();
  }
}
run().catch(err=>{console.error(err);process.exitCode=1});
