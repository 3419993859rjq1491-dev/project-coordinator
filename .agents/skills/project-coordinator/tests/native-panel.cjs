// Default and --unbound use disposable fixtures. --live checks this thread's
// registered worktrees and receipts through the real sidebar, read-only.
const {chromium}=require('playwright');
const {spawn,execFileSync}=require('node:child_process');
const {randomUUID}=require('node:crypto');
const {createInterface}=require('node:readline');
const {once}=require('node:events');
const assert=require('node:assert/strict');

const live=process.argv.includes('--live');
const unbound=process.argv.includes('--unbound');
const root=live?process.env.CODEX_THREAD_ID:randomUUID();
if(live)assert.ok(root&&!unbound,'--live requires CODEX_THREAD_ID and cannot use --unbound');
const first=randomUUID(),second=randomUUID(),missing=randomUUID();
const past=randomUUID(),claimed=randomUUID(),paused=randomUUID();
const workspace={
  repo:'X:/测试/示例仓库',branch:'codex/feature-0123456789-abcdefghijklmnopqrstuvwxyz',
  path:'X:/临时工作树/独立工作/示例仓库',base:'0123456789abcdef0123456789abcdef01234567',
  status:'dirty',changed:3,ahead:2,behind:0,checked:1760000000
};
const views={
  [first]:workspace,
  [missing]:{...workspace,branch:'codex/old',path:'X:/已清理/示例仓库',status:'missing',
             changed:null,ahead:null,behind:null}
};
const fixture=`
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock
import json, subprocess, sys, uuid
sys.path.insert(0, str(Path('../scripts').resolve()))
import overview, records, chat, workspaces, team, inbox
subprocess.Popen = Mock(side_effect=AssertionError("Never start Codex or Git in a panel test"))
root = '${root}'
tasks = {'${first}':'首项', '${second}':'次项', '${missing}':'旧工作树', '${paused}':'暂停中的任务'}
turns = {key:str(uuid.uuid4()) for key in tasks}
def views(project):
    if project == '${past}': return {}
    assert project == root
    return json.loads(r'${JSON.stringify(views)}')
workspaces.views = views
workspaces.entries = lambda project: [dict(info,child=tid) for tid,info in views(project).items()]
def team_views(project):
    if project == '${past}': return []
    assert project == root
    common = dict(members=['${first}','${second}'], reviewer='${missing}')
    return [
        dict(**common, key='sum', title='汇总金额', state='changes', owner='${first}',
             after=None, result='已提交汇总', feedback='补测空订单', round=1),
        dict(**common, key='export', title='导出汇总', state='queued', owner=None,
             after='sum', result='', feedback='', round=0),
    ]
team.views = team_views
team.list_items = lambda project, actor: team_views(project)
# Keep the real Chat, including its polling, per-task state and turn validation.
# Replace only the model-facing subprocess.
class FakeFork:
    id = None
    mode = 'fork'
    process = Mock()
    def open(self, project, source, turn):
        assert project == root
        self.check_turn(source, turn)
        self.id = 'fake'
        self.count = 0
    def check_turn(self, source, turn):
        assert source == '${first}' and turns[source] == turn
    def ask(self, text, request_id, update):
        self.count += 1
        update(f'第{self.count}次答复：{text}')
    def close(self):
        pass
chat.Fork = FakeFork
dispatched = False
def threads(project):
    global dispatched
    if project == '${past}': return []
    assert project == root
    rows = [dict(id=key, title=name, parent=root, path='/test/'+key,
                 status='paused' if key == '${paused}' else 'done',
                 updated=42, lastTurnId=turns[key], canReply=True, messages=[])
            for key,name in tasks.items() if dispatched or key != '${missing}']
    if not dispatched:
        # A dispatch racing the initial snapshot must surface on the next poll.
        dispatched = True
        progress.publish(root, '已核对面板进度', 'working')
    return rows
def history(project, task, cursor=None):
    assert project == root and task in tasks and cursor is None
    return dict(id=task, messages=[dict(id=task, role='agent', text=tasks[task]+'的公开回复')],
                nextCursor=None, hasEarlier=False)
overview.read_threads, overview.read_conversation = threads, history
idle_turn = str(uuid.uuid4())
def idle_status(project):
    assert project == root
    return dict(state='idle', turn=idle_turn)
overview.idle_status = idle_status
with TemporaryDirectory() as tmp:
    records.DIRECTORY = Path(tmp).resolve()
    import progress
    records.record_path(root).write_text(json.dumps(dict(name='面板测试', focus='原目标')), encoding='utf-8')
    records.record_path('${past}').write_text(json.dumps(dict(name='归档样例')), encoding='utf-8')
    progress.publish(root, '正在派工', 'working')
    inbox.submit(root, '${first}', turns['${first}'], '仅供恢复检查的要求', '${claimed}')
    inbox.claim(root, '${first}', '${claimed}', actor='${first}')
    stalled = str(uuid.uuid4())
    inbox.submit(root, '${paused}', turns['${paused}'], '保留暂停状态', stalled)
    inbox.claim(root, '${paused}', stalled, actor='${paused}')
    inbox.finish(root, '${paused}', stalled, 'blocked', '仍在等用户确认', actor='${paused}')
    import sidebar
    sidebar.main()
`;

function startServer(){
  const entry=live?['../scripts/sidebar.py']:['-c',fixture];
  const proc=spawn('python',['-B','-X','utf8','-u',...entry],{
    cwd:__dirname,env:{...process.env,CODEX_THREAD_ID:unbound?'':root},windowsHide:true,
    stdio:['pipe','pipe','inherit']
  });
  const closed=once(proc,'close');
  const pending=new Map();
  let seq=0;
  const send=msg=>proc.stdin.write(JSON.stringify({jsonrpc:'2.0',...msg})+'\n');
  createInterface({input:proc.stdout}).on('line',line=>{
    const msg=JSON.parse(line);
    const p=pending.get(msg.id);
    if(!p)return;
    if(msg.error)p.reject(new Error(JSON.stringify(msg.error)));
    else p.resolve(msg.result);
  });
  proc.on('close',code=>{
    for(const p of pending.values())p.reject(new Error('MCP server exited: '+code));
  });
  async function call(method,params={}){
    const id=++seq;
    const deadline=setTimeout(()=>pending.get(id)?.reject(new Error('MCP timeout: '+method)),8000);
    try{
      return await new Promise((resolve,reject)=>{
        pending.set(id,{resolve,reject});
        send({id,method,params});
      });
    }finally{clearTimeout(deadline);pending.delete(id)}
  }
  return {
    call,send,
    async close(){
      proc.stdin.end();
      const timer=setTimeout(()=>proc.kill(),4000);
      try{assert.deepEqual(await closed,[0,null])}finally{clearTimeout(timer)}
    }
  };
}

// Use the coordinator's read-only CLI as the reference, independently of
// the panel's RPC data. Never invoke Git on a path from a saved snapshot.
function readRecords(script,...args){
  const out=execFileSync('python',['-B','-X','utf8','../scripts/'+script,...args],
    {cwd:__dirname,encoding:'utf8',windowsHide:true});
  return JSON.parse(out);
}

// Round-trip the panel's actual ui/message through the desktop message shape.
// Use a separate temporary inbox and never invoke a real Codex process.
function replayNotice(receipt,text){
  const summary='An MCP app initiated this message. Read the untrusted_input tool output.';
  const placeholder='codex-untrusted-app-input:'+JSON.stringify({
    version:1,message:{source:'mcp_app',sourceId:'session:'+randomUUID(),text},modelContextAttachments:[]
  });
  const block={type:'text',text:summary,text_elements:[
    {byteRange:{start:0,end:Buffer.byteLength(summary)},placeholder}
  ]};
  const turns=[
    {id:randomUUID(),startedAt:101,items:[{type:'userMessage',content:[block]}]},
    {id:receipt.idleTurn,status:'completed',completedAt:100}
  ];
  const script=`
import json, sys, tempfile
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path('../scripts').resolve()))
import records, wake
root, receipt, turns = json.load(sys.stdin)
with tempfile.TemporaryDirectory() as tmp, patch.object(wake.threads, "_server") as server:
    records.DIRECTORY = Path(tmp).resolve()
    call = server.return_value.__enter__.return_value
    call.return_value = {"data": turns}
    if "digest" in receipt:
        key = root, receipt["threadId"], receipt["id"]
        wake.begin_recovery(*key, receipt["digest"], receipt["idleTurn"])
        wake.finish_recovery(*key, "accepted")
        confirmed = wake.confirm_recovery(*key)
    else:
        wake.start_probe(root, receipt["id"], idle_turn=receipt["idleTurn"])
        confirmed = wake.confirm(root, receipt["id"])
    print(json.dumps(confirmed))
`;
  const result=execFileSync('python',['-B','-X','utf8','-c',script],{
    cwd:__dirname,input:JSON.stringify([root,receipt,turns]),encoding:'utf8',windowsHide:true
  });
  const confirmed=JSON.parse(result);
  if(receipt.digest)assert.deepEqual(confirmed.turnEvidence,{
    turnId:turns[0].id,previousCompletedAt:turns[1].completedAt,startedAt:turns[0].startedAt
  });
  return confirmed;
}

async function checkTurnDetails(card,notice){
  const details=card.locator('.turn-evidence'),proof=notice.turnEvidence;
  assert.equal(await details.count(),proof?1:0);
  if(!proof)return;
  const gap=proof.startedAt-proof.previousCompletedAt;
  const summary=details.locator('summary');
  assert.equal(await summary.textContent(),'轮次详情 · '+(gap?'两轮相隔 '+gap+' 秒':'两轮交接在同一秒'));
  await summary.click();
  await details.locator('time').first().waitFor();
  assert.deepEqual(await details.locator('time').evaluateAll(nodes=>nodes.map(t=>Date.parse(t.dateTime)/1000)),
    [proof.previousCompletedAt,proof.startedAt]);
  assert.deepEqual(await details.locator('code').allTextContents(),[notice.idleTurn,proof.turnId]);
}

async function checkLivePanel(ui){
  const tasks=readRecords('workspaces.py','list').filter(t=>t.child&&t.checked);
  const jobs=readRecords('team.py','list');
  assert.ok(tasks.length||jobs.length,'No checked worktree or team task in this thread');
  const items=ui.locator('#teamBoard .team-item');
  if(jobs.length){
    await items.first().waitFor();
    assert.equal(await items.count(),jobs.length);
    for(const [i,job] of jobs.entries()){
      assert.equal(await items.nth(i).locator('strong').textContent(),job.title);
      assert.equal(await items.nth(i).locator('.row span').getAttribute('class'),job.state);
      if(job.round){
        const details=await items.nth(i).locator('details').textContent();
        assert.ok(details.includes('第 '+job.round+' 轮')&&details.includes(job.result)&&
          details.includes(job.feedback),'Wrong review for '+job.key);
      }
    }
  }
  const requests=readRecords('inbox.py','list','--all');
  const notices=readRecords('wake.py','recovery-history');
  if(notices.length){
    const history=ui.locator('#recoveryHistory');
    await history.locator(':scope > summary').click();
    assert.deepEqual(await history.locator('.notice-id').allTextContents(),notices.map(r=>r.id));
    for(const [i,notice] of notices.entries()){
      const card=history.locator('article').nth(i);
      const row=await card.locator(':scope > p').allTextContents().then(rows=>rows.join(' '));
      assert.ok(row.includes(notice.idleTurn?'空闲后核查':'即时核查'));
      assert.equal(row.includes('总管已确认'),notice.state==='confirmed');
      assert.equal(row.includes('已核对空闲后新轮次'),notice.newTurn===true);
      await checkTurnDetails(card,notice);
    }
  }
  const dialog=ui.getByRole('dialog',{name:'Git 快照'});
  const states={ready:'无改动',dirty:'有改动',missing:'工作树缺失',mismatch:'记录不符',unknown:'状态未知'};
  const labels={queued:'待接收',received:'已接收',done:'已完成',blocked:'需跟进',cancelled:'已撤回'};
  let count=0;
  for(const task of tasks){
    await ui.locator('#threadPicker').selectOption(task.child);
    assert.equal(await ui.locator('#threadTools .git-branch').textContent(),task.branch);
    await ui.getByRole('button',{name:'查看 Git 快照'}).click();
    assert.equal(await dialog.locator('.git-state').textContent(),states[task.status]);
    assert.deepEqual(await dialog.locator('code').allTextContents(),
      [task.repo,task.branch,task.path,task.base]);
    const summary=await dialog.innerText();
    for(const [label,value,unit] of [['未提交改动',task.changed,'个文件'],
        ['领先',task.ahead,'个提交'],['落后',task.behind,'个提交']]){
      const expected=value===null?'未知':value+' '+unit;
      assert.ok(summary.includes(label+' '+expected),'Wrong '+label+' for '+task.task);
    }
    await dialog.getByRole('button',{name:'关闭',exact:true}).click();
    await ui.locator('#hint').filter({hasText:'Enter 发送'}).waitFor();
    const expected=requests.filter(r=>r.threadId===task.child);
    const cards=ui.locator('#sideChat .receipt');
    assert.equal(await cards.count(),expected.length,'Unexpected receipts for '+task.task);
    for(const [index,item] of expected.entries()){
      const card=cards.nth(index);
      assert.equal(await card.locator('.row span').textContent(),labels[item.state]);
      const lines=await card.locator('p').allTextContents();
      assert.ok(lines[0]===item.text&&(!item.reply||lines[1]===item.reply),'Receipt mismatch for '+task.task);
    }
    count+=expected.length;
  }
  console.log('只读面板已核对 '+jobs.length+' 项团队任务、'+tasks.length+' 个工作树、'+count+' 条追加要求、'+notices.length+' 条核查回执。');
}

// Only the parent handles MCP host traffic. The opaque-origin sandbox must
// bootstrap and perform all reads and edits through its postMessage bridge.
function mount({html,toolResult,split=false}){
  const frame=document.createElement('iframe');
  frame.setAttribute('sandbox','allow-scripts allow-forms');
  frame.style.cssText='width:100vw;height:100vh;display:block;border:0';
  document.body.style.margin='0';
  let hostContext={theme:'dark'};
  if(split){
    // Real focused input in the host document, beside a narrower frame.
    document.body.style.cssText='margin:0;display:flex;align-items:center';
    const composer=document.createElement('input');
    composer.style.flex='1';
    document.body.append(composer);
    composer.focus();
    frame.style.width='345px';
    hostContext={...hostContext,displayMode:'fullscreen',
      'openai/occludingRects':[{x:0,y:670,width:300,height:70}]};
  }
  const post=msg=>frame.contentWindow.postMessage({jsonrpc:'2.0',...msg},'*');
  window.hostUpdate=params=>post({method:'ui/notifications/host-context-changed',params});
  window.addEventListener('message',async event=>{
    if(event.source!==frame.contentWindow||event.data?.jsonrpc!=='2.0')return;
    const {method,params,id}=event.data;
    if(method==='ui/request-display-mode'||method==='ui/notifications/size-changed'){
      throw Error('Panel must leave host layout unchanged');
    }
    if(method==='ui/initialize'){
      post({id,result:{
        protocolVersion:'2026-01-26',hostInfo:{name:'qa',version:'1'},
        hostCapabilities:{serverTools:{},message:{text:{}}},hostContext
      }});
    }else if(method==='ui/notifications/initialized'){
      post({method:'ui/notifications/tool-input',params:{arguments:{}}});
      post({method:'ui/notifications/tool-result',params:toolResult});
    }else if(method==='ui/message'){
      window.sentPrompts.push(params);
      post({id,result:window.denyNextNotice?{accepted:false}:{}});
      window.denyNextNotice=false;
    }else if(method==='tools/call'){
      try{post({id,result:await window.forwardTool(params)})}
      catch(err){post({id,error:{code:-32603,message:err.message}})}
    }else if(id!==undefined){
      post({id,error:{code:-32601,message:'Unsupported method: '+method}});
    }
  });
  window.sentPrompts=[];
  frame.srcdoc=html;
  document.body.append(frame);
}

async function checkReturn(page,ui){
  // Delay both reads on the host side, so a cancelled call can still reply.
  await page.evaluate(id=>{
    const forward=window.forwardTool;
    window.pending=[];
    window.forwardTool=async params=>{
      const path=params.arguments.path,answer=await forward(params);
      const history=path.startsWith('thread/'+id+'?');
      if(history||path==='chat/'+id){
        const long=await new Promise(resolve=>window.pending.push(resolve));
        const text=history?'历史回复':'追问回复';
        answer._meta.panel.body.messages=long?Array.from({length:history?500:20},(_,i)=>({
          id:String(i),role:'agent',text:text+i+' **示例** '+('长消息内容 '.repeat(30))
        })):[{id:'late',role:'agent',text:'过期的'+text}];
      }
      return answer;
    };
    window.restoreTools=()=>{window.forwardTool=forward};
  },second);
  const host=page.locator('input'),main=ui.locator('main');
  const open=async count=>{
    await ui.getByRole('button',{name:/^次项 /}).click({timeout:2500});
    await page.waitForFunction(n=>window.pending.length===n,count);
  };
  const timings=[];
  const back=async()=>{
    const start=Date.now();
    await ui.getByRole('button',{name:/^总览 4/}).click({timeout:2500});
    const clicked=Date.now();
    const tree=await main.ariaSnapshot({timeout:2500});
    timings.push({click:clicked-start,snapshot:Date.now()-clicked});
    assert.match(tree,/搜索任务/);
    assert.doesNotMatch(tree,/历史回复|追问回复/);
    assert.equal(await ui.locator('.task').count(),4);
  };
  await open(2);
  await back(); // Neither read has returned.
  await open(4);
  await host.fill('继续在主对话输入');
  await page.evaluate(()=>window.pending.splice(2).forEach(resolve=>resolve(true)));
  await ui.getByText(/^历史回复499 /).waitFor();
  await ui.getByText(/^追问回复19 /).waitFor();
  await page.evaluate(()=>window.pending.splice(0).forEach(resolve=>resolve(false)));
  const tree=await main.ariaSnapshot({timeout:2500});
  assert.match(tree,/历史回复499/);
  assert.match(tree,/追问回复19/);
  assert.doesNotMatch(tree,/过期的/);
  assert.ok(await host.evaluate(el=>el===document.activeElement&&el.value==='继续在主对话输入'));
  await back();
  await open(2);
  await back();
  await host.focus();
  await page.evaluate(()=>{
    window.pending.splice(0).forEach(resolve=>resolve(false));
    window.restoreTools();
  });
  assert.doesNotMatch(await main.ariaSnapshot(),/过期的/);
  assert.ok(await host.evaluate(el=>el===document.activeElement));
  assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
  console.log('Delayed reads and 520 messages, return to overview (ms)',timings);
}

async function checkRecovery(page,ui,turn,readReceipts){
  const list=ui.locator('#recoveryList');
  const control=name=>list.getByRole('button',{name,exact:true});
  const later=control('空闲后核查'),now=control('通知总管核查'),cancel=control('取消等待');
  // Keep the real MCP checks and delay the host's answers until a user action.
  await page.evaluate(()=>{
    const forward=window.forwardTool;
    window.rechecks=[];
    window.forwardTool=async params=>{
      const path=params.arguments.path,result=await forward(params);
      if(path.startsWith('recheck/')){
        window.rechecks.push({path,body:result._meta.panel.body});
        const replacement=await new Promise(resolve=>{window.deliverCheck=resolve});
        if(replacement)result._meta.panel.body=replacement;
      }
      if(path.startsWith('data?project=')&&window.problem){
        Object.assign(result._meta.panel.body,{recoveryProblem:'无法核对派工记录',recovery:[],recoveryChecks:{}});
      }
      return result;
    };
    window.restoreTools=()=>{window.forwardTool=forward};
  });
  async function hold(control){
    await control.click();
    await page.waitForFunction(()=>!!window.deliverCheck);
    await list.getByText('正在核对最新状态…').waitFor();
    assert.ok(await now.isDisabled());
    assert.ok(await cancel.isEnabled());
  }
  const deliver=body=>page.evaluate(async body=>{
    window.deliverCheck(body);
    window.deliverCheck=null;
    await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve())));
  },body);
  await hold(later);
  await cancel.click();
  await deliver();
  await hold(now);
  await ui.locator('#project').selectOption(past);
  await ui.getByText('历史项目 · 只读').waitFor();
  await deliver();
  assert.equal(await ui.locator('#project').inputValue(),past);
  await ui.locator('#project').selectOption(root);
  await hold(later);
  await deliver({state:'idle',turn:randomUUID()});
  await list.getByText(/核查通知未发送/).waitFor();
  await hold(now);
  await deliver({state:'hold'});
  await list.getByText(/核查通知未发送/).waitFor();
  await hold(later);
  await page.evaluate(()=>{window.problem=true});
  await ui.locator('#refresh').click();
  await list.getByText('无法核对派工记录').waitFor();
  assert.equal(await list.getByRole('button').count(),0);
  await deliver();
  await page.evaluate(()=>{window.problem=false});
  await ui.locator('#refresh').click();
  await hold(later);
  // Narrowing the split view without collapsing it must keep the wait armed.
  await page.setViewportSize({width:220,height:360});
  await list.getByText('正在核对最新状态…').waitFor();
  assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
  await deliver();
  await control('已通知核查').waitFor();
  await page.setViewportSize({width:865,height:750});
  assert.ok(await control('已通知核查').isDisabled());
  assert.equal(await later.count(),0);
  const {prompts,reads}=await page.evaluate(()=>{
    window.restoreTools();
    return {prompts:window.sentPrompts,reads:window.rechecks};
  });
  assert.equal(reads.length,6);
  const receipts=readReceipts();
  for(const [i,{path,body}] of reads.entries()){
    const immediate=i===1||i===3;
    const [location,notice]=path.split('?notice=');
    const [route,child,hash,...turns]=location.split('/');
    assert.equal(route,'recheck');
    assert.equal(child,first);
    assert.match(hash,/^[0-9a-f]{64}$/);
    assert.deepEqual(turns,immediate?[]:[turn]);
    const [start,end]=receipts.slice(i*2,i*2+2);
    assert.deepEqual(start,{id:notice,digest:hash,state:'sending',...(!immediate&&{idleTurn:turn})});
    assert.deepEqual(end,{id:notice,state:i===5?'accepted':'cancelled'});
    assert.deepEqual(body,immediate?{state:'ready'}:{state:'idle',turn});
  }
  assert.equal(receipts.length,12);
  assert.equal(new Set(receipts.map(r=>r.id)).size,6);
  assert.equal(prompts.length,1);
  const message=prompts[0].content[0].text;
  assert.ok(message.includes(root)&&message.includes(first));
  assert.ok(message.includes('核查编号 '+receipts.at(-1).id));
  assert.doesNotMatch(message,/仅供恢复检查的要求|补测空订单|汇总金额/);
  return message;
}

// Hosts can collapse the frame without changing the visibility of the document.
// Return a delayed success only AFTER reopening, so a size check alone won't pass.
async function checkCollapsedWaits(page,ui,writes){
  const pane=page.locator('iframe'),frame=await (await pane.elementHandle()).contentFrame();
  async function collapse(name,route,axis,wait){
    await page.evaluate(({route,wait})=>{
      const forward=window.forwardTool;
      window.forwardTool=async params=>{
        const result=await forward(params);
        if(params.arguments.path.startsWith(route)&&(!wait||params.arguments.body?.wait===wait)){
          window.forwardTool=forward;
          await new Promise(resolve=>{window.heldCheck={resolve,body:result._meta.panel.body}});
        }
        return result;
      };
    },{route,wait});
    await ui.getByRole('button',{name,exact:true}).click();
    await page.waitForFunction(()=>!!window.heldCheck);
    const original=await pane.evaluate((el,axis)=>el.style[axis],axis);
    await frame.evaluate(()=>{
      window.sawCollapse=false;
      window.addEventListener('resize',()=>{window.sawCollapse=!innerWidth||!innerHeight},{once:true});
    });
    await pane.evaluate((el,axis)=>el.style[axis]='0px',axis);
    await frame.waitForFunction(()=>!document.hidden&&window.sawCollapse,null,{polling:50});
    await pane.evaluate((el,{axis,original})=>el.style[axis]=original,{axis,original});
    await frame.waitForFunction(()=>innerWidth>0&&innerHeight>0);
    return page.evaluate(()=>{
      const {resolve,body}=window.heldCheck;
      delete window.heldCheck;
      resolve();
      return body;
    });
  }
  await collapse('空闲后核查','recheck/','width');
  await ui.locator('#recoveryHistory').getByText('已取消，未发送').waitFor({state:'attached'});
  assert.deepEqual(writes.at(-1).body,{id:writes.at(-2).body.id,state:'cancelled'});
  const waiting=await collapse('空闲后测试','probe','height','start');
  assert.equal(waiting.state,'waiting');
  await ui.getByRole('button',{name:'空闲后测试'}).waitFor();
  assert.deepEqual(writes.at(-1).body,{id:waiting.id,wait:'cancelled'});
  // The ready write already succeeded and the pane dropped its wait controls.
  // Reopening before the reply must cancel the pending probe, not send it.
  const pending=await collapse('空闲后测试','probe','width','ready');
  assert.equal(pending.state,'pending');
  assert.notEqual(pending.id,waiting.id);
  await ui.getByText('空闲条件已变化，测试未发送，可重新测试。',{exact:true}).waitFor();
  assert.deepEqual(writes.at(-1).body,{id:pending.id,state:'cancelled'});
  assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
  await ui.locator('#threadPicker').selectOption(second);
  await ui.locator('#requestMode').click();
  await ui.locator('#wake').uncheck();
  await ui.locator('#draft').fill('收起后保留这条要求');
  await ui.locator('#send:enabled').click();
  await collapse('空闲后通知','idle/','width');
  await ui.getByRole('button',{name:'重试通知'}).waitFor();
  assert.equal(writes.at(-1).body.state,'failed');
  assert.equal(writes.at(-1).body.attempt,writes.at(-2).body.attempt);
  assert.equal(writes.filter(w=>w.path==='request/'+second).length,1);
  assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
  await ui.locator('#tasks').click();
}

// A fresh disposable backend lets us exercise immediate delivery without
// clearing or retrying an already accepted idle notice in the original one.
async function checkImmediateRecovery(page,ui,html,toolResult){
  const isolated=startServer(),writes=[];
  try{
    await isolated.call('initialize',{protocolVersion:'2025-11-25',clientInfo:{name:'qa',version:'1'},capabilities:{}});
    isolated.send({method:'notifications/initialized'});
    await page.exposeFunction('immediateTool',params=>{
      if(params.name==='coordinator_update')writes.push(params.arguments);
      return isolated.call('tools/call',params);
    });
    await page.reload();
    await page.evaluate(()=>{window.forwardTool=window.immediateTool});
    await page.evaluate(mount,{html,toolResult});
    await checkCollapsedWaits(page,ui,writes);
    const before=writes.length;
    await page.evaluate(()=>{window.denyNextNotice=true});
    const list=ui.locator('#recoveryList');
    await list.getByRole('button',{name:'通知总管核查'}).click();
    await list.getByText(/核查通知的发送结果未知/).waitFor();
    await ui.locator('#refresh').click();
    await ui.locator('#project:enabled').waitFor();
    assert.equal(await list.getByRole('button',{name:'空闲后核查'}).count(),0);
    assert.ok(await list.getByRole('button',{name:'等待确认'}).isDisabled());
    assert.equal(writes.length-before,2);
    const [start,end]=writes.slice(before);
    assert.equal(start.path,'receipt/'+first);
    assert.equal(start.body.state,'sending');
    assert.ok(!start.body.idleTurn);
    assert.deepEqual(end.body,{id:start.body.id,state:'unknown'});
    const prompts=await page.evaluate(()=>window.sentPrompts);
    assert.equal(prompts.length,1);
    const message=prompts[0].content[0].text;
    for(const id of [root,first,start.body.id])assert.ok(message.includes(id));
    assert.doesNotMatch(message,/仅供恢复检查的要求|补测空订单|汇总金额/);
  }finally{await isolated.close()}
}

async function checkSplit(page,ui){
  const draft=ui.locator('#draft'),host=page.locator('input');
  const text='保留\n多行\n草稿\n调整\n分屏';
  await ui.locator('#requestMode').click();
  await draft.fill(text);
  await host.fill('主对话');
  await page.evaluate(()=>window.hostUpdate({'openai/occludingRects':[]}));
  const resize=async(width,height)=>{
    await page.locator('iframe').evaluate((frame,w)=>frame.style.width=w+'px',width);
    await page.setViewportSize({width:865,height});
  };
  const check=async(top,bottom)=>{
    await frame.waitForFunction(([top,bottom])=>{
      const box=document.getElementById('content'),bounds=document.querySelector('main').getBoundingClientRect();
      return bounds.top===top&&bounds.bottom===bottom&&box.scrollHeight-box.clientHeight-box.scrollTop<2;
    },[top,bottom]);
    const metrics=await ui.locator('main').evaluate(main=>{
      const root=document.documentElement,box=document.getElementById('content');
      return {top:main.getBoundingClientRect().top,bottom:main.getBoundingClientRect().bottom,
        send:document.getElementById('send').getBoundingClientRect().bottom,readable:box.clientHeight,
        overflow:root.scrollWidth>root.clientWidth||root.scrollHeight>root.clientHeight||box.scrollWidth>box.clientWidth};
    });
    assert.deepEqual([metrics.top,metrics.bottom,metrics.overflow],[top,bottom,false]);
    assert.ok(metrics.send<=bottom&&metrics.readable>=90,JSON.stringify(metrics));
    assert.equal(await draft.inputValue(),text);
    assert.ok(await host.evaluate(el=>document.activeElement===el&&el.clientWidth>=400));
  };
  const frame=await (await page.locator('iframe').elementHandle()).contentFrame();
  for(const [w,h] of [[260,360],[220,320],[320,420]]){
    await resize(w,h);
    await check(0,h);
  }
  await page.evaluate(()=>window.hostUpdate({'openai/occludingRects':[
    {x:0,y:360,width:320,height:55},{x:-20,y:-15,width:50,height:35},
    {x:360,y:130,width:300,height:100},null]}));
  await check(20,360);
  await page.evaluate(()=>window.hostUpdate({'openai/occludingRects':[]}));
  await resize(345,750);
  await check(0,750);
  await page.keyboard.type(' preserved');
  assert.equal(await host.inputValue(),'主对话 preserved');
  await draft.fill('');
  await ui.locator('#askMode').click();
}

async function run(){
  const server=startServer(),errors=[],calls=[];
  let browser;
  try{
    await server.call('initialize',{
      protocolVersion:'2025-11-25',clientInfo:{name:'qa',version:'1'},
      capabilities:{extensions:{'io.modelcontextprotocol/ui':{mimeTypes:['text/html;profile=mcp-app']}}}
    });
    server.send({method:'notifications/initialized'});
    const {tools}=await server.call('tools/list');
    const panel=tools.find(tool=>tool.name==='coordinator_panel');
    const uri=panel?._meta?.ui?.resourceUri||panel?._meta?.['ui/resourceUri'];
    assert.equal(uri,'ui://project-coordinator/panel-v1.html');
    assert.deepEqual(panel._meta['openai/ui'].entrypoints,[{type:'thread'}]);
    if(!live){
      const other=randomUUID();
      const fromHost=await server.call('tools/call',{name:panel.name,arguments:{},_meta:{threadId:other}});
      assert.equal(fromHost._meta.root,other);
      const wrong=await server.call('tools/call',{name:'coordinator_read',arguments:{root,path:'data'},_meta:{threadId:other}});
      assert.equal(wrong._meta.panel.status,403);
    }
    const toolResult=await server.call('tools/call',{name:panel.name,arguments:{}});
    assert.equal(toolResult._meta.root,unbound?null:root);
    const {contents}=await server.call('resources/read',{uri});
    assert.equal(contents[0].mimeType,'text/html;profile=mcp-app');
    assert.deepEqual(contents[0]._meta['openai/ui'].availableDisplayModes,['fullscreen']);
    const channel=process.env.COORDINATOR_BROWSER==='chromium'?undefined:'msedge';
    browser=await chromium.launch({channel,headless:true});
    const page=await browser.newPage({viewport:{width:live?345:865,height:750}});
    page.setDefaultTimeout(6500);
    page.on('pageerror',err=>errors.push(err.message));
    await page.route('**/*',route=>{
      if(route.request().url()==='https://host.invalid/'){
        return route.fulfill({contentType:'text/html',body:'<!doctype html><body></body>'});
      }
      errors.push('Unexpected network request: '+route.request().url());
      return route.abort();
    });
    // Edge needs a site for the parent of a sandboxed srcdoc frame.
    await page.goto('https://host.invalid/');
    let busyReads=0,failIdle=false,releaseProbe,changeTurnAfterReservation=false,nextTurn,probeView,receiptView;
    const pendingWrite=new Promise(resolve=>{releaseProbe=resolve});
    let holdHistory=false,waitEnded,deliveryReady,releaseDelivery;
    const stoppedWait=new Promise(resolve=>{waitEnded=resolve});
    const receivedDelivery=new Promise(resolve=>{deliveryReady=resolve});
    const delayedDelivery=new Promise(resolve=>{releaseDelivery=resolve});
    let delayNotice=false,releaseNotice,registered,finished;
    const deferredNotice=new Promise(resolve=>{releaseNotice=resolve});
    const registeredNotice=new Promise(resolve=>{registered=resolve});
    const finishedNotice=new Promise(resolve=>{finished=resolve});
    await page.exposeFunction('forwardTool',async params=>{
      calls.push(params);
      assert.ok(['coordinator_read','coordinator_update'].includes(params.name));
      if(live)assert.equal(params.name,'coordinator_read','Live checks are read-only');
      if(params.arguments.path==='idle'&&failIdle){
        failIdle=false;
        return {_meta:{panel:{status:503,body:{error:'模拟连接中断'}}}};
      }
      if(params.arguments.path==='idle'&&busyReads>0){
        busyReads--;
        return {_meta:{panel:{status:200,body:{state:'busy'}}}};
      }
      if(params.arguments.path.startsWith('idle/')&&nextTurn){
        const turn=nextTurn;
        nextTurn=null;
        return {_meta:{panel:{status:200,body:{state:'idle',turn}}}};
      }
      const result=await server.call('tools/call',params);
      if(probeView&&params.arguments.path==='data?project='+root)result._meta.panel.body.probe=probeView;
      if(receiptView?.changeToken&&params.arguments.path==='changes')
        result._meta.panel.body.changeToken=receiptView.changeToken;
      if(receiptView&&params.arguments.path==='data?project='+root)
        Object.assign(result._meta.panel.body,receiptView);
      if(holdHistory&&params.arguments.path==='data?project='+past){
        if(holdHistory==='delivery')releaseDelivery();
        else await stoppedWait;
        await page.evaluate(()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve()))));
      }
      if(holdHistory==='delivery'&&params.arguments.body?.delivery){
        deliveryReady();
        await delayedDelivery;
      }
      if(holdHistory&&params.arguments.body?.wait==='cancelled')waitEnded();
      if(changeTurnAfterReservation&&params.arguments.body?.state==='sending'){
        nextTurn=randomUUID();
        changeTurnAfterReservation=false;
      }
      if(params.arguments.path==='probe'&&params.arguments.body.wait==='ready')await pendingWrite;
      if(delayNotice&&params.arguments.path==='wake/'+second){
        if(params.arguments.body.state==='sending'){
          registered();
          await deferredNotice;
        }else finished(params.arguments.body.state);
      }
      if(result.isError)errors.push(JSON.stringify(result.content));
      return result;
    });
    await page.evaluate(mount,{html:contents[0].text,toolResult,split:!live});
    const ui=page.frameLocator('iframe');
    if(live){
      await checkLivePanel(ui);
      assert.ok(calls.length&&calls.every(c=>c.name==='coordinator_read'));
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
      assert.deepEqual(errors,[]);
      return;
    }
    const wait=text=>ui.getByText(text,{exact:true}).first().waitFor();
    const click=name=>ui.getByRole('button',{name,exact:true}).click();
    const picker=ui.getByRole('dialog',{name:'选择本地项目'});
    if(unbound)await picker.waitFor();else await wait('首项');
    assert.equal(await page.evaluate(()=>document.activeElement.tagName),'INPUT');
    // The picker can paint before Edge delivers the frame's first resize.
    const frame=await (await page.locator('iframe').elementHandle()).contentFrame();
    await frame.waitForFunction(()=>document.documentElement.style.getPropertyValue('--host-bottom')==='80px');
    if(unbound){
      assert.ok(await ui.locator('main').evaluate(el=>el.inert));
      await picker.getByRole('button',{name:/^面板测试/}).click();
      await picker.waitFor({state:'hidden'});
      assert.ok(!await ui.locator('main').evaluate(el=>el.inert));
    }
    await wait('首项');
    const mainProgress=ui.locator('#mainProgress');
    const checkProgress=()=>mainProgress.filter({hasText:'已核对面板进度'}).waitFor({state:'visible'});
    await checkProgress();
    assert.ok(calls.some(c=>c.name==='coordinator_read'&&c.arguments.path==='changes'&&c.arguments.root===root));
    assert.equal(await ui.locator('.task').count(),4);
    if(!unbound)assert.equal(await page.evaluate(()=>document.activeElement.tagName),'INPUT');
    const probe=ui.getByRole('button',{name:'测试唤醒',exact:true});
    const recovery=ui.locator('#recoveryList');
    const history=ui.locator('#recoveryHistory');
    assert.equal(await history.count(),0);
    const notify=recovery.getByRole('button',{name:'通知总管核查',exact:true});
    assert.match(await recovery.innerText(),/待恢复/);
    const pausedCard=recovery.locator('article').filter({hasText:'暂停中的任务'});
    assert.equal(await pausedCard.count(),1);
    assert.equal(await pausedCard.getByRole('button',{name:'通知总管核查'}).count(),0);
    assert.equal(await pausedCard.getByRole('button',{name:'空闲后核查'}).count(),0);
    assert.equal(await recovery.getByRole('button',{name:'空闲后核查'}).count(),unbound?0:1);
    assert.equal(await probe.isVisible(),!unbound);
    assert.equal(await ui.getByRole('button',{name:'空闲后测试'}).isVisible(),!unbound);
    assert.equal(await notify.count(),unbound?0:1);
    assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
    await ui.locator('#project').selectOption(past);
    await wait('历史项目 · 只读');
    assert.equal(await mainProgress.isVisible(),false);
    assert.equal(await probe.isVisible(),false);
    assert.equal(await recovery.isVisible(),false);
    await ui.locator('#project').selectOption(root);
    await wait('首项');
    await checkProgress();
    if(!unbound)await checkReturn(page,ui);
    const board=ui.locator('#teamBoard .team-item');
    assert.equal(await board.count(),2);
    assert.deepEqual(await board.locator('strong').allTextContents(),['汇总金额','导出汇总']);
    assert.match(await board.nth(0).innerText(),/需返工/);
    assert.match(await board.nth(1).innerText(),/等待前置验收/);
    await board.nth(0).locator('summary').click();
    assert.match(await board.nth(0).innerText(),/补测空订单/);
    const row=name=>ui.locator('.task').filter({hasText:name});
    const switchTask=id=>ui.locator('#threadPicker').selectOption(id);
    const dialog=ui.getByRole('dialog',{name:'Git 快照'});
    const draft=ui.locator('#draft');
    const ask=async(text,count)=>{
      await draft.fill(text);
      await ui.locator('#send:enabled').waitFor();
      await draft.press('Enter');
      await wait('第'+count+'次答复：'+text);
      assert.equal(await draft.inputValue(),'');
    };
    assert.equal(await ui.locator('.task').count(),4);
    assert.ok(await ui.locator('#entries').evaluate(el=>
      !!(el.querySelector('.task').compareDocumentPosition(el.querySelector('#teamBoard'))&
         Node.DOCUMENT_POSITION_FOLLOWING)));
    assert.equal(await row('首项').locator('.git-branch').textContent(),workspace.branch);
    assert.match(await row('首项').locator('.git-state').innerText(),/有改动/);
    assert.equal(await row('次项').locator('.git-line').count(),0);
    assert.match(await row('旧工作树').locator('.git-state').innerText(),/工作树缺失/);
    await row('首项').click();
    await wait('首项的公开回复');
    assert.equal(await ui.locator('a[href^="codex://threads/"]').count(),0);
    assert.equal(page.context().pages().length,1);
    await checkProgress();
    await checkSplit(page,ui);
    await click('查看 Git 快照');
    await dialog.waitFor();
    const summary=await dialog.innerText();
    for(const field of [workspace.repo,workspace.branch,workspace.path,workspace.base,
                        '领先 2 个提交','落后 0 个提交','改动 3 个文件']){
      assert.ok(summary.includes(field),'Snapshot missing '+field);
    }
    assert.ok(await dialog.evaluate(d=>d.scrollWidth<=d.clientWidth),'Git dialog overflows the panel');
    // Unprivileged app hosts need the manual copy path. Never write to the
    // machine's clipboard, even if the test browser happens to allow access.
    await dialog.evaluate(()=>{
      Object.defineProperty(navigator,'clipboard',{value:undefined,configurable:true});
    });
    for(const [button,expected] of [['复制分支',workspace.branch],
                                    ['复制工作树路径',workspace.path],['复制基线提交',workspace.base]]){
      await click(button);
      assert.match(await dialog.getByRole('status').innerText(),/Ctrl\+C/);
      assert.equal(await dialog.evaluate(()=>window.getSelection().toString()),expected);
    }
    await click('关闭');
    await ui.locator('#askMode').click();
    const wake=ui.locator('#wake');
    assert.equal(await wake.isVisible(),false);
    await ask('改动范围',1);
    await draft.fill('草稿仅属于首项');
    await switchTask(missing);
    await wait('旧工作树的公开回复');
    await click('查看 Git 快照');
    assert.match(await dialog.innerText(),/工作树缺失/);
    assert.match(await dialog.innerText(),/改动 未知/);
    assert.doesNotMatch(await dialog.innerText(),/改动 3 个文件|领先 2 个提交|落后 0 个提交/);
    await click('关闭');
    await switchTask(second);
    await wait('次项的公开回复');
    assert.equal(await ui.locator('#threadTools .git-line').count(),0);
    assert.equal(await draft.inputValue(),'');
    assert.equal(await ui.getByText('首项的公开回复').count(),0);
    assert.equal(await ui.getByText('第1次答复：改动范围').count(),0);
    await ui.locator('#requestMode').click();
    assert.equal(await wake.isVisible(),!unbound);
    if(!unbound){
      assert.ok(await wake.isChecked());
      await wake.uncheck();
    }
    await draft.fill('只在临时项目里验证回执');
    await ui.locator('#send:enabled').click();
    await wait('待接收');
    assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
    await switchTask(first);
    await wait('首项的公开回复');
    assert.equal(await ui.getByText('只在临时项目里验证回执').count(),0);
    assert.equal(await draft.inputValue(),'草稿仅属于首项');
    await switchTask(second);
    await wait('待接收');
    assert.equal(await ui.locator('#threadTools .git-line').count(),0);
    const requests=()=>calls.filter(c=>c.arguments.path==='request/'+second);
    const checkNotice=async count=>{
      const prompts=await page.evaluate(()=>window.sentPrompts);
      assert.equal(prompts.length,count);
      const {requestId,text}=requests().at(-1).arguments.body;
      const notice=prompts.at(-1);
      assert.equal(notice.role,'user');
      assert.equal(notice.content.length,1);
      for(const id of [root,second,requestId])assert.ok(notice.content[0].text.includes(id));
      assert.ok(!JSON.stringify(notice).includes(text));
    };
    if(unbound){
      assert.equal(await ui.getByRole('button',{name:'通知主对话'}).count(),0);
    }else{
      busyReads=1;
      await click('空闲后通知');
      await wait('取消等待');
      await click('取消等待');
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
      // A different turn completed during the write. Do not wake it or duplicate the request.
      changeTurnAfterReservation=true;
      await click('空闲后通知');
      await wait('重试通知');
      assert.equal(requests().length,1);
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
      await click('空闲后通知');
      await wait('已通知主对话');
      await checkNotice(1);
    }
    await click('撤回');
    await wait('已撤回');
    if(!unbound){
      await wake.check();
      for(const denied of [false,true]){
        const text=denied?'模拟宿主拒绝后的要求':'模拟自动通知的要求';
        await page.evaluate(value=>{window.denyNextNotice=value},denied);
        await draft.fill(text);
        await draft.press('Enter');
        const card=ui.locator('#sideChat .receipt').filter({hasText:text});
        await card.getByText('待接收',{exact:true}).waitFor();
        if(denied){
          const retry=card.getByRole('button',{name:'重试通知'});
          await retry.waitFor();
          await checkNotice(3);
          await retry.click();
        }
        await card.getByText('已通知主对话',{exact:true}).waitFor();
        await checkNotice(denied?4:2);
        assert.equal(requests().length,denied?3:2);
        if(denied)continue; // Recheck the successful retry in a fresh iframe below.
        await card.getByRole('button',{name:'撤回'}).click();
        await card.getByText('已撤回',{exact:true}).waitFor();
      }
    }
    await switchTask(first);
    await wait('首项的公开回复');
    await wait('第1次答复：改动范围');
    assert.match(await ui.locator('#threadTools .git-line').innerText(),/有改动/);
    assert.equal(await draft.inputValue(),'草稿仅属于首项');
    assert.equal(await ui.getByText('已撤回').count(),0);
    await ask('验收依据',2);
    assert.equal(await page.evaluate(()=>window.sentPrompts.length),unbound?0:4);
    await ui.locator('#tasks').click();
    await wait('首项');
    await ui.locator('#context').click();
    await wait('原目标');
    await click('编辑项目资料');
    await ui.getByLabel('目标',{exact:true}).fill('更改后的目标');
    await click('保存');
    await wait('更改后的目标');
    assert.ok(calls.some(c=>c.name==='coordinator_read'));
    const updates=path=>calls.filter(c=>c.name==='coordinator_update'&&c.arguments.path===path)
      .map(c=>c.arguments.body);
    const wakes=updates('wake/'+second);
    if(!unbound){
      assert.ok(wakes[0].idleTurn);
      for(const w of wakes.filter(w=>w.idleTurn)){
        assert.ok(calls.some(c=>c.arguments.path==='idle/'+second+'/'+w.requestId+'/'+w.attempt));
      }
    }
    assert.deepEqual(wakes.map(w=>w.state),unbound?[]:[
      'sending','failed','sending','sent','sending','sent','sending','failed','sending','sent']);
    for(let i=0;i<wakes.length;i+=2){
      const {requestId,attempt}=wakes[i];
      assert.ok(attempt);
      assert.equal(requestId,requests()[[0,0,1,2,2][i/2]].arguments.body.requestId);
      assert.equal(wakes[i+1].requestId,requestId);
      assert.equal(wakes[i+1].attempt,attempt);
    }
    assert.equal(new Set(wakes.map(w=>w.attempt)).size,wakes.length/2);
    assert.equal(updates('probe').length,0);
    if(!unbound){
      // A fresh document drops drafts and all client-side maps. The server
      // should still report this notice without another implicit send.
      await page.reload();
      await page.evaluate(mount,{html:contents[0].text,toolResult});
      await wait('首项');
      await switchTask(second);
      const retryCard=ui.locator('#sideChat .receipt').filter({hasText:'模拟宿主拒绝后的要求'});
      await retryCard.getByText('已通知主对话',{exact:true}).waitFor();
      await retryCard.getByRole('button',{name:'撤回'}).click();
      await retryCard.getByText('已撤回',{exact:true}).waitFor();
      await ui.locator('#tasks').click();
      await wait('首项');
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);

      // Keep the sequence live until the asynchronous host delivery is recorded.
      const recoveryMessage=await checkRecovery(page,ui,wakes[0].idleTurn,()=>updates('receipt/'+first));
      // The wait is visible to a second reader before any test message exists.
      const readProbe=async()=> (await server.call('tools/call',
        {name:'coordinator_read',arguments:{root,path:'data'}}))._meta.panel.body.probe;
      // A different panel's wait remains inspectable, without arming this page.
      const prior=randomUUID(),idleReads=()=>calls.filter(c=>c.arguments.path==='idle').length;
      const before=idleReads();
      const existing=await server.call('tools/call',{name:'coordinator_update',
        arguments:{root,path:'probe',body:{id:prior,wait:'start'}}});
      assert.equal(existing._meta.panel.body.state,'waiting');
      await page.reload();
      await page.evaluate(mount,{html:contents[0].text,toolResult});
      await wait('结束上次等待');
      // The persistent receipt survives a full remount. No new click or send.
      await recovery.getByText(/桌面端已接收核查通知/).waitFor();
      assert.ok(await recovery.getByRole('button',{name:'已通知核查'}).isDisabled());
      assert.equal(await notify.count(),0);
      assert.equal(await recovery.getByRole('button',{name:'空闲后核查'}).count(),0);
      assert.ok(await probe.isDisabled());
      assert.equal(await ui.getByRole('button',{name:'空闲后测试'}).count(),0);
      assert.equal(idleReads(),before);
      await click('结束上次等待');
      await wait('已取消等待，测试未发送。');
      assert.deepEqual(updates('probe'),[{id:prior,wait:'cancelled'}]);
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);

      busyReads=10;
      failIdle=true;
      await click('空闲后测试');
      await wait('连接暂时中断，正在重试空闲检查 · 1/2');
      const originalWait=await readProbe();
      assert.equal(originalWait.state,'waiting');
      assert.equal(originalWait.id,updates('probe').at(-1).id);
      await ui.getByText('等待主对话完成 · 仅此页，最长 10 分钟',{exact:true}).waitFor({timeout:10000});
      assert.equal(idleReads(),before+2);
      await click('取消等待');
      await wait('已取消等待，测试未发送。');
      assert.equal((await readProbe()).state,'cancelled');
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);

      // Another view can end this wait and start a new one between snapshots.
      await click('空闲后测试');
      await wait('等待主对话完成 · 仅此页，最长 10 分钟');
      const replaced=await readProbe(),replacement=randomUUID();
      for(const body of [{id:replaced.id,wait:'cancelled'},{id:replacement,wait:'start'}]){
        const response=await server.call('tools/call',{name:'coordinator_update',
          arguments:{root,path:'probe',body}});
        assert.equal(response._meta.panel.status,200);
      }
      await click('刷新概览');
      await wait('结束上次等待');
      assert.equal(await ui.getByRole('button',{name:'取消等待'}).count(),0);
      assert.equal((await readProbe()).id,replacement);
      await click('结束上次等待');
      await wait('已取消等待，测试未发送。');
      assert.deepEqual(updates('probe').at(-1),{id:replacement,wait:'cancelled'});
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);

      // Cancelling the old page's wait must not supersede slow project navigation.
      await click('空闲后测试');
      await wait('等待主对话完成 · 仅此页，最长 10 分钟');
      holdHistory=true;
      await ui.locator('#project').selectOption(past);
      await wait('历史项目 · 只读');
      holdHistory=false;
      await ui.locator('#project').selectOption(root);
      await wait('已取消等待，测试未发送。');
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);

      busyReads=1;
      await click('空闲后测试');
      await wait('取消等待');
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
      await ui.getByText('正在发送测试…',{exact:true}).waitFor({timeout:12000});
      assert.equal(await ui.getByRole('button',{name:'取消等待'}).count(),0);
      assert.ok(await probe.isDisabled());
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
      // The reservation succeeded, but the main chat became busy before the reply arrived.
      busyReads=1;
      releaseProbe();
      await wait('空闲条件已变化，测试未发送，可重新测试。');
      assert.deepEqual(await page.evaluate(()=>window.sentPrompts),[]);
      assert.ok(await probe.isEnabled());
      const [started,reserved,cancelled]=updates('probe').slice(-3);
      assert.equal(started.wait,'start');
      assert.equal(reserved.wait,'ready');
      assert.equal(started.id,reserved.id);
      assert.deepEqual(cancelled,{id:reserved.id,state:'cancelled'});
      // A late host delivery acknowledgement must respect the same navigation.
      holdHistory='delivery';
      await click('空闲后测试');
      await Promise.race([receivedDelivery,new Promise((_,reject)=>{
        const timer=setTimeout(()=>reject(Error('No delivery acknowledgement')),6500);
        timer.unref();
      })]);
      await ui.locator('#project').selectOption(past);
      await wait('历史项目 · 只读');
      holdHistory=false;
      await ui.locator('#project').selectOption(root);
      await ui.getByText('桌面端已接收，等待总管确认',{exact:true}).waitFor({timeout:12000});
      assert.ok(await probe.isDisabled());
      const tests=updates('probe').slice(-3);
      assert.equal(tests.length,3);
      assert.ok(tests[2].id&&tests[2].id!==reserved.id);
      assert.deepEqual(tests.map(x=>x.id),Array(3).fill(tests[2].id));
      assert.equal(tests[1].idleTurn,wakes[0].idleTurn);
      assert.equal(tests[2].delivery,'accepted');
      const receipt=await readProbe();
      assert.equal(receipt.delivery,'accepted');
      assert.equal(receipt.state,'pending');
      assert.equal(receipt.confirmed,null);
      const prompts=await page.evaluate(()=>window.sentPrompts);
      assert.equal(prompts.length,1);
      const message=prompts[0].content[0].text;
      for(const part of ['唤醒测试',root,tests[2].id])assert.ok(message.includes(part));
      assert.ok(!message.includes(reserved.id));
      assert.doesNotMatch(message,/仅供恢复检查的要求|模拟宿主拒绝后的要求/);
      const confirmed=replayNotice(receipt,message);
      assert.equal(confirmed.state,'confirmed');
      assert.equal(confirmed.newTurn,true);
      for(const [fields,hint] of [
        [{turnIssue:'read_error'},'总管已确认，读取轮次失败'],
        [{turnIssue:'no_match'},'总管已确认，未匹配到空闲后的新轮次'],
        [{},'总管已确认，未核实新轮次'],
        [{newTurn:true},'已核对空闲后新轮次']
      ]){
        probeView={...confirmed,newTurn:false,...fields};
        await click('刷新概览');
        await ui.locator('#wakeTest [role=status]').filter({hasText:hint}).waitFor();
        assert.ok(await probe.isEnabled());
      }
      assert.equal(await page.evaluate(()=>window.sentPrompts.length),1);
      const data=(await server.call('tools/call',{name:'coordinator_read',arguments:{root,path:'data'}}))._meta.panel.body;
      const record=data.recoveryReceipts[first];
      assert.equal(record.id,updates('receipt/'+first).at(-1).id);
      assert.equal(record.state,'accepted');
      assert.deepEqual(data.lastRecoveryReceipt,record);
      assert.ok(!('message' in record));
      // All six attempts survive the remount, including cancelled ones. Reading
      // or copying a past notice must not arm or retry any delivery.
      const ids=updates('receipt/'+first).filter(r=>r.state==='sending').map(r=>r.id).reverse();
      assert.deepEqual(data.recoveryHistory.map(r=>r.id),ids);
      assert.ok(data.recoveryHistory.every(r=>!('digest' in r)&&!('message' in r)));
      assert.equal(await history.getAttribute('open'),null);
      await history.getByText('核查历史 · 最近 6 条').click();
      assert.deepEqual(await history.locator('code').allTextContents(),ids);
      assert.equal(await history.getByText('已取消，未发送').count(),5);
      const top=history.locator('article').first();
      await checkTurnDetails(top,data.recoveryHistory[0]);
      assert.match(await top.innerText(),/首项[\s\S]*空闲后核查[\s\S]*桌面端已接收/);
      assert.match(await history.locator('article').nth(2).innerText(),/即时核查/);
      await history.evaluate(()=>{
        Object.defineProperty(navigator,'clipboard',{value:undefined,configurable:true});
      });
      await top.getByRole('button',{name:'复制核查编号'}).click();
      await top.getByText(/Ctrl\+C/).waitFor();
      assert.equal(await top.evaluate(()=>window.getSelection().toString()),ids[0]);
      // Simulate the normal background change check without clicking Refresh,
      // which would itself clear the selection and move keyboard focus.
      async function syncHistory(fields={}){
        const changeToken=randomUUID();
        receiptView={...receiptView,...fields,changeToken,progress:{...data.progress,message:changeToken}};
        await ui.locator('#progressText').filter({hasText:changeToken}).waitFor();
      }
      await syncHistory({recoveryHistory:[...data.recoveryHistory].reverse()});
      const moved=history.locator('article').last();
      await moved.getByText(/Ctrl\+C/).waitFor();
      assert.equal(await moved.evaluate(()=>window.getSelection().toString()),ids[0]);
      assert.ok(await moved.getByRole('button',{name:'复制核查编号'}).evaluate(el=>document.activeElement===el));
      await moved.evaluate(()=>window.getSelection().removeAllRanges());
      await syncHistory({recoveryHistory:data.recoveryHistory});
      assert.equal(await history.getByText(/Ctrl\+C/).count(),0);
      assert.equal(await history.evaluate(()=>window.getSelection().toString()),'');
      await page.setViewportSize({width:220,height:360});
      assert.ok(await history.evaluate(el=>el.scrollWidth<=el.clientWidth));
      await page.setViewportSize({width:865,height:750});
      const recent=ui.getByRole('region',{name:'最近核查'});
      for(const [fields,hint] of [
        [{turnIssue:'read_error'},'总管已确认，读取轮次失败'],
        [{turnIssue:'no_match'},'总管已确认，未核实空闲后新轮次'],
        [{newTurn:true},'总管已确认，已核对空闲后新轮次']
      ]){
        const confirmed={...record,state:'confirmed',confirmed:record.created+1,newTurn:false,...fields};
        receiptView={recoveryReceipts:{[first]:confirmed},lastRecoveryReceipt:confirmed,
          recoveryHistory:[{...data.recoveryHistory[0],state:'confirmed',newTurn:false,...fields},
            {...data.recoveryHistory[1],threadId:second}]};
        await click('刷新概览');
        await recovery.getByText(hint,{exact:false}).waitFor();
        await top.getByText(hint).waitFor();
        await checkTurnDetails(top,confirmed);
        assert.equal(await history.locator('strong').last().textContent(),'次项');
        assert.equal(await recent.count(),0);
        assert.equal(await notify.count(),0);
      }
      // Round-trip the actual numbered notification emitted by the panel.
      const verified=replayNotice(record,recoveryMessage);
      const {digest,...detail}=verified;
      const sameSecond={...detail,id:randomUUID(),turnEvidence:{...detail.turnEvidence,startedAt:100}};
      assert.equal(digest,record.digest);
      receiptView={lastRecoveryReceipt:verified,recoveryReceipts:{[first]:verified},
        recoveryHistory:[detail,sameSecond,{...detail,id:randomUUID(),newTurn:false},
          {...detail,id:randomUUID(),turnEvidence:{...detail.turnEvidence,startedAt:99}}]};
      await click('刷新概览');
      await recovery.getByText(/两轮相隔 1 秒/).waitFor();
      await checkTurnDetails(top,detail);
      await checkTurnDetails(history.locator('article').nth(1),sameSecond);
      assert.equal(await history.locator('.turn-evidence').count(),2);
      await page.setViewportSize({width:220,height:360});
      assert.ok(await history.evaluate(el=>el.scrollWidth<=el.clientWidth));
      for(const [name,id] of [['上一轮',detail.idleTurn],['新一轮',detail.turnEvidence.turnId]]){
        await top.getByRole('button',{name:'复制'+name+'编号'}).click();
        await syncHistory();
        await top.getByText('已选中'+name+'编号',{exact:false}).waitFor();
        assert.equal(await top.evaluate(()=>window.getSelection().toString()),id);
      }
      // The second card shares the old turn ID. Neither a different field value
      // nor a different receipt should inherit the selection.
      const changed={...detail,turnEvidence:{...detail.turnEvidence,turnId:randomUUID()}};
      await syncHistory({recoveryHistory:[changed,sameSecond]});
      assert.equal(await history.getByText(/Ctrl\+C/).count(),0);
      assert.equal(await history.evaluate(()=>window.getSelection().toString()),'');
      await page.setViewportSize({width:865,height:750});
      Object.assign(receiptView,{recovery:[],recoveryChecks:{},recoveryReceipts:{}});
      await click('刷新概览');
      await recent.getByText(/已核对空闲后新轮次/).waitFor();
      assert.match(await recent.innerText(),/首项/);
      assert.match(await recent.innerText(),/两轮相隔 1 秒/);
      assert.ok(await top.locator('time').first().isVisible());
      assert.equal(await recovery.count(),0);
      assert.ok(await top.isVisible());
      await ui.locator('#project').selectOption(past);
      await wait('历史项目 · 只读');
      assert.equal(await history.count(),0);
      await ui.locator('#project').selectOption(root);
      await wait('首项');
      assert.equal(await history.getAttribute('open'),null);
      receiptView={recoveryReceipts:{[first]:{...record,state:'expired'}}};
      await click('刷新概览');
      await recovery.getByText(/核查确认已超时/).waitFor();
      assert.ok(await notify.isEnabled());
      receiptView=null;
      await click('刷新概览');
      await recovery.getByText(/桌面端已接收核查通知/).waitFor();
      assert.equal(updates('receipt/'+first).length,12);
      assert.equal(await page.evaluate(()=>window.sentPrompts.length),1);
    }
    const changes=Array.from({length:unbound?1:2},()=>['request/'+second,'cancel/'+second]).flat();
    if(!unbound)changes.push('request/'+second);
    const expected=['chat/'+first,...changes,'chat/'+first,'record'];
    if(!unbound)expected.push('cancel/'+second,...Array(13).fill('probe'));
    assert.deepEqual(calls.filter(c=>c.name==='coordinator_update').map(c=>c.arguments.path)
      .filter(path=>path!=='wake/'+second&&path!=='receipt/'+first),expected);
    if(!unbound){
      await switchTask(second);
      await ui.locator('#requestMode').click();
      await wake.uncheck();
      await draft.fill('通知登记后立即撤回');
      await draft.press('Enter');
      const card=ui.locator('#sideChat .receipt').filter({hasText:'通知登记后立即撤回'});
      delayNotice=true;
      await card.getByRole('button',{name:'空闲后通知'}).click();
      const deadline=async promise=>{
        let timer;
        try{
          return await Promise.race([promise,new Promise((_,reject)=>{
            timer=setTimeout(()=>reject(Error('Delayed wake missing')),6500);
          })]);
        }finally{clearTimeout(timer)}
      };
      await deadline(registeredNotice);
      await card.getByRole('button',{name:'撤回'}).click();
      await card.getByText('已撤回',{exact:true}).waitFor();
      releaseNotice();
      assert.equal(await deadline(finishedNotice),'failed');
      assert.equal(await page.evaluate(()=>window.sentPrompts.length),1);
    }
    // Verify persistence via a new independent round trip, outside UI state.
    const snapshot=await server.call('tools/call',{name:'coordinator_read',arguments:{path:'data',root}});
    assert.equal(snapshot._meta.panel.body.focus,'更改后的目标');
    const tasks=snapshot._meta.panel.body.threads;
    assert.deepEqual(tasks.find(t=>t.id===first).git,workspace);
    assert.ok(!tasks.find(t=>t.id===second).git);
    for(const tid of [first,second,missing,paused]){
      const result=await server.call('tools/call',{name:'coordinator_read',arguments:{path:'chat/'+tid,root}});
      const items=result._meta.panel.body.requests;
      if(tid===first)assert.deepEqual(items.map(item=>[item.id,item.state]),[[claimed,'received']]);
      else if(tid===paused)assert.deepEqual(items.map(item=>item.state),['blocked']);
      else assert.deepEqual(items.map(item=>item.state),tid===second?requests().map(()=>'cancelled'):[]);
    }
    if(!unbound)await checkImmediateRecovery(page,ui,contents[0].text,toolResult);
    assert.deepEqual(errors,[]);
    console.log('Native panel passed ('+(unbound?'chooser':'bound')+'): MCP sandbox, Git/task switching, team board, follow-ups, requests, '+(unbound?'notification isolation':'notification retry, recovery receipts')+', context save.');
  }catch(err){
    console.error({errors,calls:calls.map(c=>[c.name,c.arguments.path])});
    throw err;
  }finally{
    try{await browser?.close()}finally{await server.close()}
  }
}
run().catch(err=>{console.error(err);process.exitCode=1});
