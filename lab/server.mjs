import http from 'node:http';
import {spawn, spawnSync} from 'node:child_process';
import {once} from 'node:events';
import { mkdirSync, mkdtempSync, existsSync, readFileSync } from 'node:fs';
import { basename, join, resolve } from 'node:path';
import { Stand,root,schemas } from './stand.mjs';
import { Recording } from './recording.mjs';
import { listen } from './network.mjs';
import { verifyRecovery, verifyWsRecovery } from './recovery-test.mjs';

const [mode='live',arg]=process.argv.slice(2);
if(!['live','test','replay'].includes(mode)) throw Error('node lab/server.mjs live|test [вариант] или replay <каталог записи>');
const requestedPort=Number(process.env.INDIGO_LAB_PORT??8176);
const managed=process.argv.includes('--ide');
async function openBrowser(url){
  const [app,...args]=process.platform==='win32'?['rundll32.exe','url.dll,FileProtocolHandler',url]:
    process.platform==='darwin'?['open',url]:['xdg-open',url];
  const child=spawn(app,args,{windowsHide:true,stdio:'ignore'});
  try{await once(child,'spawn');child.unref();}
  catch(error){console.error('Откройте '+url+' в браузере. '+error.message);}
}
if(managed){
  const url='http://127.0.0.1:'+requestedPort;
  const existing=await fetch(url+'/events?after=2147483647',{signal:AbortSignal.timeout(2000)})
    .then(r=>r.ok?r.json():null).catch(()=>null);
  if(existing?.mode==='live' && existing.runId?.startsWith('live-')){
    console.log('Открываю работающий стенд '+url+'/');
    await openBrowser(url+'/');
    process.exit(0);
  }
  if(process.platform==='win32' && !process.env.INDIGO_DOCKER_WSL && spawnSync('docker',['--version'],{windowsHide:true}).error?.code==='ENOENT')
    process.env.INDIGO_DOCKER_WSL='Ubuntu';
}
const parent=join(root,'.lab-runs');
let directory;
if(mode==='replay'){
  if(!arg||!existsSync(join(arg,'stand.ndjson')))throw Error('Укажите каталог записи с stand.ndjson');
  directory=resolve(arg);
}else{
  mkdirSync(parent,{recursive:true});
  directory=mkdtempSync(join(parent,mode+'-'));
}
let recording=new Recording(directory);
// Keep the binaries of an IDE session outside src/*/bin, which Windows locks while running.
const artifacts=managed?join(directory,'build'):null;
let stand=mode==='replay'?null:new Stand(directory,arg??'AtomicBatch',artifacts);
let ready=false,busy=false,closing=false,startup,operation,switchingTo=null;
async function switchVariant(variant){
  if(!Object.hasOwn(schemas,variant))throw Error('Неизвестный вариант записи');
  if(stand.variant===variant)return;
  const next=new Stand(mkdtempSync(join(parent,'live-')),variant,artifacts);
  switchingTo=variant;
  try{
    try{await next.start();}catch(error){
      next.event('run.failed',{message:error.message});
      await next.close();
      throw error;
    }
    const previous=stand;
    stand=next;
    directory=next.dir;
    recording=new Recording(directory);
    console.log('Запись: '+directory);
    await previous.close();
  }finally{switchingTo=null;}
}
const files={'/':'index.html','/viewer.js':'viewer.js','/viewer.css':'viewer.css','/model':'index.html',
  '/tests/Aggregator.IntegrationTests/Exchanges/BinanceCrashRecoveryTests.cs':'../tests/Aggregator.IntegrationTests/Exchanges/BinanceCrashRecoveryTests.cs'};
const server=http.createServer(async(req,res)=>{
  const json=(code,value)=>{res.writeHead(code,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(value));};
  try{
    if(req.headers.host!=='127.0.0.1:'+port && req.headers.host!=='localhost:'+port)return json(403,'Недопустимый Host');
    const url=new URL(req.url,'http://127.0.0.1');
    if(req.method==='GET' && url.pathname==='/ticks'){
      if(!ready || !stand?.children.has('aggregator'))return json(503,'Агрегатор недоступен');
      res.writeHead(307,{Location:'http://127.0.0.1:'+stand.ports.aggregator+'/ticks'+url.search});
      res.end();return;
    }
    if(req.method==='GET' && Object.hasOwn(files,url.pathname)){
      const file=files[url.pathname];
      res.setHeader('Content-Type',(file.endsWith('.js')?'text/javascript':file.endsWith('.css')?'text/css':file.endsWith('.cs')?'text/plain':'text/html')+'; charset=utf-8');
      res.end(readFileSync(join(root,'lab',file)));return;
    }
    if(req.method==='GET' && url.pathname==='/events'){
      const offset=Number(url.searchParams.get('after')??0);
      if(!Number.isSafeInteger(offset)||offset<0)return json(400,'Недопустимая позиция');
      const events=recording.refresh(), runId=basename(directory);
      const requestedRun=url.searchParams.get('run');
      const start=requestedRun && requestedRun!==runId?0:offset;
      return json(200,{mode,ready:ready&&!switchingTo,switchingTo,runId,total:events.length,events:events.slice(start,start+500)});
    }
    if(req.method==='POST' && url.pathname==='/control'){
      if(mode!=='live')return json(403,'Запись доступна для просмотра');
      if(!ready || busy || closing)return json(409,'Стенд занят');
      if(req.headers.origin!=='http://'+req.headers.host || req.headers['content-type']!=='application/json')return json(403,'Ожидается запрос интерфейса стенда');
      busy=true;
      try{
        let body='';for await (const chunk of req){body+=chunk;if(body.length>2048)throw Error('Слишком длинная команда');}
        const command=JSON.parse(body);
        if(closing)return json(409,'Стенд останавливается');
        const runId=basename(directory);
        if((command.runId!==undefined||command.action==='variant'||command.action==='verify-recovery')&&command.runId!==runId)return json(409,'Прогон уже сменился');
        if(command.action==='verify-recovery') operation=verifyWsRecovery(stand,recording);
        else if(command.action==='variant') operation=switchVariant(command.value);
        else operation=stand.control(command);
        await operation;
        return json(200,{ok:true,runId:basename(directory)});
      }finally{busy=false;operation=null;}
    }
    json(404,'Не найдено');
  }catch(error){json(400,error.message);}
});
const port=await listen(server,requestedPort);
console.log('http://127.0.0.1:'+port+'\nЗапись: '+directory);
async function shutdown(){
  if(closing)return;
  closing=true;ready=false;
  try{
    await startup?.catch(()=>{});
    await operation?.catch(()=>{});
    if(stand)await stand.close();
  }finally{if(managed)process.stdin.destroy();server.close();server.closeAllConnections();}
}
for(const sig of ['SIGINT','SIGTERM'])process.once(sig,shutdown);
if(managed){process.stdin.once('end',shutdown);process.stdin.resume();}
async function startStand(){
  if(managed){
    for(const app of ['Aggregator','Simulator']){
      const build=spawn('dotnet',['build',join(root,'src',app,app+'.csproj'),'--artifacts-path',artifacts,
        '-c',process.env.INDIGO_LAB_CONFIGURATION??'Debug','--nologo','-v:q'],{stdio:['ignore','inherit','inherit'],windowsHide:true});
      const [code]=await once(build,'exit');
      if(code!==0)throw Error('Не удалось собрать '+app);
      if(closing)return;
    }
  }
  await stand.start();
}
try{
  if(stand){startup=startStand();await startup;}
  ready=!closing;
  if(ready && process.argv.includes('--open'))await openBrowser('http://127.0.0.1:'+port+'/');
  if(mode==='test' && !closing){
    await verifyRecovery(stand,recording);
    console.log('Deribit recovery passed');
    await shutdown();
  }
}catch(error){
  stand?.event('run.failed',{message:error.message});
  console.error(error.message);process.exitCode=1;await shutdown();
}
