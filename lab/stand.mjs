import { spawn, execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import { mkdirSync, existsSync, statSync, readSync, openSync, closeSync, readFileSync, readdirSync, appendFileSync, writeFileSync, renameSync, rmSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';
import { unusedPort, link } from './network.mjs';

export const root = fileURLToPath(new URL('../', import.meta.url));
const exec = promisify(execFile);
const dbConnectTimeoutSeconds = 3;
export const providers = ['alpha','deribit','gamma'];
export const schemas = {AtomicBatch:'ticks', BatchWithStatus:'ticks_results', Staged:'ticks_staged'};
export async function until(check, ms=45000) {
  const deadline = Date.now()+ms;
  while (true) {
    const value = await check();
    if (value) return value;
    if (Date.now()>=deadline) throw Error('Истекло время ожидания стенда');
    await sleep(150);
  }
}
export class Stand {
  constructor(dir, variant, artifacts=null) {
    if (!Object.hasOwn(schemas, variant)) throw Error('Неизвестный вариант записи');
    this.dir = resolve(dir); this.variant = variant;
    this.artifacts = artifacts;
    this.writeDelayFile=join(this.dir,'write-delay-ms');
    this.container = 'indigo-lab-'+randomUUID();
    this.ports = {}; this.links = {}; this.children = new Map();
    this.dbRunning = false; this.ownsDb = false;
  }
  async docker(args, input) {
    const useWsl = !!process.env.INDIGO_DOCKER_WSL;
    const cmd = useWsl ? 'wsl' : 'docker';
    const argv = useWsl ? ['-d',process.env.INDIGO_DOCKER_WSL,'--','docker',...args] : args;
    const task = exec(cmd,argv,{windowsHide:true,timeout:120000,maxBuffer:4*1024*1024});
    task.child.stdin.on('error',()=>{});
    task.child.stdin.end(input);
    return (await task).stdout.trim();
  }
  sql(sql) {
    return this.docker(['exec','-i',this.container,'psql','-XAtq','-v','ON_ERROR_STOP=1','-U','ticks','-d','ticks'],sql);
  }
  event(kind,data) {
    appendFileSync(join(this.dir,'stand.ndjson'),JSON.stringify({at:new Date(),kind,data})+'\n');
  }
  async connectDatabase() {
    await until(async()=>{try{return (await this.sql('select 1'))==='1'}catch{return false}});
    // Docker may publish a different host port each time the same container starts.
    const address = await this.docker(['port',this.container,'5432/tcp']);
    const port = Number(address.split(':').at(-1));
    if (!Number.isInteger(port) || port<1 || port>65535) throw Error('Docker не вернул порт PostgreSQL');
    if (this.links.db) this.links.db.setTarget(port);
    else this.links.db = await link(port);
    this.dbRunning = true;
  }
  async start() {
    writeFileSync(this.writeDelayFile,'0');
    this.event('run.started',{variant:this.variant,dbConnectTimeoutSeconds,batchWriteDelay:true});
    const password = randomUUID();
    await this.docker(['run','-d','--name',this.container,'-e','POSTGRES_USER=ticks','-e','POSTGRES_DB=ticks','-e','POSTGRES_PASSWORD='+password,'-p','127.0.0.1::5432','postgres:17-alpine']);
    this.ownsDb = true;
    await this.connectDatabase();
    for (const name of readdirSync(join(root,'db/init')).filter(n=>n.endsWith('.sql')).sort()) {
      await this.sql(readFileSync(join(root,'db/init',name)));
    }
    this.dbConnection = 'Host=127.0.0.1;Port='+this.links.db.port+';Database=ticks;Username=ticks;Password='+password+';Timeout='+dbConnectTimeoutSeconds+';Command Timeout=10';
    for (const name of providers) {
      this.ports[name] = await unusedPort();
      this.links[name] = await link(this.ports[name]);
      this.links[name+'-rest'] = await link(this.ports[name]);
      await this.startService(name);
    }
    this.ports.aggregator = await unusedPort();
    await this.startService('aggregator');
    this.watchDb();
  }
  watchDb() {
    const schema=schemas[this.variant];
    const tables=this.variant==='BatchWithStatus'?['ingest_results','provider_checkpoints']:['ticks','rejected_ticks','provider_checkpoints'];
    if(this.variant==='Staged')tables.push('pending_stream_batches');
    const counts=tables.map(t=>"'"+t+"',(select count(*) from "+schema+"."+t+")").join(',');
    const rejectedResults=this.variant==='BatchWithStatus'
      ?",'rejectedResults',(select count(*) from "+schema+".ingest_results where status='rejected')":"";
    const binance="'binanceLast',(select trade_id from "+schema+".ticks where provider_id='alpha' and ticker='BTCUSDT' order by traded_at desc,length(trade_id) desc,trade_id desc limit 1),'binanceFrom',(select from_id from "+schema+".binance_recovery where provider_id='alpha' and instrument='BTCUSDT')";
    const sql="select json_build_object("+binance+rejectedResults+",'tables',json_build_object("+counts+"),'checkpoint',(select seq from "+schema+".provider_checkpoints where provider_id='deribit-btc-perpetual'),'gaps',(select json_agg(json_build_object('range',span::text,'attempts',attempts,'status',status)) from "+schema+".trade_recovery_gaps))";
    const sample=async()=>{
      try{if(this.dbRunning)this.event('db.sample',JSON.parse(await this.sql(sql)));}
      catch(error){if(!this.closing)this.event('db.unavailable',{message:error.message.split('\n')[0]});}
      finally{if(!this.closing)this.sampleTimer=setTimeout(sample,2000);}
    };
    this.sampleTimer=setTimeout(sample,0);
  }
  async startService(name) {
    if (this.children.has(name)) return;
    const app = name==='aggregator'?'Aggregator':'Simulator';
    const folder=join(this.dir,name);
    mkdirSync(folder,{recursive:true});
    const extra = app==='Simulator' ? {Provider__Type:name,StateDirectory:folder,Rate:'5',Seed:'42'} :
      {ConnectionStrings__Ticks:this.dbConnection, Storage__Variant:this.variant, INDIGO_LAB_DISK_FULL_MARKER:join(folder,'disk-full'), INDIGO_LAB_WRITE_DELAY_FILE:this.writeDelayFile, Ingestion__Writing__DiskBufferDirectory:join(folder,'buffer')};
    if (app==='Aggregator') providers.forEach((p,i)=>{
      extra['Providers__'+i+'__WebSocketUrl']='ws://127.0.0.1:'+this.links[p].port+['/ws','/ws/api/v2','/'][i];
      extra['Providers__'+i+'__RestUrl']='http://127.0.0.1:'+this.links[p+'-rest'].port;
    });
    const cwd=join(root,'src',app);
    // A killed process can leave an incomplete JSON line. Preserve it for diagnosis and
    // start the next event on its own line, so a restart cannot hide later commits.
    const trace=join(this.dir,name+'.ndjson');
    if(existsSync(trace) && statSync(trace).size){
      const file=openSync(trace,'r');
      const last=Buffer.alloc(1);
      try{readSync(file,last,0,1,statSync(trace).size-1);}finally{closeSync(file);}
      if(last[0]!==10)appendFileSync(trace,'\n');
    }
    const fd=openSync(join(this.dir,name+'.log'),'a');
    let child;
    try {
      const configuration=process.env.INDIGO_LAB_CONFIGURATION??'Debug';
      const output=this.artifacts?join(this.artifacts,'bin',app,configuration.toLowerCase()):join(cwd,'bin',configuration,'net10.0');
      child=spawn('dotnet',[join(output,app+'.dll')],{cwd,windowsHide:true,stdio:['ignore',fd,fd],env:{...process.env,...extra,
        ASPNETCORE_URLS:'http://127.0.0.1:'+this.ports[name],INDIGO_LAB_TRACE:trace}});
    } finally {closeSync(fd);}
    this.children.set(name,child);
    child.once('exit',(code,signal)=>{this.children.delete(name);this.event('service.stopped',{name,code,signal});});
    await once(child,'spawn');
    await until(async()=>{
      if (!this.children.has(name)) throw Error('Процесс '+name+' завершился. Подробности в '+name+'.log');
      try{return (await fetch('http://127.0.0.1:'+this.ports[name]+'/health',{signal:AbortSignal.timeout(1000)})).ok}catch{return false}
    });
    this.event('service.started',{name});
  }
  async stopService(name) {
    const child=this.children.get(name);
    if (!child) return;
    const exited=once(child,'exit');
    child.kill();
    const hard=setTimeout(()=>child.kill('SIGKILL'),12000);
    try{await exited}finally{clearTimeout(hard)}
  }
  async control({action,target,value}) {
    // Older open tabs sent numeric write-delay presets as DB link commands.
    if(action==='link' && target==='db' && [200,2000,10000].includes(value))action='write-delay';
    if(action==='write-delay' && target==='db' && [0,200,2000,10000].includes(value)){
      writeFileSync(this.writeDelayFile+'.next',String(value));
      renameSync(this.writeDelayFile+'.next',this.writeDelayFile);
    } else if (action==='link' && Object.hasOwn(this.links,target)) {
      if (![0,200,2000,10000,'off'].includes(value)) throw Error('Недопустимая задержка');
      this.links[target].change({online:value!=='off',delay:value==='off'?0:value});
    } else if (action==='service' && ['db','aggregator',...providers].includes(target) && typeof value==='boolean') {
      if (target==='db') {
        await this.docker([value?'start':'stop',this.container]);
        if(value) await this.connectDatabase();
        else this.dbRunning=false;
      }
      else if(value) await this.startService(target); else await this.stopService(target);
    } else if(action==='capacity' && target==='disk' && typeof value==='boolean') {
      const path=join(this.dir,'aggregator','disk-full');
      if(value)writeFileSync(path,'');else rmSync(path,{force:true});
    } else if(action==='fault' && providers.includes(target)) {
      const faults={malformed:{count:3},duplicates:{rate:0.5,seconds:12},history:{status:503,seconds:12},disconnect:{mode:'abort'},reset:{}};
      if(!Object.hasOwn(faults,value)) throw Error('Неизвестный сбой');
      const reply=await fetch('http://127.0.0.1:'+this.ports[target]+'/faults/'+value,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(faults[value]),signal:AbortSignal.timeout(5000)});
      if(!reply.ok)throw Error('Биржа ответила '+reply.status);
    } else throw Error('Недопустимая команда');
    this.event('control.applied',{action,target,value});
  }
  async close() {
    this.closing=true;clearTimeout(this.sampleTimer);
    for (const name of ['aggregator',...providers]) await this.stopService(name);
    await Promise.all(Object.values(this.links).map(l=>l.close()));
    if(this.ownsDb){await this.docker(['rm','-f','-v',this.container]);this.ownsDb=false;this.dbRunning=false;}
    this.event('run.finished',{});
  }
}
