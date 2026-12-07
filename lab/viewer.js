const $ = id => document.getElementById(id);
const venues = {
  deribit: { name: 'Deribit', pair: 'BTC-PERPETUAL', adapter: 'deribit-btc-perpetual' },
  alpha: { name: 'Binance', pair: 'BTCUSDT', adapter: 'alpha' },
  gamma: { name: 'Kraken', pair: 'XBT/USD', adapter: 'gamma' }
};
const variants = { Staged: 'staged', BatchWithStatus: 'unified', AtomicBatch: 'separate', UnifiedResults: 'unified', SeparateTables: 'separate' };
const tables = { staged: ['ticks','rejected_ticks','provider_checkpoints','pending_stream_batches'], separate: ['ticks','rejected_ticks','provider_checkpoints'], unified: ['ingest_results','provider_checkpoints'] };
const nodeNames = { ws:'Биржа ↔ приложение', exchange:'Биржа', api:'Backfill API', queue:'RAM-очередь', app:'Приложение', batch:'Сборщик', writer:'Писатель', disk:'Дисковый буфер', sql:'Приложение ↔ БД', db:'PostgreSQL' };
const titles = {'exchange.frame':'WS · кадр биржи','ws.received':'WS · получено','history.request':'GET · запрос истории','history.response':'REST · ответ истории','history.recovered':'Сделка из пропуска','queue.accepted':'Принято в очередь','batch.formed':'Собран батч','disk.append':'Батч записан на диск','disk.release':'Место на диске освобождено','disk.full':'Дисковый буфер заполнен','db.stage':'Коммит','db.committed':'Батч подтверждён','control.applied':'Команда применена','db.sample':'Снимок таблиц','run.started':'Начало прогона','run.finished':'Конец прогона','run.failed':'Ошибка прогона','test.passed':'Тест пройден','test.step':'Шаг теста','service.started':'Процесс запущен','service.stopped':'Процесс остановлен','db.unavailable':'База недоступна','trace.incomplete':'Неполная запись'};
const stageNames={Ticks:'Записать сделки',Rejected:'Записать карантин',Checkpoint:'Подтвердить позицию'};
const writerSteps={
  'batch.formed':['handoff','Принят от сборщика'],
  'db.attempt':['commit','Попытка записи'],
  'disk.append':['spill','Сохранён на диске'],
  'disk.read':['drain','Прочитан с диска'],
  'db.stage':['commit','Этап подтверждён'],
  'db.committed':['commit','Запись завершена']
};
titles['disk.read']='Писатель прочитал батч с диска';
titles['delivery.append']='Батч передан для записи карантина';
titles['delivery.release']='Файл карантина освобождён';
titles['db.attempt']='Попытка записи в БД';
const esc = value => String(value??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const number = new Intl.NumberFormat('ru-RU', {useGrouping:'always'});
function recoveryMetric(label,value,total){
  const count=value==null?'—':number.format(value);
  const compare=total==null?'':' <small>из '+number.format(total)+'</small>';
  const bar=total>0?'<progress aria-hidden="true" max="'+total+'" value="'+value+'"></progress>':'';
  return '<div><dt>'+label+'</dt><dd>'+count+compare+'</dd>'+bar+'</div>';
}
const fact=(label,value)=>'<div class="fact"><span>'+esc(label)+'</span><b>'+esc(value)+'</b></div>';
function storedRows(s){
  const {tables,rejectedResults}=s.sample;
  if(!tables)return {};
  if(s.variant!=='unified')return {written:tables.ticks,rejected:tables.rejected_ticks};
  if(rejectedResults!=null)return {written:tables.ingest_results-rejectedResults,rejected:rejectedResults};
  // Older unified recordings only sampled the total number of rows of both statuses.
  return {written:s.commits,rejected:s.rejected,fromCommits:true};
}
function keyFor(record, venue, native=false){
  if(!record || record.ticker!==venues[venue].pair)return null;
  if(venue==='deribit')return record.tradeSequence;
  if(venue==='alpha')return native?record.tradeId:Number(String(record.tradeId).split(':').at(-1));
  // Kraken v1 live frames have no native ID. Match only a unique observation.
  const ms=Date.parse(record.tradedAt??record.timestampUtc);
  return [ms,record.price,record.volume].join('/');
}
function initial(){
  return {index:0,services:{},links:{},faults:{},variant:null,depth:null,disk:new Set(),writerSteps:{},full:false,db:false,sample:{},
    created:0,rows:new Map(),ambiguous:new Set(),batches:new Map(),order:[],frames:[],journal:[],requests:0,reply:null,
    outage:null,historyCode:null,diskLast:null,delivery:new Map(),deliveryBytes:0,tableChanged:{},commits:0,rejected:0};
}
function apply(s,e,venue,origin){
  const d=e.data, belongs=d.provider===venues[venue].adapter;
  const secs=(e.ms-origin)/1000;
  const priceRow=record=>s.rows.get(keyFor(record,venue));
  if(writerSteps[e.kind])s.writerSteps[e.kind]=e;
  switch(e.kind){
    case 'run.started':s.variant=variants[d.variant];s.dbTimeout=d.dbConnectTimeoutSeconds??3;s.batchWriteDelay=d.batchWriteDelay===true;break;
    case 'run.finished':s.db=false;break;
    case 'service.started':case 'service.stopped':
      s.services[d.name]=e.kind==='service.started';
      if(d.name===venue)s.faults={};
      if(d.name==='aggregator' && e.kind==='service.stopped')s.depth=0;
      break;
    case 'control.applied':
      if(d.action==='write-delay')s.writeDelay=d.value;
      if(d.action==='service'&&d.target==='db')s.db=d.value;
      if(d.action==='capacity')s.full=d.value;
      if(d.action==='fault' && d.target===venue){
        if(d.value==='reset')s.faults={};
        if(d.value==='history'||d.value==='duplicates')s.faults[d.value]=e.ms+12000;
      }
      if(d.action==='link'){
        if(d.target===venue && d.value==='off' && s.links[venue]!=='off')s.outage={cut:e,restored:null,ids:new Set(),recovered:new Map()};
        if(d.target===venue && d.value!=='off' && s.outage && !s.outage.restored)s.outage.restored=e;
        s.links[d.target]=d.value;
      }
      break;
    case 'exchange.trades':
      if(e.source!==venue)return;
      s.created+=d.records.length;
      for(const r of d.records){
        const key=keyFor(r,venue,true);
        if(key==null)continue;
        if(s.rows.has(key)&&venue==='gamma')s.ambiguous.add(key);
        const row={id:r.tradeSequence??r.tradeId,price:r.price,time:(Date.parse(r.tradedAt)-origin)/1000,received:null,stored:null,batch:null};
        s.rows.set(key,row);
        if(venue==='deribit'&&s.outage&&!s.outage.restored)s.outage.ids.add(key);
      }
      return;
    case 'exchange.frame':if(e.source===venue)s.frames.push(e);break;
    case 'ws.received':if(belongs)s.frames.push(e);break;
    case 'history.request':
      if(!belongs)return;
      s.frames.push(e);s.requests++;break;
    case 'history.response':
      if(!belongs)return;
      s.frames.push(e);s.reply=e;s.historyCode=d.status;break;
    case 'history.recovered':
      if(!belongs)return;
      if(s.outage?.ids.has(d.seq))s.outage.recovered.set(d.seq,e);
      break;
    case 'queue.accepted':{
      s.depth=d.depth;
      const row=priceRow(d.item.record);
      if(row && !s.ambiguous.has(keyFor(d.item.record,venue)))row.received??=secs;
      break;
    }
    case 'batch.formed':{
      s.depth=d.depth;
      const b={id:d.batch,n:s.order.length+1,formed:e,items:d.items,stages:{}};
      s.batches.set(d.batch,b);s.order.push(b);
      for(const item of d.items){const row=priceRow(item.record);if(row)row.batch??=b.n;}
      break;
    }
    case 'disk.append':case 'disk.release':{
      s.diskLast=e;
      s.diskBytes=d.totalBytes;
      if(e.kind==='disk.append'&&s.blockedBatch===d.batch)s.blockedBatch=null;
      if(e.kind==='disk.append')s.disk.add(d.batch);else if(!s.delivery.has(d.batch))s.disk.delete(d.batch);
      const b=s.batches.get(d.batch);if(b)b[e.kind==='disk.append'?'append':'release']=e;
      break;
    }
    case 'disk.read':s.diskLast=e;break;
    case 'delivery.append':
      s.deliveryBytes+=d.bytes-(s.delivery.get(d.batch)??0);s.delivery.set(d.batch,d.bytes);
      s.disk.add(d.batch);s.diskLast=e;break;
    case 'delivery.release':
      s.deliveryBytes-=s.delivery.get(d.batch)??0;s.delivery.delete(d.batch);
      s.disk.delete(d.batch);s.diskLast=e;break;
    case 'disk.full':s.diskLast=e;s.blockedBatch=d.batch;break;
    case 'db.stage':{
      const b=s.batches.get(d.batch);if(b)b.stages[d.stage]=e;
      for(const record of d.records??[]){
        const row=priceRow(record);if(row&&!s.ambiguous.has(keyFor(record,venue)))row.stored??=secs;
      }
      break;
    }
    case 'db.committed':{
      if(s.blockedBatch===d.batch)s.blockedBatch=null;
      s.commits+=d.outcome.inserted;s.rejected+=d.outcome.quarantined;
      const b=s.batches.get(d.batch);if(b)b.commit=e;
      for(const r of b?.stages.Ticks?.data.records!=null?[]:d.records){
        const row=priceRow(r);if(row&&!s.ambiguous.has(keyFor(r,venue)))row.stored??=secs;
      }
      break;
    }
    case 'db.sample':
      for(const [name,count] of Object.entries(d.tables)){
        if(s.sample.tables && s.sample.tables[name]!==count)s.tableChanged[name]=e.ms;
      }
      s.sample=d;s.db=true;break;
    case 'db.unavailable':s.db=false;break;
    case 'test.passed':
      if(s.outage && d.rows===1 && d.trade_seq!=null && d.batch)s.outage.verified=e;
      break;
  }
  if(!['queue.accepted','db.sample','ws.received','exchange.frame'].includes(e.kind))s.journal.push(e);
}
export function mount(shared){
  let events=[],offset=0,s=initial(),venue='deribit',node='ws',mode='',ready=false,follow=true,playing=false,cursor=0;
  let pinnedBatch=null,selectedFrame=null,busy=false,feedback='',lastTick=performance.now(),animationStart=0,lastMap='';
  let runId,pendingVariant,switchingTo,variantError='';
  const base=()=>events[0]?.ms??0;
  const seconds=ms=>((ms-base())/1000).toFixed(1)+' с';
  const $text=(id,v)=>$(id).textContent=v;
  const html=(id,v)=>{if($(id)._html!==v){$(id).innerHTML=v;$(id)._html=v;}};
  function trailTime(ms){
    const elapsed=Math.max(0,ms-base());
    return '<time>'+shared.format(Math.floor(elapsed/1000))+','+String(elapsed%1000).padStart(3,'0')+'</time>';
  }
  const moment=(e,label)=>'<button class="action stamp" data-time="'+e.ms+'">'+esc(label)+trailTime(e.ms)+'</button>';
  function ctl(label,action,target,value,pressed){
    if(mode!=='live')return '';
    const selection=pressed===undefined?'':' aria-pressed="'+pressed+'"';
    const disabled=!follow||!ready||busy||pendingVariant||(action==='fault'&&!s.services[target]);
    return '<button class="action lab-command" data-action="'+action+'" data-target="'+target+'" data-value="'+esc(JSON.stringify(value))+'"'+selection+(disabled?' disabled':'')+'>'+esc(label)+'</button>';
  }
  const bySerial=new Map();
  const frameLink=e=>'<button class="action" data-msg="'+e.serial+'">'+esc(titles[e.kind])+' · '+seconds(e.ms)+'</button>';
  const venueName=()=>venues[venue].name;
  $('fullLog').previousElementSibling.textContent='Последние 100 событий до курсора';
  $('inspector').innerHTML='<div id="labInspectorFacts"></div><div class="controls" id="labInspectorControls"></div><small role="status" id="labInspectorFeedback"></small>';
  $('scenario').disabled=true;
  const variantNote=document.createElement('p');
  variantNote.id='labVariantNote';variantNote.className='sub';variantNote.hidden=true;
  variantNote.setAttribute('role','status');
  $('scenario').setAttribute('aria-describedby',variantNote.id);
  $('scenario').closest('.heading').after(variantNote);
  async function sendCommand(command){
    const response=await fetch('/control',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({...command,runId})});
    if(!response.ok)throw Error(await response.json());
    return response.json();
  }
  $('scenario').onchange=async e=>{
    if(e.target.disabled)return;
    const choice=Object.keys(variants).find(key=>variants[key]===e.target.value);
    if(!choice || variants[choice]===s.variant)return;
    pendingVariant=choice;variantError='';busy=true;draw();
    try{
      const result=await sendCommand({action:'variant',value:choice});
      if(result.runId===runId)pendingVariant=null;
    }catch(error){pendingVariant=null;variantError=error.message;}
    finally{busy=false;draw();}
  };
  $('reset').textContent='К последнему событию';$('reset').title='Вернуться к концу записи';
  function goLive(){follow=true;playing=false;draw();}
  $('reset').onclick=goLive;
  $('provider').onchange=e=>{venue=e.target.value;s=initial();node='ws';selectedFrame=pinnedBatch=null;feedback='';draw();};
  $('play').onclick=()=>{
    if((follow&&mode!=='replay')||playing){follow=playing=false;}
    else{follow=false;if(cursor>=events.at(-1)?.ms)seek(base());playing=true;lastTick=performance.now();}
    draw();
  };
  $('slider').oninput=e=>seek(base()+Number(e.target.value));
  $('slider').step='1';
  function seek(t){cursor=t;follow=playing=false;draw();}
  function chooseNode(target){
    const n=target.closest('[data-node]');if(n){node=n.dataset.node;feedback='';draw();}
  }
  $('map').onclick=e=>chooseNode(e.target);
  $('map').onkeydown=e=>{if(['Enter',' '].includes(e.key)){e.preventDefault();chooseNode(e.target);}};
  $('chartMode').onchange=()=>draw();
  $('prices').onpointermove=shared.selectPrice;
  $('prices').onclick=shared.selectPrice;
  $('batchPick').onchange=e=>{pinnedBatch=e.target.value||null;draw();};
  function pickMessage(e){
    if(!e)return;
    selectedFrame=e;draw();$('framesPanel').scrollIntoView({block:'nearest'});
  }
  document.addEventListener('click',async e=>{
    const b=e.target.closest('button');if(!b)return;
    if(b.hasAttribute('data-resume-live')){goLive();return;}
    if(b.dataset.time){seek(Number(b.dataset.time));return;}
    if(b.dataset.msg||b.dataset.frame){pickMessage(bySerial.get(Number(b.dataset.msg||b.dataset.frame)));return;}
    if(b.dataset.batch){const batch=s.order[Number(b.dataset.batch)-1];if(batch){pinnedBatch=batch.id;draw();$('txFlow').scrollIntoView({block:'nearest'});}return;}
    if(!b.dataset.action||busy||pendingVariant||!follow||mode!=='live'||!ready)return;
    const {action,target,value}=b.dataset;
    busy=true;feedback='';draw();
    try{
      await sendCommand({action,target,value:JSON.parse(value)});
      feedback='Команда применена';
    }catch(error){feedback=error.message;}finally{busy=false;draw();}
  });
  function inspector(){
    const ws=s.links[venue]!=='off', dbLink=s.links.db!=='off', app=s.services.aggregator;
    function latencySettings(key){
      if(mode!=='live')return '';
      const batch=key==='db'&&s.batchWriteDelay;
      const label=batch?'Задержка записи одного батча':key==='db'?'Задержка сети до БД':'Задержка соединения';
      const buttons=[0,200,2000,10000].map(ms=>ctl(ms===0?'Без задержки':ms<1000?ms+' мс':ms/1000+' с',batch?'write-delay':'link',key,ms,((batch?s.writeDelay:s.links[key])??0)===ms));
      return '<div><div class="sub">'+label+'</div><div class="latencies" role="group" aria-label="'+label+'">'+buttons.join('')+'</div></div>';
    }
    const linkSettings=(key,on)=>ctl(on?'Разорвать связь':'Восстановить связь','link',key,on?'off':0)+latencySettings(key);
    const service=(key,on)=>ctl(on?'Остановить':'Запустить','service',key,!on);
    let info='',facts='',controls='';
    switch(node){
      case 'ws':
        info=venue==='deribit'?'При обрыве WS биржа продолжает создавать сделки. Приложение может получить пропущенные номера через API истории.':'Управление доставкой кадров от биржи к приложению.';
        facts=fact('Канал WS',ws?'Подключён':'Разорван');controls=linkSettings(venue,ws);
        if(venue==='deribit')controls+=ctl('Проверить восстановление через SQL','verify-recovery',venue,null);
        break;
      case 'api':
        info='Запрос диапазона и ответ биржи можно открыть целиком.';
        facts=fact('Состояние API',!s.services[venue]?'Биржа остановлена':s.links[venue+'-rest']==='off'?'Связь разорвана':s.faults.history>cursor?'Сбой HTTP 503':'Включён')+fact('Запросов истории',s.requests)+(s.reply?frameLink(s.reply):'');
        controls=ctl('Отключить API на 12 с','fault',venue,'history')+linkSettings(venue+'-rest',s.links[venue+'-rest']!=='off');break;
      case 'exchange':
        facts=fact('Источник',venueName())+fact('Создано сделок',s.created);
        if(s.faults.duplicates>cursor)facts+=fact('Дубликаты','50% · ещё '+Math.ceil((s.faults.duplicates-cursor)/1000)+' с');
        controls=service(venue,s.services[venue])+ctl('Отправить 3 битых кадра','fault',venue,'malformed')+ctl('Дубликаты 50% на 12 с','fault',venue,'duplicates')+ctl('Оборвать WS-сессию','fault',venue,'disconnect')+ctl('Сбросить сбои биржи','fault',venue,'reset');break;
      case 'disk':
        info=s.variant==='staged'?'Каждый батч сохраняется на диск до первой команды. После третьего коммита приложение освобождает место.':'При проблемах с записью приложение сохраняет батчи на диск и повторяет их позже.';
        facts=fact('Батчей на диске',s.disk.size)+fact('Размер файлов по последнему событию',s.diskBytes==null?'—':number.format(s.diskBytes+s.deliveryBytes)+' Б')+fact('Последнее событие',titles[s.diskLast?.kind]);
        if(s.variant==='staged')facts+=fact('Ожидают карантина или позиции',s.delivery.size);
        if(s.blockedBatch)facts+=fact('Батч ждёт места',s.batches.has(s.blockedBatch)?'B'+s.batches.get(s.blockedBatch).n:s.blockedBatch);
        controls=ctl(s.full?'Восстановить место':'Имитировать переполнение','capacity','disk',!s.full);break;
      case 'sql':facts=fact('Сеть до БД',dbLink?'Включена':'Разорвана')+fact('PostgreSQL',s.db?'Работает':'Недоступна');controls=linkSettings('db',dbLink);break;
      case 'queue':facts=fact('Сообщений в RAM',s.depth);break;
      case 'batch':facts=fact('Собрано батчей',s.order.length);break;
      case 'writer':{
        info=s.variant==='staged'?'Писатель записывает сделки и передаёт файл фоновому обработчику. Если карантин недоступен, новые сделки продолжают записываться, пока хватает места на диске.':'Писатель пробует записать батч в PostgreSQL. При длительном сбое сохраняет батчи на диск и дочитывает их по порядку.';
        const steps=Object.values(s.writerSteps).sort((a,b)=>b.ms-a.ms);
        facts=steps.map(e=>{
          const batch=s.batches.get(e.data.batch);
          const label=writerSteps[e.kind][1];
          return batch?'<button class="action stamp" data-batch="'+batch.n+'">'+esc(label)+' · B'+batch.n+trailTime(e.ms)+'</button>':fact(label,e.data.batch);
        }).join('')||fact('Батчи','Ожидание событий');
        if(s.blockedBatch)facts+=fact('Ждёт места на диске',s.batches.has(s.blockedBatch)?'B'+s.batches.get(s.blockedBatch).n:s.blockedBatch);
        if(s.writeDelay)facts+=fact('Задержка записи батча',s.writeDelay+' мс');
        break;
      }
      case 'app':facts=fact('Состояние',app?'Работает':'Остановлено');controls=service('aggregator',app);break;
      case 'db':
        facts=fact('Карантин · все биржи',storedRows(s).rejected);
        if(venue==='deribit')facts+=fact('Подтверждено подряд · Deribit',s.sample.checkpoint)
          +fact('Открытых диапазонов Deribit · последний снимок БД',s.sample.tables?(s.sample.gaps?.length??0):null);
        if(venue==='alpha'){
          facts+=fact('Последний записанный trade_id · BTCUSDT',s.sample.binanceLast)
            +fact('Нижняя граница догрузки',s.sample.binanceFrom??(s.sample.tables?'Нет открытого диапазона':'—'))
            +'<p class="sub">При записи новых live-сделок последний trade_id может опережать сохранённую границу догрузки. <a href="/tests/Aggregator.IntegrationTests/Exchanges/BinanceCrashRecoveryTests.cs">Интеграционный тест Binance</a></p>';
        }
        controls=service('db',s.db)+latencySettings('db');break;
      default:{const table=node.slice(6);facts=fact('Строк в последнем снимке',s.sample.tables?.[table]);if(table==='provider_checkpoints'&&venue==='deribit')facts+=fact('Подтверждено подряд · Deribit',s.sample.checkpoint);}
    }
    if(['db','writer','sql'].includes(node) && s.db){
      const delay=s.links.db;
      const reason=!dbLink?'Канал SQL разорван.':delay*2>=s.dbTimeout*1000?
        'Задержка SQL '+delay/1000+' с в каждую сторону. Первый обмен занимает минимум '+delay*2/1000+' с при таймауте подключения '+s.dbTimeout+' с.':'';
      if(reason){
        facts+='<p class="control-notice">'+reason+' Для возобновления записи восстановите связь без задержки.</p>';
        if(node==='writer'||(!dbLink && node==='db'))controls+=ctl('Восстановить SQL без задержки','link','db',0);
      }
    }
    let notice='';
    if(controls&&mode==='live'){
      if(!follow)notice='<div class="control-notice"><span>Вы смотрите '+shared.format(Math.floor((cursor-base())/1000))+'. Команды доступны в реальном времени.</span><button class="action" data-resume-live>Вернуться к управлению</button></div>';
      else if(busy||!ready)notice='<p class="sub" role="status">'+(busy?'Выполняется команда…':'Стенд запускается…')+'</p>';
    }
    html('labInspectorFacts','<h3>'+esc(nodeNames[node]??node.slice(6))+'</h3>'+facts+(info?'<p class="sub">'+esc(info)+'</p>':''));
    html('labInspectorControls',notice+controls);
    $text('labInspectorFeedback',feedback);
  }
  function currentBatch(){
    const o=s.outage;
    const recovered=o?.verified?o.recovered.get(o.verified.data.trade_seq):o?.recovered.values().next().value;
    const row=recovered?s.rows.get(recovered.data.seq):null;
    const batchId=o?.verified?.data.batch??s.order[(row?.batch??0)-1];
    const linked=s.batches.get(batchId);
    return {recovered,linked,batch:(pinnedBatch&&s.batches.get(pinnedBatch))||s.order.at(-1)};
  }
  function recovery(){
    const o=s.outage;
    $('sequenceTrace').hidden=venue!=='deribit';
    if(venue!=='deribit')return;
    const {recovered,linked}=currentBatch();
    if(!o){
      html('sequenceTrace','<div class="seq-status"><strong>Поток Deribit</strong><span>Подтверждено подряд <b>'+esc(s.sample.checkpoint)+'</b></span></div><p class="sub">'+(mode==='live'?'Выберите WS на карте и нажмите «Разорвать связь», чтобы увидеть восстановление.':'До выбранного момента обрыв WS не зарегистрирован.')+'</p>');
      return;
    }
    let stored=0;
    for(const id of o.ids)if(s.rows.get(id)?.stored!=null)stored++;
    const summary='<dl class="recovery-metrics">'+recoveryMetric('Получено из истории',o.recovered.size,o.ids.size)
      +recoveryMetric('Записано в БД',stored,o.ids.size)+recoveryMetric('Подтверждено подряд · trade_seq',s.sample.checkpoint)+'</dl>';
    const trail=[moment(o.cut,'Обрыв WS')];
    if(recovered){
      trail.push(moment(recovered,'Сделка №'+recovered.data.seq+' из истории'));
      if(linked){
        trail.push('<button class="action stamp" data-batch="'+linked.n+'">Состав B'+linked.n+trailTime(linked.formed.ms)+'</button>');
        if(linked.append)trail.push(moment(linked.append,'B'+linked.n+' на диске'));
        if(linked.commit)trail.push(moment(linked.commit,'Батч подтверждён'));
      }
    }else if(o.ids.size)trail.push('<span>Ожидаем сделку из ответа на запрос диапазона</span>');
    if(o.verified){
      const {trade_seq,rows,checkpoint}=o.verified.data;
      trail.push(moment(o.verified,'SQL · сделка №'+trade_seq+' · строк '+rows+' · подтверждено до '+checkpoint));
    }
    html('sequenceTrace',summary+'<ol class="trail" aria-label="События восстановления"><li>'+trail.join('</li><li>')+'</li></ol>');
  }
  function renderBatch(){
    const {batch:b}=currentBatch();
    if(pinnedBatch&&!s.batches.has(pinnedBatch))pinnedBatch=null;
    const options=s.order.slice(-60);
    if(b&&!options.includes(b))options.unshift(b);
    if(document.activeElement!==$('batchPick')){
      html('batchPick','<option value="">Последний батч</option>'+options.slice().reverse().map(b=>'<option value="'+esc(b.id)+'">B'+b.n+' · '+seconds(b.formed.ms)+'</option>').join(''));
      $('batchPick').value=pinnedBatch??'';
    }
    if(!b){
      $text('txLegend','Ожидание первого батча');for(const id of ['txFlow','batchContents','batchWrites'])html(id,'');return;
    }
    const stages=s.variant==='staged'?Object.entries(stageNames):[['commit','Записать батч']];
    html('txLegend','<b>B'+b.n+'</b> · '+b.items.length+' сообщений · '+(b.release?'место на диске освобождено':b.append?'сохранён в дисковом буфере':b.commit?'запись завершена':'собран'));
    html('txFlow',stages.map(([k,title],i)=>{
      const event=k==='commit'?b.commit:b.stages[k];
      const desc=({Ticks:'ticks',Rejected:'rejected_ticks',Checkpoint:'provider_checkpoints',commit:s.variant==='unified'?'ingest_results · provider_checkpoints':'ticks · rejected_ticks · provider_checkpoints'})[k];
      return '<div class="tx '+(event?'ok':'')+'"><strong>'+title+'</strong><div class="tx-tables"><code>'+desc+'</code></div><small>COMMIT '+(i+1)+' · '+(event?seconds(event.ms):'ожидание')+'</small></div>';
    }).join(''));
    const items=b.items.map(item=>{
      const number=item.record?.tradeSequence??item.seq??item.record?.tradeId;
      return '<span class="message '+(item.rejection?'broken':'')+'">'+esc(number??'Кадр')+' · '+(item.rejection?'отклонено':'принято')+'</span>';
    });
    html('batchContents','<h3>Сообщения B'+b.n+'</h3><div class="messages">'+items.join('')+'</div>');
    const outcome=b.commit?.data.outcome;
    html('batchWrites','<h3>Результат записи</h3>'+(outcome?fact('Добавлено тиков',outcome.inserted)+fact('Дубликатов',outcome.duplicates)+fact('В карантине',outcome.quarantined):'<p class="sub">Ожидаем подтверждение</p>'));
  }
  function frames(){
    const frameList=$('frameList');
    const hold=follow && frameList.matches(':hover, :focus-within') && frameList.childElementCount &&
      frameList.dataset.venue===venue && frameList.dataset.run===(runId??'');
    const list=hold?Array.from(frameList.children,b=>bySerial.get(Number(b.dataset.msg))):s.frames.slice(-60).reverse();
    const e=selectedFrame?.ms<=cursor&&s.frames.includes(selectedFrame)?selectedFrame:list[0];
    if(e&&!list.includes(e))list.unshift(e);
    $text('framesCount',s.frames.length+' событий WS и REST');
    frameList.dataset.venue=venue;frameList.dataset.run=runId??'';
    while(frameList.childElementCount>list.length)frameList.lastElementChild.remove();
    list.forEach((msg,i)=>{
      let button=frameList.children[i];
      if(!button){button=document.createElement('button');button.innerHTML='<span></span><small></small>';frameList.append(button);}
      if(button.dataset.msg!==String(msg.serial) || !hold){
        button.dataset.msg=msg.serial;
        button.firstElementChild.textContent=titles[msg.kind];
        button.lastElementChild.textContent=seconds(msg.ms);
      }
      button.setAttribute('aria-pressed',String(msg===e));
    });
    if(!e){html('frameBody','<p class="sub">Ожидание первого сообщения</p>');return;}
    let payload=e.data.payload??e.data;
    try{if(typeof payload==='string')payload=JSON.parse(payload);}catch{/* Preserve malformed exchange messages verbatim. */}
    html('frameBody','<b>'+esc(titles[e.kind])+'</b> · '+seconds(e.ms)+'<pre>'+esc(typeof payload==='string'?payload:JSON.stringify(payload,null,2))+'</pre>');
  }
  function drawMap(){
    const ws=s.links[venue]!=='off',sql=s.links.db!=='off',exchange=s.services[venue],app=s.services.aggregator;
    const newest=s.order.at(-1);
    const apiDown=s.links[venue+'-rest']==='off';
    const delay=key=>typeof s.links[key]==='number'?s.links[key]/1000:0;
    const moveMap=new Map();
    for(let i=s.index-1;i>=0&&events[i].ms>=cursor-600;i--){
      const e=events[i],d=e.data;
      const b=d.batch?s.batches.get(d.batch):null;
      let route=null,label='';
      if(e.kind==='ws.received'&&d.provider===venues[venue].adapter){route='wire';label='WS';}
      if(e.kind==='history.request'&&d.provider===venues[venue].adapter){route='httpGet';label='GET';}
      if(e.kind==='history.response'&&d.provider===venues[venue].adapter){route='httpReply';label='HTTP '+Number(d.status);}
      if(b && writerSteps[e.kind]){
        [route,label]=writerSteps[e.kind];
        if(e.kind==='batch.formed'&&!moveMap.has('assemble'))
          moveMap.set('assemble',{route:'assemble',label:'Собран',batchId:b.n,frameKey:e.serial});
      }
      if(route&&!moveMap.has(route))moveMap.set(route,{route,label,ids:label,frameKey:e.serial,batchId:b?.n});
    }
    const status=(on,fallback='ok')=>on?fallback:'bad';
    const apiFault=s.faults.history>cursor;
    const detail={exchange:s.created+' сделок',api:!exchange?'Биржа остановлена':apiDown?'Связь разорвана':apiFault?'Сбой HTTP 503':s.reply?'Последний HTTP '+esc(s.historyCode):'Ожидание запроса',queue:esc(s.depth)+' сообщений',batch:newest?'Батч B'+newest.n:'Ожидает',db:s.db?'Доступна':'Нет связи',disk:(s.full?'Полон · ':s.blockedBatch?'Ждёт места · ':'')+s.disk.size+' батч.'};
    const tableRows=(tables[s.variant]??[]).map(table=>({table,label:table==='provider_checkpoints'&&venue==='deribit'&&s.sample.checkpoint!=null?'seq '+esc(s.sample.checkpoint):esc(s.sample.tables?.[table]),state:cursor-s.tableChanged[table]<1200?'changed':''}));
    const latest=Object.values(s.writerSteps).sort((a,b)=>b.serial-a.serial)[0];
    const lastBatch=s.batches.get(latest?.data.batch);
    detail.writer=lastBatch?'Последний · B'+lastBatch.n:'Ожидает батч';
    if(s.writeDelay)detail.db=s.db?'Батч · '+s.writeDelay/1000+' с':'Нет связи';
    const moves=Array.from(moveMap.values());
    const focus=document.activeElement?.dataset.node;
    shared.map({provider:venue,variant:s.variant,selected:node,detail,
      status:{exchange:status(exchange),api:status(exchange&&!apiDown&&!apiFault),queue:status(app,s.depth?'wait':'ok'),batch:status(app),writer:status(app),db:status(s.db),disk:status(!s.full,s.disk.size||s.blockedBatch?'wait':'ok')},
      app,db:s.db,exchange,ws,sql,wsDelay:delay(venue),sqlDelay:delay('db'),diskFull:s.full,moved:moves,transit:[],http:[],tables:tableRows,
      httpText:'<g class="zone" pointer-events="none"><text x="228" y="205">Запросов истории · '+s.requests+'</text></g>'});
    if(focus)document.querySelector('[data-node="'+CSS.escape(focus)+'"]')?.focus({preventScroll:true});
    const signature=moves.map(m=>m.frameKey).join(',');
    if(lastMap!==signature){animationStart=performance.now();lastMap=signature;}
    shared.animate(follow||playing?Math.min(1,(performance.now()-animationStart)/600):.68);
  }
  function timeline(){
    const start=base(),last=events.at(-1)?.ms??start,span=last-start||1;
    const pos=ms=>Math.max(0,Math.min(100,(ms-start)*100/span));
    const lanes={wsLane:[],appLane:[],sqlLane:[],dbLane:[],diskFullLane:[]};
    let dbOnline=true,writeDelay=0;
    for(const e of transitions){
      const d=e.data;
      if(e.kind==='control.applied'){
        let lane=null,bad=false,slow=false;
        if(d.action==='link'&&(d.target===venue||d.target==='db')){lane=d.target==='db'?'sqlLane':'wsLane';bad=d.value==='off';slow=Number(d.value)>0;}
        if(d.action==='capacity'){lane='diskFullLane';bad=d.value;}
        if(d.target==='db' && (d.action==='service'||d.action==='write-delay')){
          if(d.action==='service')dbOnline=d.value;else writeDelay=d.value;
          lane='dbLane';bad=!dbOnline;slow=writeDelay>0;
        }
        if(lane)lanes[lane].push([e.ms,bad?'#ff9498':slow?'#ffc673':'#89e8cc']);
      }
      if(d.name==='aggregator'&&e.kind.startsWith('service.'))lanes.appLane.push([e.ms,e.kind==='service.started'?'#89e8cc':'#ff9498']);
    }
    for(const [id,changes] of Object.entries(lanes)){
      let color='#89e8cc',p=0;const stops=[];
      for(const [ms,c] of changes){const next=pos(ms);stops.push(color+' '+p+'% '+next+'%');color=c;p=next;}
      stops.push(color+' '+p+'% 100%');
      $(id).style.background='linear-gradient(90deg,'+stops.join(',')+')';
      html(id,'<i class="marker" style="left:calc('+pos(cursor)+'% - 1px)"></i>');
    }
    $('slider').max=span;$('slider').value=cursor-start;
    const fmt=t=>shared.format(Math.floor(t/1000));
    html('ticks',[0,.25,.5,.75,1].map(f=>'<span>'+fmt(span*f)+'</span>').join(''));
    $text('clock',fmt(cursor-start)+' / '+fmt(span));$text('play',(follow&&mode!=='replay')||playing?'Ⅱ  Пауза':'▶  Пуск');
    $text('playstate',follow?(mode==='live'?'В реальном времени':'Последнее событие'):(playing?'Воспроизведение':'На паузе'));
  }
  function draw(){
    if(!events.length)return;
    if(follow)cursor=events.at(-1).ms;
    if(s.index>0 && events[s.index-1].ms>cursor)s=initial();
    while(s.index<events.length && events[s.index].ms<=cursor)apply(s,events[s.index++],venue,base());
    const switching=pendingVariant||switchingTo;
    $('scenario').disabled=mode!=='live'||!runId||!ready||busy||!!switching;
    if(s.variant)$('scenario').value=variants[switching]??s.variant;
    variantNote.hidden=mode!=='live'||!runId;
    variantNote.textContent=variantError||(switching?'Запускается новый прогон…':'Смена способа записи начнёт новый прогон с пустой БД.');
    $text('sourceName',venueName()+' · '+venues[venue].pair);
    $text('priceTitle','Цена сделки · '+venues[venue].pair);
    const rows=storedRows(s);
    const countSource=rows.fromCommits?'По событиям коммита старой записи':'По последнему SQL-снимку, примерно раз в 2 с';
    $('written').parentElement.title=$('rejected').parentElement.title=countSource;
    $text('created',s.created);$text('written',rows.written??'—');$text('rejected',rows.rejected??'—');
    $text('createdLabel','Создано · '+venueName());
    $text('queueDepth',s.depth??'—');
    timeline();drawMap();inspector();recovery();renderBatch();frames();
    shared.chart((cursor-base())/1000,Array.from(s.rows.values()).filter(r=>r.time>=(cursor-base())/1000-42||r.received>=(cursor-base())/1000-42||r.stored>=(cursor-base())/1000-42));
    const journal=s.journal.slice(-100).reverse();
    const line=e=>{
      const d=e.data, b=s.batches.get(d.batch);
      const label=esc(titles[e.kind]??e.kind);
      const subject=esc(d.stage?stageNames[d.stage]:d.seq??d.target??d.provider??d.name??'');
      let link='';
      if(b)link='<button class="action" data-batch="'+b.n+'">B'+b.n+'</button>';
      else if(e.kind==='history.request'||e.kind==='history.response')link='<button class="action" data-msg="'+e.serial+'">Сообщение</button>';
      return '<div class="log-row"><time>'+seconds(e.ms)+'</time><span>'+label+'</span><span>'+subject+'</span>'+link+'</div>';
    };
    html('log',journal.slice(0,4).map(line).join(''));html('fullLog',journal.map(line).join(''));$text('eventCount',s.journal.length+' событий');
  }
  const transitions=[];
  async function poll(){
    let delay=500;
    try{
      const response=await fetch('/events?after='+offset+(runId?'&run='+encodeURIComponent(runId):''));
      if(!response.ok)throw Error('HTTP '+response.status);
      const data=await response.json();
      const wasReady=ready;
      mode=data.mode;
      if(runId && runId!==data.runId){
        events=[];offset=0;s=initial();bySerial.clear();transitions.length=0;
        pinnedBatch=null;selectedFrame=null;pendingVariant=null;feedback='';variantError='';
        follow=true;playing=false;cursor=0;lastMap='';node='ws';
        shared.chart(0,[]);
      }
      runId=data.runId;switchingTo=data.switchingTo;
      const priorEnd=events.at(-1)?.ms??0;
      const fresh=data.events.map(e=>({...e,serial:++offset,ms:Date.parse(e.at)}));
      ready=data.ready && offset>=data.total;
      for(const e of fresh){
        bySerial.set(e.serial,e);
        if(e.kind==='control.applied'||e.kind.startsWith('service.'))transitions.push(e);
        events.push(e);
      }
      if(fresh.some((e,i)=>e.ms<(i?fresh[i-1].ms:priorEnd))){
        events.sort((a,b)=>a.ms-b.ms);transitions.sort((a,b)=>a.ms-b.ms);s=initial();
      }
      if(offset<data.total){
        delay=0;
        if(wasReady)draw();
        $text('playstate','Загрузка событий · '+number.format(offset)+' / '+number.format(data.total));
      }else if(fresh.length||wasReady!==ready||!lastMap)draw();
    }catch(error){$text('playstate','Ошибка чтения прогона · '+error.message);}
    setTimeout(poll,delay);
  }
  setInterval(()=>{
    const now=performance.now();
    if(playing&&events.length){cursor=Math.min(events.at(-1).ms,cursor+(now-lastTick)*Number($('speed').value));if(cursor===events.at(-1).ms)playing=false;draw();}
    else if(follow&&lastMap)shared.animate(Math.min(1,(now-animationStart)/600));
    lastTick=now;
  },80);
  $('provider').value=venue;$('speed').value='1';
  poll();
}
