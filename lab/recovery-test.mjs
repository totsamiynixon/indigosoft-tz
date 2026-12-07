import { setTimeout as sleep } from 'node:timers/promises';
import assert from 'node:assert/strict';
import { until,schemas } from './stand.mjs';

// Drive the real WS link; acceptance requires an actual range reply, the same trade in a committed
// batch and an independent read through PostgreSQL. No synthetic time or fixtures.
export async function verifyWsRecovery(stand, recording) {
  const schema=schemas[stand.variant], provider='deribit-btc-perpetual';
  const ws = stand.links.deribit.state;
  if (!ws.online || !stand.links['deribit-rest'].state.online || !stand.links.db.state.online ||
      !stand.dbRunning || !stand.children.has('aggregator') || !stand.children.has('deribit'))
    throw Error('Для проверки включите Deribit, агрегатор, PostgreSQL и их соединения.');
  const originalDelay = ws.delay;
  const checkpoint=async()=>Number(await stand.sql("select seq from "+schema+".provider_checkpoints where provider_id='deribit-btc-perpetual'"));
  const before=await until(async()=>await checkpoint()||false);
  const offset=recording.refresh().length;
  stand.event('test.step',{label:'Разрыв WS Deribit',before});
  await stand.control({action:'link',target:'deribit',value:'off'});
  const disconnectedAt=Date.now();
  let row, reconnectedAt;
  try {
    await sleep(3500);
  } finally { reconnectedAt=Date.now(); await stand.control({action:'link',target:'deribit',value:originalDelay}); }
  const confirmed=await until(async()=>{
    const events=recording.refresh().slice(offset);
    const replies=events.filter(e=>e.kind==='history.response' && e.data.provider===provider && e.data.status===200 && e.data.path.includes('start_seq='));
    const commits=events.filter(e=>e.kind==='db.committed');
    for(const reply of replies){
      for(const trade of JSON.parse(reply.data.payload).result.trades){
        const duringOutage=events.some(e=>e.kind==='exchange.trades' && e.source==='deribit'
          && Date.parse(e.at)>=disconnectedAt && Date.parse(e.at)<reconnectedAt
          && e.data.records.some(r=>r.tradeSequence===trade.trade_seq));
        const recovered=events.some(e=>e.kind==='history.recovered' && e.data.seq===trade.trade_seq);
        if(trade.trade_seq<=before || !duringOutage || !recovered)continue;
        const commit=commits.find(c=>c.data.records.some(r=>r.providerId===provider && r.tradeSequence===trade.trade_seq));
        if(commit) {row=trade;return commit.data.batch;}
      }
    }
  },75000);
  const seq=row.trade_seq;
  assert.ok(Number.isSafeInteger(seq));
  await until(async()=>await checkpoint()>=seq);
  const count=await stand.sql("select count(*) from "+schema+".ticks where provider_id='deribit-btc-perpetual' and trade_seq="+seq);
  assert.equal(count,'1');
  stand.event('test.passed',{trade_seq:seq,batch:confirmed,checkpoint:await checkpoint(),rows:Number(count)});
}

export async function verifyRecovery(stand, recording) {
  await verifyWsRecovery(stand, recording);
  const schema=schemas[stand.variant];
  const checkpoint=async()=>Number(await stand.sql("select seq from "+schema+".provider_checkpoints where provider_id='deribit-btc-perpetual'"));
  if(stand.variant!=='Staged'){
    // Atomic stores can write directly to PostgreSQL even while a new disk reservation is refused.
    const offset=recording.refresh().length;
    await stand.control({action:'service',target:'db',value:false});
    let blocked, buffered;
    try{
      buffered=await until(()=>{
        const appends=recording.refresh().slice(offset).filter(e=>e.kind==='disk.append');
        const batches=new Set(appends.map(e=>e.data.batch));
        return batches.size>=3 && appends.at(-1).data.totalBytes>64*1024 && batches;
      },90000);
      stand.event('test.passed',{case:'offline-spool',batches:buffered.size,
        bytes:recording.refresh().slice(offset).findLast(e=>e.kind==='disk.append').data.totalBytes});
      await stand.control({action:'capacity',target:'disk',value:true});
      blocked=await until(()=>recording.refresh().slice(offset).find(e=>e.kind==='disk.full')?.data.batch);
    }finally{await stand.control({action:'service',target:'db',value:true});}
    try{
      const committed=await until(()=>recording.refresh().slice(offset).find(e=>e.kind==='db.committed'&&e.data.batch===blocked),90000);
      const tick=committed.data.records[0];
      assert.ok(tick);
      const afterCommit=recording.refresh().indexOf(committed)+1;
      const events=recording.refresh().slice(offset);
      for(const batch of buffered){
        const replay=events.filter(e=>e.data.batch===batch).map(e=>e.kind);
        const read=replay.indexOf('disk.read',replay.indexOf('disk.append')+1);
        const write=replay.indexOf('db.attempt',read+1);
        const commit=replay.indexOf('db.committed',write+1);
        assert.ok(read>=0 && write>read && commit>write && replay.indexOf('disk.release',commit+1)>commit,
          'buffered batch '+batch+' read, committed and released');
      }
      await until(()=>recording.refresh().slice(afterCommit).some(e=>e.kind==='db.committed'&&e.data.batch!==blocked),15000);
      const key=Buffer.from(tick.tradeId).toString('hex');
      const source=Buffer.from(tick.providerId).toString('hex');
      assert.equal(await stand.sql("select count(*) from "+schema+".ticks where provider_id=convert_from(decode('"+source+"','hex'),'UTF8') and trade_id=convert_from(decode('"+key+"','hex'),'UTF8')"),'1');
      stand.event('test.passed',{case:'database-restored-disk-full',batch:blocked,rows:1});
    }finally{await stand.control({action:'capacity',target:'disk',value:false});}
  }

  // A running container and a healthy HTTP process alone do not prove that writes resumed.
  for (const [action,target,stop,start] of [['link','db','off',0],['service','db',false,true],['service','aggregator',false,true]]) {
    stand.event('test.step',{label:'Остановка и восстановление: '+action+' '+target});
    await stand.control({action,target,value:stop});
    const stoppedAt=Date.now();
    const from=recording.refresh().length;
    let missingSeq;
    try {
      missingSeq=await until(()=>recording.refresh().slice(from)
        .find(e=>e.source==='deribit' && e.kind==='exchange.trades' && Date.parse(e.at)>=stoppedAt)?.data.records[0]?.tradeSequence);
    } finally {
      await stand.control({action,target,value:start});
    }
    await until(async()=>await checkpoint()>=missingSeq,90000);
    assert.equal(await stand.sql("select count(*) from "+schema+".ticks where provider_id='deribit-btc-perpetual' and trade_seq="+missingSeq),'1');
    stand.event('test.passed',{action,target,trade_seq:missingSeq,checkpoint:await checkpoint()});
  }

  for(const ms of [2000,10000]){
    await stand.control({action:'write-delay',target:'db',value:ms});
    try{
      if(ms===2000){
        await stand.control({action:'service',target:'db',value:false});
        await stand.control({action:'service',target:'db',value:true});
      }
      const from=recording.refresh().length;
      const before=Number(await stand.sql('select count(*) from '+schema+'.ticks'));
      const committed=await until(()=>{
        const formed=new Map(),durations=[];
        for(const e of recording.refresh().slice(from)){
          if(e.kind==='batch.formed')formed.set(e.data.batch,Date.parse(e.at));
          if(e.kind==='db.committed' && formed.has(e.data.batch))
            durations.push(Date.parse(e.at)-formed.get(e.data.batch));
        }
        return durations.length>=2 && durations;
      },75000);
      assert.ok(committed.every(elapsed=>elapsed>=ms-1),'each new batch incurs the selected write delay');
      const after=Number(await stand.sql('select count(*) from '+schema+'.ticks'));
      assert.ok(after>before);
      stand.event('test.passed',{case:'slow-batch-write',ms,commits:committed.length,ticksAdded:after-before});
    }finally{await stand.control({action:'write-delay',target:'db',value:0});}
  }
}
