import { existsSync, statSync, openSync, closeSync, readSync } from 'node:fs';
import { join } from 'node:path';
import { providers } from './stand.mjs';

// A cursor is a byte offset after a complete UTF-8 line. An interrupted last write is ignored.
export class Recording {
  offsets=new Map();
  events=[];
  constructor(dir) {this.dir=dir;}
  refresh() {
    const recent=[];
    for(const source of ['stand','aggregator',...providers]){
      const file=join(this.dir,source+'.ndjson');
      if(!existsSync(file))continue;
      const offset=this.offsets.get(source)??0;
      const remaining=statSync(file).size-offset;
      if(remaining<=0)continue;
      const fd=openSync(file,'r');
      try{
        const bytes=Buffer.alloc(remaining);
        const count=readSync(fd,bytes,0,remaining,offset);
        const end=bytes.subarray(0,count).lastIndexOf(10);
        if(end<0)continue;
        for(const line of bytes.subarray(0,end).toString('utf8').split('\n')){
          try{
            const event=JSON.parse(line);
            recent.push({...event,source});
          }catch{
            // Preserve valid lines after a writer was killed mid-event.
            recent.push({source,at:recent.at(-1)?.at??this.events.at(-1)?.at??statSync(file).mtime.toISOString(),
              kind:'trace.incomplete',data:{source,bytes:Buffer.byteLength(line)}});
          }
        }
        this.offsets.set(source,offset+end+1);
      }finally{closeSync(fd);}
    }
    recent.sort((a,b)=>Date.parse(a.at)-Date.parse(b.at));
    for(const e of recent)this.events.push(e);
    return this.events;
  }
}
