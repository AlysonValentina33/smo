/* SMO app — motor local: guarda tudo no aparelho (IndexedDB) e sincroniza com uma pasta do Google Drive.
   Expõe window.claude.use(...) com a mesma interface que o SMO já usava dentro do Claude. */
(function(){
'use strict';
window.SMO_LOCAL=true;
const CLIENT_ID='982827514128-dqm6ugrh3lheb4rp7jcit3lbt8jfg7a7.apps.googleusercontent.com';
const SC_DRIVE='https://www.googleapis.com/auth/drive.file',SC_FB='https://www.googleapis.com/auth/forms.body',SC_FR='https://www.googleapis.com/auth/forms.responses.readonly';
const SCOPES=[SC_DRIVE,SC_FB,SC_FR,'openid','email','profile'].join(' ');
const PASTA='SMO - Marcenaria Roberto',ARQ_DADOS='smo-dados.json',PASTA_ARQ='arquivos';

/* ---------- IndexedDB ---------- */
let dbp=null;
const idb=()=>dbp||(dbp=new Promise((res,rej)=>{const r=indexedDB.open('smo',1);r.onupgradeneeded=()=>{const d=r.result;d.createObjectStore('docs',{keyPath:'k'});d.createObjectStore('blobs',{keyPath:'id'});d.createObjectStore('meta',{keyPath:'k'})};r.onsuccess=()=>res(r.result);r.onerror=()=>rej(r.error)}));
const tx=(store,mode,fn)=>idb().then(d=>new Promise((res,rej)=>{const t=d.transaction(store,mode),s=t.objectStore(store),q=fn(s);t.oncomplete=()=>res(q&&q.result);t.onerror=()=>rej(t.error);t.onabort=()=>rej(t.error)}));
const getAll=s=>tx(s,'readonly',o=>o.getAll());
const put=(s,v)=>tx(s,'readwrite',o=>o.put(v));
const putMany=(s,vs)=>vs.length?tx(s,'readwrite',o=>{let q;for(const v of vs)q=o.put(v);return q}):Promise.resolve();
const getOne=(s,k)=>tx(s,'readonly',o=>o.get(k));
const delOne=(s,k)=>tx(s,'readwrite',o=>o.delete(k));
const meta=async k=>{const r=await getOne('meta',k).catch(()=>null);return r?r.v:undefined};
const setMeta=(k,v)=>put('meta',{k,v});

/* ---------- dados em memória ---------- */
const C=new Map();            // col -> Map(id -> rec)  rec={k,col,id,data,fts,del,dirty}
const subs=new Set();
const now=()=>Date.now();
const uidL=()=>Date.now().toString(36)+Math.random().toString(36).slice(2,9);
const clone=o=>o==null?o:JSON.parse(JSON.stringify(o));
const colMap=c=>{let m=C.get(c);if(!m){m=new Map();C.set(c,m)}return m};
let loaded=null;
function load(){return loaded||(loaded=getAll('docs').then(L=>{for(const r of L)colMap(r.col).set(r.id,r)}).catch(()=>{}))}
function snapOf(sub){const m=C.get(sub.col)||new Map(),docs=[];for(const r of m.values()){if(r.del&&!Object.keys(r.data||{}).length)continue;if(r.del)continue;const d=r.data||{};if(sub.w&&d[sub.w[0]]!==sub.w[2])continue;const dd=clone(d);docs.push({id:r.id,exists:true,data:()=>dd})}
  return{docs,metadata:{fromCache:false},size:docs.length,empty:!docs.length}}
let emitT=new Set(),emitQ=false;
function emit(col){emitT.add(col);if(emitQ)return;emitQ=true;queueMicrotask(()=>{emitQ=false;const cs=emitT;emitT=new Set();for(const s of subs)if(cs.has(s.col))try{s.cb(snapOf(s))}catch(e){console.error(e)}})}
function save(rec){rec.dirty=1;colMap(rec.col).set(rec.id,rec);put('docs',rec).catch(e=>console.error(e));emit(rec.col);Sync.agendar()}
function recOf(col,id){return colMap(col).get(id)||{k:col+'/'+id,col,id,data:{},fts:{},del:0,dirty:0}}
const DB={
  collection(col){const mk=w=>({
      where:(f,o,v)=>mk([f,o,v]),
      onSnapshot(cb,err){const s={col,w,cb};subs.add(s);load().then(()=>{if(subs.has(s))cb(snapOf(s))});return()=>subs.delete(s)},
      async get(){await load();return snapOf({col,w})},
      async add(data){await load();const id=uidL(),r=recOf(col,id),t=now();r.data=clone(data);r.fts={};for(const k in data)r.fts[k]=t;save(r);return{id}}});return mk(null)},
  doc(path){const i=path.indexOf('/'),col=path.slice(0,i),id=path.slice(i+1);return{
      async set(data){await load();const r=recOf(col,id),t=now();const ks=new Set([...Object.keys(r.data||{}),...Object.keys(data)]);r.data=clone(data);r.fts=r.fts||{};for(const k of ks)r.fts[k]=t;r.del=0;save(r)},
      async update(p){await load();const r=recOf(col,id),t=now();r.data={...(r.data||{}),...clone(p)};r.fts=r.fts||{};for(const k in p)r.fts[k]=t;save(r)},
      async delete(){await load();const r=recOf(col,id);r.del=now();r.data={};save(r)},
      async get(){await load();const r=colMap(col).get(id),ok=!!(r&&!r.del);const d=ok?clone(r.data):undefined;return{id,exists:ok,data:()=>d}}}}};
/* junção campo a campo: vale o mais recente */
function mergeRec(loc,rem){
  if(!loc)return{rec:{...rem,dirty:0},changed:true,needUp:false};
  const lf=loc.fts||{},rf=rem.fts||{},out={...loc,data:{...(loc.data||{})},fts:{...lf}};let changed=false,needUp=!!loc.dirty;
  const lmax=Math.max(0,...Object.values(lf)),rmax=Math.max(0,...Object.values(rf));
  if((rem.del||0)>Math.max(lmax,loc.del||0)){out.del=rem.del;out.data={};out.fts={};return{rec:out,changed:!loc.del,needUp:false}}
  if((loc.del||0)>rmax&&(loc.del||0)>=(rem.del||0)){return{rec:out,changed:false,needUp:loc.del!==rem.del}}
  out.del=0;
  for(const k of new Set([...Object.keys(lf),...Object.keys(rf)])){const a=lf[k]||0,b=rf[k]||0;
    if(b>a){changed=true;out.fts[k]=b;if(rem.data&&k in rem.data)out.data[k]=rem.data[k];else delete out.data[k]}
    else if(a>b)needUp=true}
  if(loc.del&&!out.del)changed=true;
  return{rec:out,changed,needUp}}

/* ---------- arquivos (fotos e vídeos) ---------- */
const ASSETS={
  async upload(blob,opts={}){const id='b'+uidL(),type=(opts&&opts.type)||blob.type||'application/octet-stream';await put('blobs',{id,blob,type,dirty:1,fid:null,em:now()});Sync.agendar();return{id}},
  async delete(id){try{await delOne('blobs',id)}catch(e){}}};

/* ---------- usuário ---------- */
const USER={async id(){return(await meta('eu'))?.id||'este-aparelho'},async profiles(ids){const m=(await meta('nomes'))||{},o={};for(const i of ids)o[i]={name:m[i]||''};return o}};

/* ---------- downloads ---------- */
const DOWNLOADS={async save({filename,data}){const b=data instanceof Blob?data:new Blob([data]),u=URL.createObjectURL(b),a=document.createElement('a');a.href=u;a.download=filename||'arquivo';document.body.appendChild(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(u),4000)}};

/* ---------- ditado (reconhecimento de voz do navegador) ---------- */
function mkDict(){const SR=window.SpeechRecognition||window.webkitSpeechRecognition;if(!SR)return null;let r=null;const L={p:[],f:[],s:[]},fire=(k,v)=>L[k].forEach(f=>{try{f(v)}catch(e){}});
  return{onPartial:f=>L.p.push(f),onFinal:f=>L.f.push(f),onState:f=>L.s.push(f),
    start(){return new Promise((res,rej)=>{try{r=new SR();r.lang='pt-BR';r.continuous=true;r.interimResults=true;
      r.onresult=e=>{let p='';for(let i=e.resultIndex;i<e.results.length;i++){const t=e.results[i][0].transcript;if(e.results[i].isFinal)fire('f',{text:t.trim()});else p+=t}fire('p',{text:p})};
      r.onerror=e=>{fire('s',{state:'idle',reason:e.error});if(e.error==='not-allowed')rej(Object.assign(new Error('mic'),{code:'not_granted'}))};
      r.onend=()=>fire('s',{state:'idle'});r.onstart=()=>{fire('s',{state:'listening'});res()};r.start()}catch(e){rej(e)}})},
    stop(){try{r&&r.stop()}catch(e){}return Promise.resolve()}}}

/* ---------- sincronização com o Google Drive ---------- */
const Sync={token:null,exp:0,tc:null,st:'',quando:0,rodando:false,t:null,erro:'',pend:0,
  agendar(){clearTimeout(this.t);this.t=setTimeout(()=>this.rodar(),4000);this.ui()},
  async pendentes(){let n=0;for(const m of C.values())for(const r of m.values())if(r.dirty)n++;try{n+=(await getAll('blobs')).filter(b=>b.dirty).length}catch(e){}this.pend=n;return n},
  ok(){return this.token&&now()<this.exp-60000},
  carregarGIS(){return window.google&&google.accounts?Promise.resolve():new Promise((res,rej)=>{if(!navigator.onLine)return rej(new Error('offline'));const s=document.createElement('script');s.src='https://accounts.google.com/gsi/client';s.onload=res;s.onerror=rej;document.head.appendChild(s)})},
  async conectar(interativo){if(this.ok())return true;if(!navigator.onLine){this.erro='Sem internet';this.ui();return false}
    try{await this.carregarGIS()}catch(e){this.erro='Não consegui falar com o Google';this.ui();return false}
    const eu=await meta('eu'),driveOk=!this.consent&&!!(await meta('driveok'));
    return new Promise(res=>{this.tc=google.accounts.oauth2.initTokenClient({client_id:CLIENT_ID,scope:SCOPES,hint:eu&&eu.id||undefined,
      callback:async r=>{if(r&&r.access_token&&!google.accounts.oauth2.hasGrantedAllScopes(r,SC_DRIVE,SC_FB,SC_FR)){this.token=null;this.consent=true;try{await setMeta('token',null);await setMeta('driveok',0)}catch(e){}this.erro='Faltou marcar as permissões do Google. Toque e marque todas as caixas (Drive e Formulários)';this.ui();res(false);return}if(r&&r.access_token){this.consent=false;await setMeta('driveok',1);this.token=r.access_token;this.exp=now()+(r.expires_in||3600)*1000;await setMeta('token',{t:this.token,exp:this.exp});this.erro='';this.perfil();res(true)}else{this.erro='Login do Google não concluído';this.ui();res(false)}},
      error_callback:e=>{this.erro=e&&e.type==='popup_closed'?'Login do Google cancelado':'Toque para entrar no Google';this.ui();res(false)}});
      try{this.tc.requestAccessToken({prompt:interativo?(driveOk?'':'consent'):'none'})}catch(e){res(false)}})},
  async perfil(){try{const r=await fetch('https://www.googleapis.com/oauth2/v3/userinfo',{headers:{Authorization:'Bearer '+this.token}});if(!r.ok)return;const p=await r.json();await setMeta('eu',{id:p.email,name:p.name||p.email});const m=(await meta('nomes'))||{};m[p.email]=p.name||p.email;await setMeta('nomes',m)}catch(e){}},
  async api(url,opt={}){const r=await fetch(url,{...opt,headers:{...(opt.headers||{}),Authorization:'Bearer '+this.token}});if(r.status===401){this.token=null;setMeta('token',null).catch(()=>{});throw Object.assign(new Error('auth'),{code:401})}if(r.status===403){const tx=await r.text();if(/insufficient|scope/i.test(tx)){this.token=null;this.consent=true;setMeta('token',null).catch(()=>{});setMeta('driveok',0).catch(()=>{});throw Object.assign(new Error('escopo'),{code:'escopo'})}throw new Error('Drive 403 '+tx.slice(0,200))}if(!r.ok)throw new Error('Drive '+r.status+' '+(await r.text()).slice(0,200));return r},
  async achar(nome,mime,pai){const q=["name='"+nome.replace(/'/g,"\\'")+"'","trashed=false"];if(mime)q.push("mimeType='"+mime+"'");if(pai)q.push("'"+pai+"' in parents");
    const r=await(await this.api('https://www.googleapis.com/drive/v3/files?spaces=drive&fields=files(id,name,modifiedTime,headRevisionId)&q='+encodeURIComponent(q.join(' and ')))).json();return(r.files||[])[0]||null},
  async pasta(nome,pai){const F='application/vnd.google-apps.folder';let f=await this.achar(nome,F,pai);if(f)return f.id;
    f=await(await this.api('https://www.googleapis.com/drive/v3/files?fields=id',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:nome,mimeType:F,parents:pai?[pai]:undefined})})).json();return f.id},
  async subir(meta,blob,fid){const b='smo'+uidL(),m=JSON.stringify(meta),head='--'+b+'\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n'+m+'\r\n--'+b+'\r\nContent-Type: '+(blob.type||'application/octet-stream')+'\r\n\r\n',body=new Blob([head,blob,'\r\n--'+b+'--']);
    const url=fid?'https://www.googleapis.com/upload/drive/v3/files/'+fid+'?uploadType=multipart&fields=id,modifiedTime':'https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,modifiedTime';
    return(await this.api(url,{method:fid?'PATCH':'POST',headers:{'Content-Type':'multipart/related; boundary='+b},body})).json()},
  async rodar(interativo){if(this.rodando)return;await this.pendentes();if(!navigator.onLine){this.ui();return}
    if(!this.ok()){const t=await meta('token');if(t&&t.t&&now()<t.exp-60000){try{const r=await fetch('https://oauth2.googleapis.com/tokeninfo?access_token='+encodeURIComponent(t.t));const j=r.ok?await r.json():null;if(j&&/drive\.file/.test(j.scope||'')&&/forms\.body/.test(j.scope||'')&&/forms\.responses/.test(j.scope||'')){this.token=t.t;this.exp=t.exp}else{await setMeta('token',null);if(j)this.consent=true}}catch(e){this.token=t.t;this.exp=t.exp}}}
    if(!this.ok()&&!(interativo&&await this.conectar(true))){this.ui();return}
    this.rodando=true;this.erro='';this.ui();
    try{const raiz=await this.pasta(PASTA),parq=await this.pasta(PASTA_ARQ,raiz);await setMeta('pastas',{raiz,parq});
      for(let tent=0;tent<3;tent++){
        let f=await this.achar(ARQ_DADOS,null,raiz),rem={docs:{},blobs:{}};
        if(f){rem=await(await this.api('https://www.googleapis.com/drive/v3/files/'+f.id+'?alt=media')).json().catch(()=>({docs:{},blobs:{}}));rem.docs=rem.docs||{};rem.blobs=rem.blobs||{}}
        /* 1) traz o que mudou nos outros aparelhos */
        const mud=[],cols=new Set();let precisaSubir=!f;
        for(const k in rem.docs){const rr=rem.docs[k],i=k.indexOf('/'),col=k.slice(0,i),id=k.slice(i+1),loc=colMap(col).get(id);const m=mergeRec(loc,{k,col,id,data:rr.data||{},fts:rr.fts||{},del:rr.del||0});
          if(m.changed){m.rec.dirty=m.needUp?1:0;colMap(col).set(id,m.rec);mud.push(m.rec);cols.add(col)}if(m.needUp)precisaSubir=true}
        for(const m of C.values())for(const r of m.values())if(r.dirty||!rem.docs[r.k])precisaSubir=true;
        await putMany('docs',mud);cols.forEach(emit);
        /* 2) sobe fotos e vídeos novos */
        const bl=await getAll('blobs');const mapa={...rem.blobs};
        for(const b of bl){if(b.dirty){const r=await this.subir({name:b.id,parents:[parq]},new Blob([b.blob],{type:b.type}));b.fid=r.id;b.dirty=0;await put('blobs',b);mapa[b.id]=r.id;precisaSubir=true}else if(b.fid&&!mapa[b.id]){mapa[b.id]=b.fid;precisaSubir=true}}
        await setMeta('blobmap',mapa);
        if(!precisaSubir)break;
        /* 3) sobe o estado juntado */
        const out={versao:1,atualizado:new Date().toISOString(),docs:{},blobs:mapa};
        for(const m of C.values())for(const r of m.values())out.docs[r.k]={data:r.del?{}:r.data,fts:r.fts||{},del:r.del||0};
        if(f){const f2=await this.achar(ARQ_DADOS,null,raiz);if(f2&&f2.modifiedTime!==f.modifiedTime)continue}
        await this.subir({name:ARQ_DADOS,parents:f?undefined:[raiz],mimeType:'application/json'},new Blob([JSON.stringify(out)],{type:'application/json'}),f&&f.id);
        const lim=[];for(const m of C.values())for(const r of m.values())if(r.dirty){r.dirty=0;lim.push(r)}await putMany('docs',lim);break}
      this.quando=now();await setMeta('ultimaSync',this.quando)}
    catch(e){console.error(e);this.erro=e.code===401?'Toque para entrar no Google':e.code==='escopo'?'Faltou marcar as permissões do Google. Toque e marque todas as caixas (Drive e Formulários)':'Erro ao sincronizar: '+(e.message||e)}
    finally{this.rodando=false;await this.pendentes();this.ui()}},
  ui(){const b=document.getElementById('syncB');if(!b)return;const n=this.pend,on=navigator.onLine;let t,c;
    if(this.rodando){t='☁ Sincronizando…';c='env'}
    else if(!on){t='Sem internet'+(n?' · '+n+' alteraç'+(n===1?'ão guardada':'ões guardadas')+' no aparelho':' · tudo fica guardado no aparelho');c='off'}
    else if(this.erro){t='☁ '+this.erro+(n?' · '+n+' pendente'+(n===1?'':'s'):'');c='err'}
    else if(!this.ok()&&!this.quando){t='☁ Toque para conectar ao Google Drive';c='err'}
    else if(n){t='☁ '+n+' alteraç'+(n===1?'ão':'ões')+' aguardando envio';c='env'}
    else{t='☁ Sincronizado'+(this.quando?' às '+new Date(this.quando).toLocaleTimeString('pt-BR',{hour:'2-digit',minute:'2-digit'}):'');c='ok'}
    b.textContent=t;b.className='syncb '+c}};
window.SMO_SYNC=Sync;

/* ---------- importação do SMO do Claude ---------- */
async function importar(file){const txt=await file.text();let j;try{j=JSON.parse(txt)}catch(e){alertar('Arquivo inválido.');return}
  await load();const t=now();let nd=0,nb=0;const cols=new Set(),recs=[];
  const docs=j.docs&&!Array.isArray(j.docs)&&!j.obras?j.docs:{obras:j.obras,itens:j.itens,ambs:j.ambs,hist:j.hist};
  for(const col of Object.keys(docs)){for(const d of docs[col]||[]){if(!d||!d.id||!d.data)continue;const r=recOf(col,d.id);if(Object.keys(r.data||{}).length&&!r.del)continue;r.data=clone(d.data);r.fts={};for(const k in r.data)r.fts[k]=t;r.del=0;r.dirty=1;colMap(col).set(d.id,r);recs.push(r);cols.add(col);nd++}}
  await putMany('docs',recs);
  for(const[id,u] of Object.entries(j.blobs||{})){if(typeof u!=='string'||!u.startsWith('data:'))continue;const bl=await(await fetch(u)).blob();await put('blobs',{id,blob:bl,type:bl.type,dirty:1,fid:null,em:t});nb++}
  cols.forEach(emit);Sync.agendar();alertar('Importado: '+nd+' registros e '+nb+' fotos/vídeos. Eles vão subir para o Drive na próxima sincronização.')}
function alertar(t){const n=document.getElementById('noteTx');if(n&&window.note)window.note(t);else{const d=document.getElementById('syncM');if(d){d.textContent=t;d.hidden=false;setTimeout(()=>d.hidden=true,6000)}}}

/* ---------- interface da sincronização ---------- */
function montarUI(){if(document.getElementById('syncB'))return;
  const b=document.createElement('button');b.type='button';b.id='syncB';b.className='syncb';b.onclick=()=>abrirMenu();document.body.appendChild(b);
  const m=document.createElement('div');m.id='syncMenu';m.hidden=true;m.innerHTML='<div class="smw"><b>Google Drive e dados</b><p id="smEu"></p><button type="button" data-a="sync">Sincronizar agora</button><button type="button" data-a="imp">Importar dados do SMO do Claude…</button><button type="button" data-a="fechar" class="sec">Fechar</button><input type="file" id="smImp" accept=".json,application/json" hidden></div>';document.body.appendChild(m);
  const msg=document.createElement('div');msg.id='syncM';msg.hidden=true;msg.className='syncb ok';msg.style.bottom='64px';document.body.appendChild(msg);
  m.addEventListener('click',e=>{const a=e.target.closest('[data-a]');if(e.target===m||a&&a.dataset.a==='fechar'){m.hidden=true;return}if(!a)return;if(a.dataset.a==='sync'){m.hidden=true;Sync.rodar(true)}if(a.dataset.a==='imp')document.getElementById('smImp').click()});
  document.getElementById('smImp').onchange=e=>{const f=e.target.files[0];e.target.value='';m.hidden=true;if(f)importar(f)};
  const st=document.createElement('style');st.textContent='.syncb{position:fixed;left:12px;bottom:12px;z-index:95;padding:9px 14px;border-radius:20px;border:0;font:700 13px Inter,system-ui,sans-serif;box-shadow:0 3px 12px rgba(0,0,0,.2);cursor:pointer;max-width:calc(100% - 24px);text-align:left}.syncb.ok{background:#E8F5E9;color:#1B5E20}.syncb.env{background:#E3F2FD;color:#0D47A1}.syncb.off{background:#3A2A17;color:#FDF0E1}.syncb.err{background:#FDF0E1;color:#A8510A;outline:2px solid #F08A1D}#syncMenu{position:fixed;inset:0;z-index:96;background:rgba(0,0,0,.35);display:grid;place-items:center}#syncMenu[hidden]{display:none}.smw{background:#fff;color:#1C1B19;border-radius:14px;padding:18px;width:min(360px,92vw);display:grid;gap:10px;font-family:Inter,system-ui,sans-serif}.smw p{margin:0;color:#67655F;font-size:14px}.smw button{min-height:48px;border-radius:10px;border:0;background:#F08A1D;color:#1C1B19;font:800 15px Inter,sans-serif;cursor:pointer}.smw button.sec{background:#F6F5F3}';document.head.appendChild(st);
  Sync.ui()}
async function abrirMenu(){const m=document.getElementById('syncMenu'),eu=await meta('eu'),u=await meta('ultimaSync');document.getElementById('smEu').textContent=(eu?'Conta: '+eu.id+'. ':'Nenhuma conta do Google conectada ainda. ')+(u?'Última sincronização: '+new Date(u).toLocaleString('pt-BR')+'.':'');m.hidden=false}

/* ---------- inicialização ---------- */
window.claude={use:async n=>{await load();
  if(n==='db')return DB;if(n==='assets')return ASSETS;if(n==='user')return USER;if(n==='downloads')return DOWNLOADS;if(n==='dictation')return mkDict();return null}};
document.addEventListener('DOMContentLoaded',()=>{montarUI();Sync.pendentes().then(()=>Sync.ui());meta('ultimaSync').then(u=>{if(u){Sync.quando=u;Sync.ui()}});if(navigator.onLine)Sync.carregarGIS().catch(()=>{});setTimeout(()=>Sync.rodar(false),1500)});
addEventListener('online',()=>{Sync.ui();Sync.rodar(false)});addEventListener('offline',()=>Sync.ui());
setInterval(()=>{if(navigator.onLine&&!Sync.rodando)Sync.pendentes().then(n=>{if(n||now()-Sync.quando>120000)Sync.rodar(false)})},60000);
if('serviceWorker' in navigator)addEventListener('load',()=>{let recar=false;navigator.serviceWorker.addEventListener('controllerchange',()=>{if(recar)return;recar=true;location.reload()});
  const aviso=w=>{if(!w||document.getElementById('smoUpd'))return;const b=document.createElement('button');b.id='smoUpd';b.className='syncb env';b.style.cssText='left:auto;right:12px;z-index:99999';b.textContent='Nova versão do SMO · toque para atualizar';b.onclick=()=>{b.textContent='Atualizando…';w.postMessage('skip');setTimeout(()=>{if(!recar){recar=true;location.reload()}},4000)};document.body.appendChild(b)};
  navigator.serviceWorker.register('sw.js',{updateViaCache:'none'}).then(r=>{if(r.waiting&&navigator.serviceWorker.controller)aviso(r.waiting);
    r.addEventListener('updatefound',()=>{const w=r.installing;w&&w.addEventListener('statechange',()=>{if(w.state==='installed'&&navigator.serviceWorker.controller)aviso(w)})});
    const chk=()=>r.update().catch(()=>{});addEventListener('focus',chk);document.addEventListener('visibilitychange',()=>{if(!document.hidden)chk()});setInterval(chk,30*60*1000)}).catch(()=>{})});
})();
