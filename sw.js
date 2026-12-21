/* SMO app — service worker: guarda o app no aparelho para abrir sem internet e entrega fotos/vídeos guardados localmente */
const VERSAO='20261221165534';
const CACHE='smo-'+VERSAO;
const ARQS=['./','index.html','local.js','manifest.webmanifest','logo.png','icon-192.png','icon-512.png','jspdf.umd.min.js'];
const EXTRA=['https://cdnjs.cloudflare.com/ajax/libs/three.js/r128/three.min.js'];
self.addEventListener('install',e=>{e.waitUntil(caches.open(CACHE).then(async c=>{await c.addAll(ARQS.map(u=>new Request(u,{cache:'reload'})));for(const u of EXTRA){try{await c.add(new Request(u,{mode:'no-cors'}))}catch(x){}}}))});
self.addEventListener('activate',e=>{e.waitUntil(caches.keys().then(ks=>Promise.all(ks.filter(k=>k.startsWith('smo-')&&k!==CACHE).map(k=>caches.delete(k)))).then(()=>self.clients.claim()))});
self.addEventListener('message',e=>{if(e.data==='skip')self.skipWaiting()});
const idb=()=>new Promise((res,rej)=>{const r=indexedDB.open('smo',1);r.onupgradeneeded=()=>{const d=r.result;d.createObjectStore('docs',{keyPath:'k'});d.createObjectStore('blobs',{keyPath:'id'});d.createObjectStore('meta',{keyPath:'k'})};r.onsuccess=()=>res(r.result);r.onerror=()=>rej(r.error)});
const get=(s,k)=>idb().then(d=>new Promise((res,rej)=>{const q=d.transaction(s).objectStore(s).get(k);q.onsuccess=()=>res(q.result);q.onerror=()=>rej(q.error)}));
const put=(s,v)=>idb().then(d=>new Promise((res,rej)=>{const t=d.transaction(s,'readwrite');t.objectStore(s).put(v);t.oncomplete=res;t.onerror=()=>rej(t.error)}));
async function blob(id,req){
  let b=await get('blobs',id).catch(()=>null);
  if(!b){const mapa=(await get('meta','blobmap').catch(()=>null)||{}).v||{},tk=(await get('meta','token').catch(()=>null)||{}).v,fid=mapa[id];
    if(fid&&tk&&tk.t){try{const r=await fetch('https://www.googleapis.com/drive/v3/files/'+fid+'?alt=media',{headers:{Authorization:'Bearer '+tk.t}});if(r.ok){const bl=await r.blob();b={id,blob:bl,type:bl.type,dirty:0,fid,em:Date.now()};await put('blobs',b)}}catch(e){}}}
  if(!b)return new Response('',{status:404});
  const bl=b.blob,tipo=b.type||bl.type||'application/octet-stream',rg=req.headers.get('range');
  if(rg){const m=/bytes=(\d+)-(\d*)/.exec(rg);if(m){const ini=+m[1],fim=m[2]?+m[2]:bl.size-1;return new Response(bl.slice(ini,fim+1),{status:206,headers:{'Content-Type':tipo,'Content-Range':'bytes '+ini+'-'+fim+'/'+bl.size,'Accept-Ranges':'bytes','Content-Length':String(fim-ini+1)}})}}
  return new Response(bl,{headers:{'Content-Type':tipo,'Content-Length':String(bl.size),'Accept-Ranges':'bytes'}})}
self.addEventListener('fetch',e=>{const u=new URL(e.request.url);
  const i=u.pathname.indexOf('/_blob/');if(u.origin===location.origin&&i>=0){e.respondWith(blob(decodeURIComponent(u.pathname.slice(i+7)),e.request));return}
  if(e.request.method!=='GET')return;
  if(u.origin===location.origin||EXTRA.includes(e.request.url)){
    e.respondWith(caches.match(e.request,{ignoreSearch:true}).then(r=>r||fetch(e.request).then(res=>{if(res&&(res.ok||res.type==='opaque')){const cp=res.clone();caches.open(CACHE).then(c=>c.put(e.request,cp))}return res}).catch(()=>caches.match('index.html'))))}});
