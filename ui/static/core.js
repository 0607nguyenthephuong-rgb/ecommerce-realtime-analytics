/* Shared helpers, router and chart primitives. Pages register themselves in PAGES. */
const $=(s,r=document)=>r.querySelector(s);
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=(n,d=0)=>n==null||isNaN(n)?'–':Number(n).toLocaleString('vi-VN',{maximumFractionDigits:d,minimumFractionDigits:0});
const pct=(n,d=1)=>n==null||isNaN(n)?'–':fmt(n*100,d)+'%';
const hms=t=>new Date(t).toLocaleTimeString('vi-VN',{hour12:false});
const css=v=>getComputedStyle(document.documentElement).getPropertyValue(v).trim();
async function api(url,opt){
 const r=await fetch(url,opt);let b=null;try{b=await r.json()}catch(e){}
 if(!r.ok){const d=b&&b.detail;throw new Error(typeof d==='string'?d:d?JSON.stringify(d):'HTTP '+r.status)}
 return b}
const post=(u,body)=>api(u,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
function note(kind,html){return `<div class="note-box ${kind||''}">${html}</div>`}
function kpi(label,value,sub,delta){return `<div class="card kpi"><div class="lbl">${label}</div><div class="val">${value}</div><div class="note">${delta||''}${sub||''}</div></div>`}
function delta(cur,prev,badUp){if(!prev)return '';const x=(cur-prev)/prev*100;if(Math.abs(x)<0.5)return '<span class="mut">● 0% </span>';
 const up=x>0,bad=badUp?up:!up;return `<span class="${bad?'down':'up'}">${up?'▲':'▼'} ${fmt(Math.abs(x),1)}% </span>`}

/* ---- charts ---- */
function scale(v){const raw=Math.max(v,1e-9)/4,e=10**Math.floor(Math.log10(raw)),f=raw/e,s=([1,1.5,2,2.5,3,4,5,6,8,10].find(x=>x>=f-1e-9))*e;return{step:s,max:s*4}}
/* line/area chart. opts: points[{x,...}], lines[{k,color,name}], xf(x), yf(v,detail), mark:{x,label} */
function lineChart(el,opts){
 const {points:pts,lines,xf=x=>x,yf=v=>fmt(v),mark,area=true,ymin=0,xr}=opts;
 if(!pts.length){el.innerHTML='<div class="empty">Chưa có dữ liệu trong khoảng này</div>';return}
 const W=720,H=230,L=52,R=12,T=10,B=26,x0=xr?xr[0]:pts[0].x,x1=xr?xr[1]:pts.at(-1).x;
 const top=Math.max(...pts.flatMap(p=>lines.map(l=>p[l.k]||0)),ymin+1e-9),sc=scale(top-ymin);
 const X=x=>L+(x1===x0?.5:(x-x0)/(x1-x0))*(W-L-R),Y=v=>T+(1-(v-ymin)/sc.max)*(H-T-B);
 let g='';
 for(let i=0;i<=4;i++){const v=ymin+sc.step*i;g+=`<line x1="${L}" x2="${W-R}" y1="${Y(v)}" y2="${Y(v)}" stroke="var(--grid)"/><text x="${L-8}" y="${Y(v)+4}" text-anchor="end" font-size="11" fill="var(--mut)">${yf(v)}</text>`}
 for(let i=0;i<=4;i++){const x=x0+(x1-x0)*i/4;g+=`<text x="${X(x)}" y="${H-6}" text-anchor="${i==0?'start':i==4?'end':'middle'}" font-size="11" fill="var(--mut)">${xf(x)}</text>`}
 const path=l=>pts.map((p,i)=>(i?'L':'M')+X(p.x).toFixed(1)+','+Y(p[l.k]||0).toFixed(1)).join('');
 let body=lines.map(l=>(area?`<path d="${path(l)}L${X(x1)},${Y(ymin)}L${X(x0)},${Y(ymin)}Z" fill="${l.color}" opacity=".09"/>`:'')+`<path d="${path(l)}" fill="none" stroke="${l.color}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>`).join('');
 if(mark&&mark.x>=x0&&mark.x<=x1)body+=`<line x1="${X(mark.x)}" x2="${X(mark.x)}" y1="${T}" y2="${H-B}" stroke="var(--mut)" stroke-dasharray="4 3"/><text x="${X(mark.x)+4}" y="${T+11}" font-size="11" fill="var(--mut)">${esc(mark.label)}</text>`;
 const dots=pts.length<=60?lines.map(l=>pts.map(p=>`<circle cx="${X(p.x)}" cy="${Y(p[l.k]||0)}" r="2.5" fill="${l.color}" stroke="var(--surface)" stroke-width="1.5"/>`).join('')).join(''):'';
 el.classList.add('chart');
 el.innerHTML=`<svg viewBox="0 0 ${W} ${H}" role="img">${g}${body}${dots}<line class="cur" y1="${T}" y2="${H-B}" stroke="var(--mut)" stroke-dasharray="3" style="display:none"/></svg><div class="tip"></div>`;
 const svg=el.querySelector('svg'),cur=el.querySelector('.cur'),tip=el.querySelector('.tip');
 el.onmouseleave=()=>{window.__hover=false;cur.style.display=tip.style.display='none'};
 el.onmousemove=e=>{window.__hover=true;const r=svg.getBoundingClientRect(),px=(e.clientX-r.left)/r.width*W;
  let b=pts[0];for(const p of pts)if(Math.abs(X(p.x)-px)<Math.abs(X(b.x)-px))b=p;
  cur.setAttribute('x1',X(b.x));cur.setAttribute('x2',X(b.x));cur.style.display='';
  tip.innerHTML=`<b>${xf(b.x)}</b>`+lines.map(l=>`<div><i style="display:inline-block;width:8px;height:8px;border-radius:2px;background:${l.color};margin-right:6px"></i>${l.name}: ${yf(b[l.k]||0,true)}</div>`).join('');
  tip.style.display='block';const rr=el.getBoundingClientRect();tip.style.left=Math.min(e.clientX-rr.left+14,rr.width-tip.offsetWidth-4)+'px';tip.style.top='8px'}}
function legend(items){return `<div class="legend">${items.map(i=>`<span><i style="background:${i.color}"></i>${i.name}</span>`).join('')}</div>`}
/* horizontal bars. items[{label,value,color,text}] ; max optional */
function hbars(items,{max,fmtv=v=>fmt(v,3)}={}){
 const m=max||Math.max(...items.map(i=>i.value),1e-9);
 return `<div class="hb">${items.map(i=>`<div class="name" title="${esc(i.label)}">${esc(i.label)}</div><div class="track"><div class="fill" style="left:0;width:${Math.max(1,i.value/m*100)}%;background:${i.color||'var(--s1)'}"></div></div><div class="num">${i.text??fmtv(i.value)}</div>`).join('')}</div>`}
/* grouped bars: groups[{title,bars[{label,value,color}]}] */
function groupBars(groups,opts={}){
 const m=opts.max||Math.max(...groups.flatMap(g=>g.bars.map(b=>b.value)),1e-9);
 return groups.map(g=>`<div class="lbl2">${esc(g.title)}</div>${hbars(g.bars,{max:m,fmtv:opts.fmtv})}`).join('')}
/* diverging contribution bars */
function contribBars(list){
 const m=Math.max(...list.map(f=>Math.abs(f.contribution)),1e-9);
 return `<div class="contrib">${list.map(f=>{const w=Math.abs(f.contribution)/m*50;const pos=f.contribution>=0;
  return `<div title="giá trị đặc trưng = ${f.value}">${esc(f.feature)} <span class="mut">= ${fmt(f.value,2)}</span></div><div class="track"><div class="fill" style="${pos?`left:0`:`right:0`};width:${w}%;background:${pos?'var(--s1)':'var(--bad)'}"></div></div><div class="num ${pos?'':'down'}">${f.contribution>0?'+':''}${fmt(f.contribution,2)}</div>`}).join('')}</div>`}
function copyCmd(cmd){return `<code>${esc(cmd)}</code> <button class="sm" onclick="navigator.clipboard.writeText(this.dataset.c);this.textContent='đã chép'" data-c="${esc(cmd)}">chép</button>`}

/* ---- router ---- */
const PAGES={};let current=null,timer=null;
const META={overview:['Kiến trúc tổng quan','Dữ liệu đi từ nguồn giao dịch qua hai luồng xử lý đến người dùng cuối'],
 realtime:['Luồng 1 · Giao dịch và gian lận realtime','Kafka → Flink (cửa sổ 5 giây và nhận dạng mẫu CEP) → PostgreSQL'],
 reco:['Luồng 2 · Gợi ý sản phẩm','Hồ sơ dài hạn + phiên hiện tại → ứng viên → LightGBM xếp hạng → xác suất đã hiệu chuẩn'],
 model:['Mô hình và đánh giá','Kết quả huấn luyện và đánh giá trên dữ liệu chưa dùng khi train'],
 data:['Dữ liệu và lakehouse','Các tầng Bronze/Silver/Gold, gói đặc trưng và bảng phục vụ'],
 ops:['Vận hành','Trạng thái từng thành phần và cách bật']};
async function go(){
 const name=(location.hash.replace('#/','')||'overview').split('?')[0];
 const page=PAGES[name]||PAGES.overview;const key=PAGES[name]?name:'overview';
 clearInterval(timer);current=key;
 document.querySelectorAll('nav a.item').forEach(a=>a.classList.toggle('on',a.dataset.p===key));
 $('#title').textContent=META[key][0];$('#subtitle').textContent=META[key][1];
 $('#view').innerHTML='<div class="empty">Đang tải…</div>';
 try{await page.mount($('#view'))}catch(e){$('#view').innerHTML=note('err','Lỗi: '+esc(e.message))}
 if(page.refresh){let last=0,busy=false;timer=setInterval(()=>{const gap=typeof page.every==='function'?page.every():(page.every||3000);if(document.hidden||busy||Date.now()-last<gap)return;busy=true;last=Date.now();page.refresh().catch(()=>{}).finally(()=>{busy=false})},500)}
 $('#upd').textContent='';}
window.addEventListener('hashchange',go);
$('#theme').onclick=()=>{const r=document.documentElement,d=r.dataset.theme?r.dataset.theme=='dark':matchMedia('(prefers-color-scheme:dark)').matches;r.dataset.theme=d?'light':'dark';if(PAGES[current]&&PAGES[current].refresh)PAGES[current].refresh().catch(()=>{})};
const isMob=()=>matchMedia('(max-width:800px)').matches;
if(localStorage.getItem('navCollapsed')==='1')document.body.classList.add('nav-collapsed');
$('#nav-toggle').onclick=()=>{if(isMob()){document.body.classList.remove('nav-open')}else{const c=document.body.classList.toggle('nav-collapsed');localStorage.setItem('navCollapsed',c?'1':'0')}};
$('#mob-toggle').onclick=()=>document.body.classList.toggle('nav-open');
$('#nav-backdrop').onclick=()=>document.body.classList.remove('nav-open');
document.querySelectorAll('nav a.item').forEach(a=>a.addEventListener('click',()=>document.body.classList.remove('nav-open')));
window.addEventListener('load',go);
