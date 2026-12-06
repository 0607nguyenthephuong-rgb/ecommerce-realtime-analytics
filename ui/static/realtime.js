/* Flow 1: payments and fraud, with buttons that feed the pipeline. */
PAGES.realtime={
 every(){return this.running?1000:2000},
 async mount(el){
  el.innerHTML=`<div class="card"><h2>Mô phỏng giao dịch</h2>
   <div class="hint">Lập bảng giao dịch, chỉnh tay nếu muốn, rồi bấm Mô phỏng. Mỗi dòng được ghi vào Oracle và đi qua outbox, Kafka, Flink; kết quả hiện ở các biểu đồ sau vài giây.</div>
   <div class="row"><label class="small">Số giao dịch <input id="n" type="number" min="1" max="9999" value="10" style="width:84px"></label>
    <label class="small" title="Khoảng cách trung bình giữa hai giao dịch (0 = dồn hết ngay)">Trung bình cách nhau <input id="gap" type="number" min="0" max="60" step="0.5" value="1.5" style="width:64px"> giây</label>
    <label class="small">Nhịp <select id="pace"><option value="natural">Tự nhiên (ngẫu nhiên)</option><option value="bursty">Theo đợt (lúc dồn dập, lúc vắng)</option><option value="fixed">Đều nhau</option></select></label>
    <button id="b_gen">Tạo giao dịch</button><button id="b_cc" title="Thêm 5 dòng: 1 lượt xem, 3 giao dịch bị từ chối, 1 giao dịch được duyệt của cùng một người dùng">+ Chuỗi card-testing</button>
    <button id="b_add">+ Thêm dòng</button><div class="spacer grow"></div>
    <label class="small" title="Phát nhanh hơn các số giây trong bảng, không cần tạo lại bảng">Tốc độ <select id="speed"><option value="1">×1</option><option value="2">×2</option><option value="5">×5</option><option value="10">×10</option><option value="50">×50</option><option value="200">×200</option></select></label><span id="job" class="small"></span><button id="b_stop" class="danger" style="display:none">■ Dừng</button><button id="b_sim" class="primary" disabled>▶ Mô phỏng</button></div>
   <div id="draft" class="mt"></div></div>
   <div class="row mt"><span class="pill" id="fresh"><span class="dot"></span><span>đang tải…</span></span><div class="spacer grow"></div>
    <button id="b_hist" class="sm" title="Xóa số liệu thanh toán và cảnh báo trong PostgreSQL để bắt đầu lại">Xóa lịch sử</button><label class="small mut">Khoảng thời gian <select id="win"><option value="5">5 phút</option><option value="15" selected>15 phút</option><option value="60">1 giờ</option><option value="360">6 giờ</option><option value="1440">24 giờ</option><option value="10080">7 ngày</option><option value="43200">30 ngày</option></select></label></div>
   <div id="err"></div><div class="grid g6 mt" id="kpis"></div>
   <div class="grid g2 mt"><div class="card"><h2>Số giao dịch theo thời gian</h2><div class="hint" id="h1"></div><div id="l1"></div><div id="c1"></div></div>
    <div class="card"><h2>Giá trị giao dịch</h2><div class="hint">Tổng tiền theo trạng thái</div><div id="l2"></div><div id="c2"></div></div>
    <div class="card"><h2>Độ trễ p95</h2><div class="hint">Từ lúc sự kiện phát sinh đến khi Flink ghi vào PostgreSQL (giây)</div><div id="c3"></div></div>
    <div class="card"><h2>Sản phẩm có doanh thu cao nhất</h2><div class="hint">Trong khoảng đã chọn</div><div id="prod"></div></div></div>
   <div class="card mt"><h2>Cảnh báo card-testing (Flink CEP)</h2><div class="hint">Mẫu: 3 đến 5 lần bị từ chối rồi 1 lần được duyệt trong 2 phút, kẻ gian thử thẻ bằng giao dịch nhỏ</div><div id="al"></div></div>`;
  $('#win').onchange=()=>this.refresh();
  $('#b_hist').onclick=async()=>{if(!confirm('Xóa toàn bộ lịch sử thanh toán và cảnh báo gian lận đã ghi trong PostgreSQL? Các biểu đồ sẽ về 0 và bắt đầu lại từ giao dịch mới. Dữ liệu trong Oracle và Kafka không bị xóa.'))return;
   try{const r=await post('/api/control/clear-history',{});$('#job').innerHTML=`<span class="up">✓ Đã xóa ${fmt(r.payments)} dòng số liệu và ${fmt(r.alerts)} cảnh báo.</span>`;this.refresh()}catch(e){$('#job').innerHTML='<span class="down">'+esc(e.message)+'</span>'}};
  await this.bind();this.paintDraft();
  this.refresh();
 },
 dur(sec){sec=Math.round(sec);if(sec<90)return sec+' giây';if(sec<5400)return Math.round(sec/60)+' phút';return fmt(sec/3600,1)+' giờ'},
 rows:[],cat:null,results:[],running:false,hidden:false,jobId:null,page:0,PAGE:50,
 async bind(){
  this.cat=this.cat||await api('/api/control/catalog');
  $('#b_gen').onclick=async()=>{const n=Math.max(1,Math.min(9999,+$('#n').value||10));
   try{this.rows=(await api('/api/control/draft?count='+n+'&gap='+(+$('#gap').value||0)+'&pace='+$('#pace').value)).rows;this.results=[];this.paintDraft()}catch(e){$('#job').innerHTML='<span class="down">'+esc(e.message)+'</span>'}};
  $('#b_cc').onclick=()=>{const c=this.cat.card_testing;
   const base={user_id:c.user_id,product_id:c.product_id,price:c.price,quantity:1};
   this.rows.push({...base,kind:'view',outcome:null,delay:2},...[0,1,2].map(()=>({...base,kind:'purchase',outcome:'declined',delay:0.5})),{...base,kind:'purchase',outcome:'succeeded',delay:0.5});
   this.results=[];this.paintDraft()};
  $('#b_add').onclick=()=>{const p=this.cat.products[0];this.rows.push({kind:'view',user_id:this.cat.users[0],product_id:p.product_id,price:p.price,quantity:1,outcome:null,delay:+$('#gap').value||1});this.results=[];this.paintDraft()};
  $('#b_sim').onclick=()=>this.simulate();
  $('#speed').onchange=()=>this.paintDraft();
  $('#b_stop').onclick=async()=>{if(this.jobId)await post('/api/control/jobs/'+this.jobId+'/stop',{})};
  const q=new URLSearchParams(location.hash.split('?')[1]||'');
  if(q.get('draft')&&!this.rows.length){$('#n').value=q.get('draft');$('#b_gen').click();if(q.get('cc'))$('#b_cc').click()}
 },  paintDraft(){
  const c=this.cat,el=$('#draft');if(!c){return}
  $('#b_stop').style.display=this.running?'':'none';
  $('#b_sim').disabled=this.running||!this.rows.length;$('#b_gen').disabled=$('#b_cc').disabled=$('#b_add').disabled=this.running;
  const total=this.rows.reduce((a,r,i)=>a+(i?+r.delay||0:0),0)/(+$('#speed').value||1);
  const pages=Math.max(1,Math.ceil(this.rows.length/this.PAGE));if(this.page>=pages)this.page=pages-1;
  const from=this.page*this.PAGE,view=this.rows.slice(from,from+this.PAGE);
  // Corner buttons live in the table's own header, so they stay put however long the table is.
  const corner=`<div class="row" style="margin-bottom:8px"><b>Bảng giao dịch</b><span class="mut small">${this.rows.length} dòng</span><div class="spacer grow"></div>
   <button class="sm" data-act="hide">${this.hidden?'Mở bảng':'Ẩn bảng'}</button><button class="sm" data-act="clear" ${this.running||!this.rows.length?'disabled':''}>Xóa bảng</button></div>`;
  const edits=e=>{const tr=e.target.closest('tr[data-i]');if(!tr||!e.target.dataset.f)return;
   const r=this.rows[+tr.dataset.i],f=e.target.dataset.f;let v=e.target.value;
   if(['user_id','product_id','quantity','delay'].includes(f))v=+v;
   r[f]=v;
   if(f==='product_id'){r.price=c.products.find(p=>p.product_id===v).price}
   if(f==='kind'){if(v==='purchase')r.outcome=r.outcome||'succeeded';else{r.outcome=null;r.quantity=1}}
   this.results=[];this.paintDraft()};
  el.onchange=edits;
  el.onclick=e=>{const g=e.target.closest('button[data-pg]');if(g){this.page+=+g.dataset.pg;this.paintDraft();return}
   const a=e.target.closest('button[data-act]');
   if(a&&a.dataset.act==='hide'){this.hidden=!this.hidden;this.paintDraft();return}
   if(a&&a.dataset.act==='clear'){this.rows=[];this.results=[];this.page=0;this.paintDraft();$('#job').textContent='';return}
   const b=e.target.closest('button[data-del]');if(b){this.rows.splice(+b.dataset.del,1);this.results=[];this.paintDraft()}};
  if(this.hidden){el.innerHTML=corner+`<div class="small mut">Bảng đang ẩn: ${this.rows.length} giao dịch, kéo dài khoảng ${this.dur(total)}.${this.running?' Đang chạy, mở bảng để xem từng dòng.':''}</div>`;return}
  if(!this.rows.length){el.innerHTML=corner+'<div class="empty">Chưa có giao dịch nào. Nhập số lượng rồi bấm "Tạo giao dịch".</div>';return}
  const opt=(list,v,label=x=>x)=>list.map(x=>`<option value="${x}" ${String(x)===String(v)?'selected':''}>${esc(label(x))}</option>`).join('');
  const KIND={view:'Xem',cart:'Thêm giỏ',remove_from_cart:'Bỏ khỏi giỏ',purchase:'Mua'};
  const dis=this.running?'disabled':'';
  el.innerHTML=corner+`<div class="scroll"><table><thead><tr><th>#</th><th>Loại</th><th>Người dùng</th><th>Sản phẩm</th><th>Giá</th><th>Số lượng</th><th>Kết quả thanh toán</th><th title="Số giây chờ sau dòng trước rồi mới gửi dòng này">Chờ (giây)</th><th>Trạng thái</th><th></th></tr></thead><tbody>${view.map((r,k)=>{const i=from+k;
   const res=this.results[i],buy=r.kind==='purchase';
   const st=res==null?(this.running?'<span class="mut">chờ…</span>':'<span class="mut">chưa gửi</span>'):String(res).startsWith('error')?`<span class="down" title="${esc(res)}">lỗi</span>`:res==='duplicate'?'<span class="warn">trùng</span>':'<span class="up">✓ đã gửi</span>';
   return `<tr data-i="${i}"><td>${i+1}</td>
    <td><select data-f="kind" ${dis}>${opt(c.kinds,r.kind,k=>KIND[k])}</select></td>
    <td><input data-f="user_id" type="number" min="1" value="${r.user_id}" list="users" style="width:150px" ${dis}></td>
    <td><select data-f="product_id" ${dis}>${opt(c.products.map(p=>p.product_id),r.product_id,x=>'#'+x)}</select></td>
    <td><input data-f="price" value="${esc(r.price)}" style="width:80px" ${dis}></td>
    <td><input data-f="quantity" type="number" min="1" max="100" value="${r.quantity}" style="width:64px" ${buy?'':'disabled'} ${dis}></td>
    <td>${buy?`<select data-f="outcome" ${dis}>${opt(c.outcomes,r.outcome||'succeeded',o=>({succeeded:'Thành công',declined:'Bị từ chối'}[o]))}</select>`:'<span class="mut">–</span>'}</td>
    <td><input data-f="delay" type="number" min="0" max="60" step="0.5" value="${i?r.delay:0}" style="width:70px" ${i?'':'disabled'} ${dis}></td>
    <td class="st">${st}</td><td><button class="sm" data-del="${i}" ${dis}>✕</button></td></tr>`}).join('')}</tbody></table></div>
   ${pages>1?`<div class="row mt"><button class="sm" data-pg="-1" ${this.page?'':'disabled'}>← Trước</button><span class="small">Trang ${this.page+1}/${pages} · dòng ${from+1}–${from+view.length}</span><button class="sm" data-pg="1" ${this.page<pages-1?'':'disabled'}>Sau →</button></div>`:''}
   <datalist id="users">${c.users.map(u=>`<option value="${u}">`).join('')}</datalist>
   <div class="small mut mt">${this.rows.length} giao dịch, kéo dài khoảng <b>${this.dur(total)}</b> (cột Chờ, tốc độ ×${+$('#speed').value||1}). Các dòng "Mua" bị từ chối liên tiếp của cùng một người dùng rồi một dòng được duyệt sẽ kích hoạt cảnh báo card-testing.</div>`;
 },
 statusCell(res){return res==null?'<span class="mut">chờ…</span>':String(res).startsWith('error')?`<span class="down" title="${esc(res)}">lỗi</span>`:res==='duplicate'?'<span class="warn">trùng</span>':'<span class="up">✓ đã gửi</span>'},
 paintStatus(){
  document.querySelectorAll('#draft tr[data-i]').forEach(tr=>{const c=tr.querySelector('.st');if(c)c.innerHTML=this.statusCell(this.results[+tr.dataset.i])})},
 async simulate(){
  const rows=this.rows.map(r=>({...r,price:String(r.price),quantity:r.kind==='purchase'?r.quantity:1,delay:+r.delay||0}));
  this.running=true;this.results=[];this.paintDraft();
  try{
   const j=await post('/api/control/simulate',{rows,speed:+$('#speed').value||1});this.jobId=j.id;
   const tick=async()=>{const jobs=await api('/api/control/jobs');const x=jobs.find(q=>q.id===j.id);if(!x)return;
    this.results=x.results;$('#job').innerHTML=x.state==='running'?`<span class="dot on pulse"></span> Đang gửi ${x.sent}/${x.total}…`:
     x.state==='stopped'?`Đã dừng sau ${x.sent}/${x.total} giao dịch.`:x.state==='done'?`<span class="up">✓ Xong ${x.total} giao dịch.</span> Biểu đồ cập nhật sau vài giây.`:`<span class="down">${esc(x.error||'lỗi')}</span>`;
    if(x.state==='running'){this.paintStatus();setTimeout(tick,this.rows.length>1000?1500:500)}else{this.running=false;this.paintDraft()}};
   tick();
  }catch(e){this.running=false;$('#job').innerHTML='<span class="down">'+esc(e.message)+'</span>';this.paintDraft()}
 },
 async refresh(){
  const m=$('#win').value;
  try{
   const [o,s,p,a]=await Promise.all([api('/api/overview?minutes='+m),api('/api/series?minutes='+m),api('/api/products?minutes='+m),api('/api/alerts?limit=20')]);
   $('#err').innerHTML='';
   const c=o.cur,q=o.prev,tot=x=>(x.ok_tx||0)+(x.bad_tx||0),rate=x=>tot(x)?(x.bad_tx||0)/tot(x):0;
   $('#kpis').innerHTML=kpi('Tổng giao dịch',fmt(tot(c)),'so với kỳ trước',delta(tot(c),tot(q)))+
    kpi('Thành công',fmt(c.ok_tx||0),'tỉ lệ '+pct(1-rate(c)),delta(c.ok_tx||0,q.ok_tx||0))+
    kpi('Bị từ chối',fmt(c.bad_tx||0),'tỉ lệ '+pct(rate(c)),delta(c.bad_tx||0,q.bad_tx||0,true))+
    kpi('Doanh thu',fmt(c.ok_amount||0,2),'TB/đơn '+fmt(c.ok_tx?c.ok_amount/c.ok_tx:0,2),delta(c.ok_amount||0,q.ok_amount||0))+
    kpi('Độ trễ p95',c.p95_ms==null?'–':fmt(c.p95_ms/1000,1)+' s','TB '+(c.avg_ms==null?'–':fmt(c.avg_ms/1000,1)+' s'),delta(c.p95_ms||0,q.p95_ms||0,true))+
    kpi('Cảnh báo gian lận',fmt(c.alerts||0),'card-testing',delta(c.alerts||0,q.alerts||0,true));
   // Fill empty buckets with 0 and span the whole window, so a short burst shows as a peak instead of one lone dot.
   const step=s.bucket_s*1000,end=Math.floor(Date.now()/step)*step,start=end-(+m)*60000;
   const have=Object.fromEntries(s.payments.map(r=>[+new Date(r.t),r]));
   const pts=[];for(let t=start;t<=end;t+=step)pts.push({x:t,ok_tx:0,bad_tx:0,ok_amount:0,bad_amount:0,...(have[t]||{})});
   const lat=s.latency.map(r=>({x:+new Date(r.t),p95:r.p95_ms})),xr=[start,end];
   const bs=s.bucket_s,unit=bs<60?bs+' giây':bs<3600?(bs/60)+' phút':(bs/3600)+' giờ';$('#h1').textContent='Mỗi điểm = '+unit;
   const xfm=(+m>360)?(t=>{const d=new Date(t);return d.toLocaleDateString('vi-VN',{day:'2-digit',month:'2-digit'})+' '+d.toLocaleTimeString('vi-VN',{hour:'2-digit',minute:'2-digit',hour12:false})}):hms;
   const L1=[{k:'ok_tx',color:'var(--s1)',name:'Thành công'},{k:'bad_tx',color:'var(--s2)',name:'Bị từ chối'}];
   const L2=[{k:'ok_amount',color:'var(--s1)',name:'Đã thanh toán'},{k:'bad_amount',color:'var(--s2)',name:'Bị từ chối'}];
   $('#l1').innerHTML=legend(L1);$('#l2').innerHTML=legend(L2);
   if(!window.__hover){
   lineChart($('#c1'),{xr,points:pts,lines:L1,xf:xfm,yf:v=>fmt(v)});
   lineChart($('#c2'),{xr,points:pts,lines:L2,xf:xfm,yf:v=>fmt(v)});
   lineChart($('#c3'),{xr,points:lat,lines:[{k:'p95',color:'var(--s1)',name:'p95'}],xf:xfm,yf:(v)=>fmt(v/1000,1)+' s'});
   }
   $('#prod').innerHTML=p.length?`<table><thead><tr><th>Sản phẩm</th><th class="r">Giao dịch</th><th class="r">Doanh thu</th><th>Từ chối</th></tr></thead><tbody>${p.map(r=>{const d=r.tx?r.declined/r.tx:0;
     return `<tr><td>#${esc(r.product_id)}</td><td class="r">${fmt(r.tx)}</td><td class="r">${fmt(r.revenue,2)}</td><td>${pct(d)}</td></tr>`}).join('')}</tbody></table>`:'<div class="empty">Chưa có dữ liệu</div>';
   $('#al').innerHTML=a.length?`<table><thead><tr><th>Duyệt lúc</th><th>Người dùng</th><th>Số lần từ chối</th><th class="r">TB tiền bị từ chối</th><th class="r">Tiền được duyệt</th><th class="r">Phát hiện sau</th></tr></thead><tbody>${a.map(r=>`<tr><td>${hms(r.approved_at)}</td><td>${esc(r.user_id)}</td><td><span class="tag" style="background:#ec464722;color:var(--bad)">${esc(r.declines)} lần</span></td><td class="r">${fmt(r.avg_declined,2)}</td><td class="r">${fmt(r.approved,2)}</td><td class="r">${r.detected_at?fmt((new Date(r.detected_at)-new Date(r.approved_at))/1000,1)+' s':'–'}</td></tr>`).join('')}</tbody></table>`:'<div class="empty">Chưa có cảnh báo. Bấm "Mô phỏng card-testing" để tạo một cảnh báo.</div>';
   const f=o.freshness_s,pill=$('#fresh');
   const cls=f==null?'off':f<30?'on pulse':'off';
   pill.innerHTML=`<span class="dot ${cls}"></span><span>${f==null?'chưa có dữ liệu':f<30?'LIVE · dữ liệu mới '+Math.round(f)+' s trước':'dữ liệu cũ '+(f<120?Math.round(f)+' s':Math.round(f/60)+' phút')}</span>`;
  }catch(e){$('#err').innerHTML=note('err','Không lấy được dữ liệu: '+esc(e.message)+'. Cần PostgreSQL và job Flink (xem tab Vận hành).')}
 }};
