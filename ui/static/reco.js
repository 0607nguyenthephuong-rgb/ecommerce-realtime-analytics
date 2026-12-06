/* Flow 2: recommendations, with simulated behaviour and per-item explanation. */
const FEATURE_VN={
 retrieval_score:'Điểm truy hồi tổng hợp (RRF của 5 nguồn)',retrieval_covisitation:'Hay được xem cùng sản phẩm bạn vừa xem',
 retrieval_category:'Cùng danh mục với sản phẩm trong phiên',retrieval_brand:'Cùng hãng với sản phẩm trong phiên',retrieval_repeat:'Sản phẩm hay mua lại',
 retrieval_trending:'Đang thịnh hành',retrieval_fallback:'Từ nguồn dự phòng',
 brand_session_affinity:'Hãng khớp với phiên hiện tại',category_session_affinity:'Danh mục khớp với phiên hiện tại',
 brand_user_affinity:'Hãng khớp với lịch sử dài hạn',category_user_affinity:'Danh mục khớp với lịch sử dài hạn',category_user_shrunk_affinity:'Danh mục ưa thích dài hạn (đã co về trung bình)',
 session_purchase_count:'Số lần mua trong phiên',session_remove_count:'Số lần bỏ khỏi giỏ trong phiên',session_unique_categories:'Số danh mục đã xem trong phiên',session_unique_brands:'Số hãng đã xem trong phiên',session_last_age_seconds:'Thời gian từ tương tác cuối (giây)',session_cart_count_current:'Số món đang trong giỏ',user_completed_sessions:'Số phiên đã hoàn tất',user_active_days:'Số ngày hoạt động',user_session_item_interactions:'Số tương tác sản phẩm trong lịch sử',user_purchase_count:'Số lần đã mua',user_repeat_ratio:'Tỉ lệ mua lặp lại',product_metadata_missing:'Thiếu thông tin sản phẩm',price_purchase_mean:'Giá trung bình các sản phẩm đã mua',price_support:'Số mẫu giá làm căn cứ',price_missing:'Thiếu thông tin giá',price_browse_mean:'Giá trung bình các sản phẩm đã xem',brand_missing:'Thiếu thông tin hãng',category_missing:'Thiếu thông tin danh mục',product_price_log:'Mức giá (log)',
 product_views_1d:'Lượt xem 1 ngày',product_views_7d:'Lượt xem 7 ngày',product_views_30d:'Lượt xem 30 ngày',product_carts_7d:'Lượt thêm giỏ 7 ngày',
 product_purchases_7d:'Lượt mua 7 ngày',product_purchases_30d:'Lượt mua 30 ngày',product_purchase_view_ratio:'Tỉ lệ mua trên xem',product_age_days:'Tuổi sản phẩm (ngày)',
 repeat_days_since_last:'Số ngày từ lần mua trước',repeat_mean_interval_days:'Chu kỳ mua lại trung bình (ngày)',repeat_interval_support:'Số lần mua lại làm căn cứ',repeat_interval_ratio:'Đã đến kỳ mua lại chưa',repeat_purchased:'Đã từng mua',repeat_count:'Số lần đã mua',price_signed_log_difference:'Giá so với mức người dùng hay mua',
 price_normalized_distance:'Khoảng cách giá chuẩn hóa',user_eligible:'Người dùng có hồ sơ dài hạn',user_confidence:'Độ tin cậy hồ sơ',user_evidence:'Lượng bằng chứng hồ sơ',
 session_unique_items:'Số sản phẩm đã xem trong phiên',session_positive_count:'Số tương tác trong phiên',session_view_count:'Số lượt xem trong phiên',session_cart_count:'Số lượt thêm giỏ trong phiên',
 session_duration_seconds:'Độ dài phiên (giây)',profile_expired:'Hồ sơ đã hết hạn',session_snapshot_stale:'Phiên đã cũ',user_profile_missing:'Chưa có hồ sơ'};
const REASON={
 new_or_ineligible_user:['warn','Người dùng mới hoặc chưa đủ lịch sử để có hồ sơ dài hạn: chỉ có thể gợi ý sản phẩm đang thịnh hành, không cá nhân hóa.'],
 profile_expired:['warn','Hồ sơ dài hạn đã hết hạn: gợi ý chỉ dựa vào phiên hiện tại và xu hướng.'],
 session_stale:['warn','Phiên gần nhất đã kết thúc: gợi ý dựa trên hồ sơ dài hạn.'],
 below_min_probability:['warn','Không sản phẩm nào đạt xác suất tối thiểu: hệ thống chọn không gợi ý thay vì gợi ý thiếu tự tin. Hạ ngưỡng để xem danh sách.'],
 model_unavailable:['err','Không có model đang hoạt động: danh sách xếp theo điểm truy hồi và không có xác suất.']};
const SRC_VN={covisitation:['Hay xem cùng','Người khác xem sản phẩm bạn vừa xem cũng xem sản phẩm này'],category:['Cùng danh mục','Cùng danh mục với thứ bạn quan tâm'],
 brand:['Cùng hãng','Cùng hãng với thứ bạn quan tâm'],repeat:['Mua lại','Sản phẩm bạn có thể cần mua lại'],trending:['Thịnh hành','Đang được nhiều người xem/mua'],fallback:['Dự phòng','Nguồn dự phòng']};
const hue=s=>{let h=7;for(const c of String(s||'x'))h=(h*131+c.charCodeAt(0))>>>0;return (h*137)%360};
const prob=p=>p==null?'–':(p*100).toFixed(p<0.001?4:p<0.01?3:2)+'%';
const catName=p=>{const c=p&&p.category_code;return c?c.split('.').slice(-1)[0].replace(/_/g,' '):(p&&p.brand)||'Sản phẩm'};
const MODES={
 old:{title:'Khách quen',sub:'Có hồ sơ dài hạn (từ batch) + phiên đang diễn ra (realtime). Gợi ý cá nhân hóa theo cả lịch sử và hành vi vừa xong.'},
 new:{title:'Khách mới',sub:'Chưa có lịch sử. Ban đầu chỉ có sản phẩm thịnh hành; chỉ vài lần bấm xem là hệ thống bắt đầu gợi ý theo phiên.'}};
PAGES.reco={
 user:null,mode:'old',info:{},prev:null,log:[],thresholds:null,open:new Set(),touched:new Set(),busy:false,
 async mount(el){
  this.log=[];this.prev=null;this.open=new Set();this.touched=new Set();this.result=null;this.users=[];
  el.innerHTML=`
  <div class="modes" id="modes">${Object.entries(MODES).map(([k,m])=>`<div class="mode" data-m="${k}"><div class="b">${m.title}</div><div class="small mut">${m.sub}</div></div>`).join('')}</div>
  <div class="card mt"><div class="row"><div class="grow" id="who"></div>
    <div class="row" id="whoctl"></div></div></div>
  <div class="pipe mt" id="pipe"></div>
  <div class="grid g-main mt"><div>
   <div class="card"><div class="row"><div class="grow"><h2 id="ttl">Gợi ý cho bạn</h2><div class="hint" id="meta" style="margin:0">Chọn một khách để bắt đầu</div></div>
     <button id="auto" title="Tự động xem lần lượt vài sản phẩm đầu danh sách để thấy gợi ý thay đổi">▶ Chạy thử một phiên mua sắm</button></div>
    <div id="msg" class="mt"></div><div id="items" class="pgrid mt"></div><div class="small mut mt" id="foot"></div></div>
   <div class="card mt"><h2>So sánh hai chế độ</h2><div class="hint">Cùng một thời điểm: khách đang chọn so với một khách hoàn toàn mới (chỉ có xu hướng chung)</div><div id="cmp" class="empty">Chọn một khách</div></div>
  </div><div>
   <div class="card"><h2>Phiên của khách</h2><div class="hint">Hành vi vừa xảy ra, đã gửi vào Kafka và cập nhật realtime</div><div id="sess" class="empty">Chưa có hành vi nào</div><div id="log" class="small mt"></div></div>
   <div class="card mt" id="state"><h2>Hồ sơ dài hạn</h2><div class="empty">Chọn một khách</div></div>
   <div class="card mt"><h2>Tùy chỉnh</h2>
    <div class="lbl2" style="margin-top:0">Số mục tối đa: <b id="limv">8</b></div><input id="lim" type="range" min="1" max="30" value="8">
    <div class="lbl2">Xác suất tối thiểu: <b id="minv">0</b></div><input id="min" type="range" min="0" max="0.05" step="0.0005" value="0">
    <div class="small mut mt" id="thr"></div></div>
  </div></div>`;
  $('#lim').oninput=e=>$('#limv').textContent=e.target.value;$('#lim').onchange=()=>this.user&&this.recommend();
  $('#min').oninput=e=>{$('#minv').textContent=fmt(+e.target.value,4);this.threshold()};$('#min').onchange=()=>this.user&&this.recommend();
  $('#modes').onclick=e=>{const m=e.target.closest('.mode');if(m)this.setMode(m.dataset.m)};
  $('#auto').onclick=()=>this.autoplay(4);
  $('#items').onclick=e=>{
   const b=e.target.closest('button[data-t]');if(b)return this.simulate(+b.dataset.p,b.dataset.t);
   const w=e.target.closest('button[data-why]');if(w){const p=+w.dataset.why;this.open.has(p)?this.open.delete(p):this.open.add(p);this.paint()}};
  $('#whoctl').onclick=e=>{if(e.target.id==='newuser')this.newUser();if(e.target.id==='go')this.pickTyped()};
  $('#whoctl').onchange=e=>{if(e.target.id==='pick'&&e.target.value)this.useUser(+e.target.value)};
  try{
   const d=await api('/reco/v1/demo/users');this.live=new Set(d.live_session_users);this.users=d.users;
   this.dataAsOf=d.data_as_of;const m=+d.min_probability_default||0;$('#min').value=m;$('#minv').textContent=fmt(m,4);
  }catch(e){$('#msg').innerHTML=note('err','Không kết nối được API gợi ý: '+esc(e.message)+'. Cần chạy API (cổng 8000).')}
  try{const r=await api('/api/model-report');this.thresholds=r.calibration&&r.calibration.test.thresholds}catch(e){}
  this.threshold();
  const q=new URLSearchParams((location.hash.split('?')[1]||''));
  await this.setMode(q.get('m')==='new'?'new':'old',q.get('u')?+q.get('u'):null);
  if(q.get('why')==='1'){const f=this.result&&this.result.items[0];if(f){this.open.add(f.product_id);this.paint()}}
 },
 async setMode(mode,uid){
  this.mode=mode;this.prev=null;this.before=null;this.log=[];this.touched=new Set();this.open=new Set();$('#log').innerHTML='';
  document.querySelectorAll('.mode').forEach(n=>n.classList.toggle('sel',n.dataset.m===mode));
  if(mode==='old'){
   const opts=this.users.map(u=>`<option value="${u.user_id}">${u.user_id} · ${u.completed_sessions} phiên · ${u.active_days} ngày${this.live&&this.live.has(u.user_id)?' · đang online':''}</option>`).join('');
   $('#whoctl').innerHTML=`<select id="pick">${opts}</select><input id="uid" type="number" min="1" placeholder="hoặc nhập user_id" style="width:150px"><button id="go">Xem</button>`;
   const first=uid||(this.users[0]&&this.users[0].user_id);if(uid)this.ensureOption(uid);
   if(first){$('#pick').value=first;await this.useUser(first)}else $('#who').innerHTML='<span class="mut">Chưa có người dùng có hồ sơ.</span>';
  }else{
   $('#whoctl').innerHTML=`<button id="newuser" class="primary">＋ Tạo khách mới khác</button>`;
   await this.useUser(uid||this.freshId());
  }
 },
 ensureOption(id){const s=$('#pick');if(s&&![...s.options].some(o=>+o.value===id))s.insertAdjacentHTML('afterbegin',`<option value="${id}">${id}</option>`)},
 freshId(){return 990000000+Math.floor(Math.random()*9999999)},
 newUser(){this.setMode('new')},
 pickTyped(){const v=+$('#uid').value;if(v>0){this.ensureOption(v);$('#pick').value=v;this.useUser(v)}},
 async useUser(id){
  this.user=id;this.prev=null;this.before=null;this.touched=new Set();this.open=new Set();this.log=[];$('#log').innerHTML='';
  $('#who').innerHTML=`<div class="b">${this.mode==='old'?'Khách quen':'Khách mới'} <span class="mut">· user_id ${id}</span></div><div class="small mut">${MODES[this.mode].sub}</div>`;
  await this.recommend();
 },
 threshold(){
  const t=this.thresholds;if(!t){$('#thr').textContent='';return}
  const v=+$('#min').value;let row=t[0];for(const r of t)if(r.min_probability<=v+1e-9)row=r;
  $('#thr').innerHTML=`Đo trên tập test: với ngưỡng ≈ ${fmt(row.min_probability,3)}, <b>${pct(row.queries_with_items,0)}</b> lượt truy vấn vẫn có gợi ý, trung bình ${fmt(row.avg_items_per_served_query,1)} mục.`},
 async loadProducts(ids){const need=ids.filter(i=>!(i in this.info));
  if(need.length){const d=await api('/reco/v1/products?ids='+need.join(','));d.products.forEach(p=>this.info[p.product_id]=p)}},
 query(id,limit,explain){return `user_id=${id}&limit=${limit}&min_probability=${$('#min').value}&explain=${explain}`},
 async recommend(){
  if(!this.user)return;this.busy=true;$('#msg').innerHTML='';const t0=performance.now();
  try{
   const r=await api('/reco/v1/recommendations?'+this.query(this.user,$('#lim').value,true));
   this.ms=performance.now()-t0;
   await this.loadProducts(r.items.map(i=>i.product_id));
   const before=this.prev;this.prev=Object.fromEntries(r.items.map((i,k)=>[i.product_id,k+1]));
   this.result=r;this.before=before;this.paint();
   this.side().catch(()=>{});this.compare().catch(()=>{});
  }catch(e){$('#msg').innerHTML=note('err',esc(e.message));$('#items').innerHTML=''}
  this.busy=false},
 async side(){const s=await api('/reco/v1/users/'+this.user+'/state');this.stateHtml(s);this.sessHtml(s)},
 pipe(r){
  const sc=r.source_counts||{},n=r.candidate_count;
  const stage=(i,t,v,s)=>`<div class="stage"><div class="n">${i}</div><div><div class="b">${t}</div><div class="v">${v}</div><div class="small mut">${s}</div></div></div>`;
  const srcs=Object.keys(sc).length?Object.entries(sc).map(([k,v])=>`${(SRC_VN[k]||[k])[0]} ${v}`).join(' · '):'5 nguồn truy hồi';
  $('#pipe').innerHTML=stage(1,'Truy hồi ứng viên',n==null?'≤ 200':fmt(n),srcs)+'<div class="arr">›</div>'+
   stage(2,'Chấm điểm LightGBM','58 đặc trưng','xếp hạng LambdaRank, tính xác suất')+'<div class="arr">›</div>'+
   stage(3,'Lọc theo ngưỡng',r.min_probability==null?'không lọc':'≥ '+fmt(r.min_probability,4),r.filtered_out?`loại ${r.filtered_out} mục`:'không loại mục nào')+'<div class="arr">›</div>'+
   stage(4,'Hiển thị',r.items.length+' mục',`${Math.round(this.ms||0)} ms · model ${esc((r.model_version||'–').slice(0,8))}`)},
 paint(){
  const r=this.result;if(!r)return;
  this.pipe(r);
  $('#meta').innerHTML=(r.profile_used?'Cá nhân hóa bằng hồ sơ dài hạn':'<b>Không có hồ sơ dài hạn</b>')+' · '+(r.items.length?`${r.items.length} sản phẩm`:'không có sản phẩm');
  const rs=REASON[r.fallback_reason];$('#msg').innerHTML=rs?note(rs[0],esc(rs[1])):'';
  if(!r.items.length){$('#items').innerHTML='<div class="empty" style="grid-column:1/-1">Không có mục nào</div>';return}
  const top=Math.max(...r.items.map(i=>i.probability||0),1e-9);
  $('#items').innerHTML=r.items.map((it,k)=>{
   const p=this.info[it.product_id]||{},was=this.before&&this.before[it.product_id];
   const mv=!this.before?'':was==null?'<span class="chg new">MỚI</span>':was>k+1?`<span class="chg up">▲ ${was-k-1}</span>`:was<k+1?`<span class="chg down">▼ ${k+1-was}</span>`:'';
   const h=hue(p.brand||p.category_id||p.category_code),name=catName(p),done=this.touched.has(it.product_id);
   const why=this.open.has(it.product_id)&&it.explanation;
   const tags=it.sources.map(s=>`<span class="tag" title="${esc((SRC_VN[s]||[s,s])[1])}">${esc((SRC_VN[s]||[s])[0])}</span>`).join('');
   return `<div class="pcard${done?' done':''}${why?' wide':''}"><div class="thumb" style="background:linear-gradient(135deg,hsl(${h} 32% 30%),hsl(${(h+35)%360} 36% 21%))"><span class="rank">${k+1}</span>${mv}<span class="glyph">${esc((p.brand||name).slice(0,2).toUpperCase())}</span></div>
    <div class="pbody"><div class="b cap">${esc(name)}</div><div class="small mut">${esc(p.brand||'không rõ hãng')} · #${it.product_id}</div>
     <div class="price">${p.price?fmt(+p.price,2)+' $':'–'}</div>
     <div class="fit"><div class="small mut">Độ phù hợp <b style="color:var(--tx)">${prob(it.probability)}</b></div><div class="track"><div class="fill" style="width:${it.probability==null?0:Math.max(4,it.probability/top*100)}%"></div></div></div>
     <div>${tags}</div>
     <div class="acts"><button class="sm" data-p="${it.product_id}" data-t="view">👁 Xem</button><button class="sm" data-p="${it.product_id}" data-t="cart">🛒 Giỏ</button><button class="sm" data-p="${it.product_id}" data-t="purchase">✔ Mua</button></div>
     <button class="sm link" data-why="${it.product_id}">${why?'Ẩn lý do':'Vì sao gợi ý?'}</button>
     ${why?this.whyHtml(it):''}</div></div>`}).join('');
  $('#foot').innerHTML='Độ phù hợp = xác suất sản phẩm được thêm vào giỏ hoặc mua trong 24 giờ sau (đã hiệu chỉnh). Con số nhỏ là bình thường vì tỉ lệ nền chỉ khoảng 0,065%; so sánh thứ tự và độ chênh giữa các sản phẩm mới có ý nghĩa.';
 },
 whyHtml(it){
  const ex=it.explanation,f=ex.features.map(x=>({...x,feature:FEATURE_VN[x.feature]||x.feature}));
  const up=f.filter(x=>x.contribution>0).slice(0,2).map(x=>x.feature.toLowerCase());
  const lead=up.length?`Được đẩy lên chủ yếu vì: <b>${esc(up.join('; '))}</b>.`:'Không có yếu tố nào đẩy mạnh sản phẩm này.';
  return `<div class="exp"><div class="small" style="margin-bottom:6px">${lead}</div><div class="small mut" style="margin-bottom:6px">Thanh xanh đẩy sản phẩm lên, thanh đỏ kéo xuống, so với điểm trung bình ${fmt(ex.base,2)} của mô hình (điểm cuối ${fmt(it.score,2)}).</div>${contribBars(f)}</div>`},
 async compare(){
  const el=$('#cmp');
  const fresh=this.mode==='new'?null:990000000;
  let a=this.result,b;
  if(this.mode==='new'){
   // the other column is the personalised view of the first sample user
   const ref=this.users[0];if(!ref){el.innerHTML='<div class="mut">Chưa có khách quen để so sánh.</div>';return}
   b={title:`Khách quen ${ref.user_id}`,r:await api('/reco/v1/recommendations?'+this.query(ref.user_id,5,false))};
   a={title:'Khách mới (đang chọn)',r:this.result}
  }else{
   b={title:'Khách mới (chỉ có xu hướng)',r:await api('/reco/v1/recommendations?'+this.query(fresh,5,false))};
   a={title:`Khách quen ${this.user} (đang chọn)`,r:this.result};
  }
  const lists=[a,b].map(x=>({...x,items:x.r.items.slice(0,5)}));
  await this.loadProducts([...new Set(lists.flatMap(l=>l.items.map(i=>i.product_id)))]);
  const ids=lists.map(l=>new Set(l.items.map(i=>i.product_id)));
  const common=[...ids[0]].filter(i=>ids[1].has(i)).length;
  const col=(l,o)=>`<div><div class="b" style="margin-bottom:6px">${esc(l.title)}</div>${l.items.length?l.items.map((it,k)=>{const p=this.info[it.product_id]||{};const same=ids[o].has(it.product_id);
   return `<div class="cmprow${same?' same':''}"><span class="rk">${k+1}</span><span class="grow"><b class="cap">${esc(catName(p))}</b> <span class="mut">${esc(p.brand||'')} #${it.product_id}</span></span><span class="small mut">${prob(it.probability)}</span></div>`}).join(''):'<div class="mut small">Không có gợi ý</div>'}</div>`;
  el.className='';el.innerHTML=`<div class="grid g2">${col(lists[0],1)}${col(lists[1],0)}</div><div class="small mut mt">Trùng nhau ${common}/5 sản phẩm (nền xanh). Càng ít trùng, cá nhân hóa càng tạo ra khác biệt so với xu hướng chung.</div>`},
 stateHtml(s){
  let h='<h2>Hồ sơ dài hạn</h2><div class="hint">Tính từ lịch sử bằng Spark (batch), lưu ở PostgreSQL</div>';const p=s.profile;
  if(!p||!p.completed_sessions)h+='<div class="mut">Chưa có hồ sơ: khách mới hoặc chưa đủ lịch sử. Hệ thống chỉ dựa vào phiên hiện tại và xu hướng chung.</div>';
  else{h+=`<div class="kv"><span>Đủ điều kiện</span><span class="${p.eligible?'up':'down'}">${p.eligible?'có':'không'}</span><span>Số phiên</span><span>${fmt(p.completed_sessions)}</span><span>Ngày hoạt động</span><span>${fmt(p.active_days)}</span><span>Số đơn đã mua</span><span>${fmt(p.purchase_count)}</span><span>Độ tin cậy</span><span>${fmt(p.confidence,2)}</span></div>`;
   const list=a=>a.length?hbars(a.map(x=>({label:x.key.length>14?x.key.slice(0,6)+'…'+x.key.slice(-4):x.key,value:x.weight})),{max:Math.max(...a.map(x=>x.weight))}):'<span class="mut">–</span>';
   h+=`<div class="lbl2">Danh mục ưa thích</div>${list(p.top_categories)}<div class="lbl2">Hãng ưa thích</div>${list(p.top_brands)}`}
  $('#state').innerHTML=h},
 sessHtml(s){
  const ss=s.session;let h='';
  if(!ss)h='<div class="empty" style="padding:12px 0">Chưa có phiên realtime. Bấm Xem/Giỏ/Mua ở một sản phẩm, hoặc "Chạy thử một phiên mua sắm".</div>';
  else{const chip=(l,a,c)=>`<div class="lbl2" style="margin-top:8px">${l}</div>`+(a.length?a.slice(-8).map(i=>`<span class="tag" style="${c}">#${i}</span>`).join(''):'<span class="mut small">–</span>');
   h=`<div class="small mut">Sự kiện cuối ${esc(ss.last_event_time.slice(0,16).replace('T',' '))} (đồng hồ dữ liệu)</div>`+chip('Đã xem',ss.recent_items,'')+chip('Trong giỏ',ss.current_cart,'background:#f4723022;color:var(--s2)')+chip('Đã mua',ss.purchased_items,'background:#2fa84f22;color:var(--good)')}
  $('#sess').className='';$('#sess').innerHTML=h},
 async simulate(pid,type,quiet){
  const p=this.info[pid]||{};
  try{
   // Event time stays on the data clock (never the wall clock): a 2026 stamp would make the worker see every 2019 profile as expired.
   const st=await api('/reco/v1/users/'+this.user+'/state');
   const base=Math.max(new Date(st.data_as_of).getTime(),st.session?new Date(st.session.last_event_time).getTime():0);
   const when=new Date(base+60000).toISOString();
   const r=await post('/reco/v1/events',{event_id:'ui-'+crypto.randomUUID(),user_id:this.user,product_id:pid,event_type:type,event_time:when,
    price:String(p.price?(+p.price).toFixed(2):'1.00'),category_id:p.category_id||null,brand:p.brand||null,category_code:p.category_code||null,
    quantity:type==='purchase'?1:null,recommendation_limit:+$('#lim').value});
   const name={view:'xem',cart:'thêm giỏ',purchase:'mua'}[type];
   if(r.status!=='processed'){$('#msg').innerHTML=note('warn','Sự kiện đã vào Kafka nhưng chưa có worker xử lý. Bật: <code>python -m recommendation.online_consumer</code>');return false}
   this.touched.add(pid);this.log.unshift(`<div>${esc(when.slice(11,16))} · <b>${name}</b> ${esc(catName(p))} #${pid}</div>`);
   $('#log').innerHTML=this.log.slice(0,8).join('');
   await this.recommend();return true
  }catch(e){$('#msg').innerHTML=note('err','Không gửi được sự kiện: '+esc(e.message));return false}},
 async autoplay(n){
  if(this.running||!this.result)return;this.running=true;const b=$('#auto');b.disabled=true;
  for(let i=0;i<n;i++){
   const next=this.result.items.find(it=>!this.touched.has(it.product_id));if(!next)break;
   b.textContent=`Đang xem sản phẩm ${i+1}/${n}…`;
   if(!await this.simulate(next.product_id,'view'))break;
   await new Promise(r=>setTimeout(r,1200));
  }
  b.disabled=false;b.textContent='▶ Chạy thử một phiên mua sắm';this.running=false}};
