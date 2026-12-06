/* Data and lakehouse page, and the operations page. */
const GB=b=>b>=1e9?fmt(b/1e9,2)+' GB':fmt(b/1e6,1)+' MB';
PAGES.data={
 async mount(el){
  const d=await api('/api/lakehouse'),db=d.database,ctl=db.control;
  const layers={bronze:'Dữ liệu thô giữ nguyên từ Kafka',silver:'Đã làm sạch, loại trùng, có kiểm tra chất lượng',gold:'Đặc trưng và thống kê theo mục đích'};
  el.innerHTML=`<div class="card"><h2>Kiến trúc medallion</h2><div class="hint">Dữ liệu đi qua ba tầng; mỗi tầng chỉ đọc từ tầng trước nên có thể dựng lại bất cứ lúc nào</div>
   <div class="grid g3">${['bronze','silver','gold'].map((l,i)=>`<div class="card" style="background:var(--surface2);box-shadow:none"><div class="b" style="color:${['#b87333','var(--mut)','var(--warn)'][i]}">${l.toUpperCase()}</div><div class="small mut">${layers[l]}</div>
    ${d.tables.filter(t=>t.layer===l).map(t=>`<div class="mt small"><b>${esc(t.name)}</b><br>${t.rows!=null?fmt(t.rows)+' dòng · ':''}${fmt(t.files)} file · ${GB(t.bytes)} · ${t.format}</div>`).join('')||'<div class="mt small mut">chưa có bảng nào trên máy này</div>'}
    ${l==='gold'?`<div class="mt small"><b>Gói đặc trưng</b>: ${d.bundles.length?d.bundles.map(b=>esc(b.id.slice(0,8))+'… ('+b.mb+' MB)').join(', '):'chưa có'}<br><b>Chỉ mục láng giềng</b>: ${d.indexes.map(x=>esc(x.slice(0,8))+'…').join(', ')||'chưa có'}</div>`:''}</div>`).join('')}</div></div>
  <div class="grid g2 mt"><div class="card"><h2>Bảng phục vụ trong PostgreSQL</h2><div class="hint">API chỉ đọc từ đây</div>
   ${db.error?note('err',esc(db.error)):`<table><tbody>${[['reco_product','Sản phẩm trong danh mục'],['reco_user_profile','Hồ sơ dài hạn của người dùng'],['reco_rt_session','Phiên realtime đang mở'],['rt_payment_minute','Số liệu thanh toán theo cửa sổ (Flink)'],['fraud_alerts','Cảnh báo gian lận (Flink CEP)']].map(([k,n])=>`<tr><td><code>${k}</code><div class="small mut">${n}</div></td><td class="r b">${fmt(db[k])}</td></tr>`).join('')}</tbody></table>`}
   ${ctl?`<div class="lbl2">Phiên bản đang phục vụ</div><div class="kv"><span>Gói đặc trưng</span><span><code>${esc(String(ctl.active_bundle).slice(0,12))}</code></span><span>Chỉ mục</span><span><code>${esc(String(ctl.active_index).slice(0,12))}</code></span><span>Model</span><span><code>${esc(ctl.active_model)}</code></span><span>Dữ liệu đến</span><span>${esc(String(ctl.data_as_of).slice(0,16).replace('T',' '))} UTC</span></div>`:''}</div>
   <div class="card"><h2>Bộ dữ liệu huấn luyện đã dựng</h2><div class="hint">Mô phỏng từng thời điểm trong quá khứ, chỉ dùng thông tin có trước thời điểm đó để tránh rò rỉ tương lai</div>
   ${d.replays.length?`<table><thead><tr><th>Phiên bản</th><th class="r">Truy vấn</th><th class="r">Dòng ứng viên</th><th>Trạng thái</th></tr></thead><tbody>${d.replays.map(r=>`<tr><td><code>${esc(r.id)}</code></td><td class="r">${fmt(r.queries)}</td><td class="r">${fmt(r.rows)}</td><td><span class="tag">${esc(r.state)}</span></td></tr>`).join('')}</tbody></table>`:'<div class="empty">chưa có</div>'}
   <div class="small mut mt">Nhãn theo bậc: mua = 2, thêm giỏ = 1, còn lại = 0, trong 24 giờ sau thời điểm truy vấn. Tập chia theo thời gian: huấn luyện, kiểm định, kiểm tra không chồng lên nhau.</div></div></div>`;
 }};
PAGES.ops={
 every:6000,
 async mount(el){el.innerHTML=`<div id="o"></div>`;await this.refresh()},
 async refresh(){
  const s=await api('/api/status');window.__status=s;
  const mem=s.memory_mb;const used=mem.MemTotal?mem.MemTotal-mem.MemAvailable:0;
  const groups={ingest:'Nạp dữ liệu',realtime:'Luồng 1 · Realtime',batch:'Batch (lakehouse)',serving:'Luồng 2 · Phục vụ gợi ý'};
  $('#o').innerHTML=`<div class="grid g3"><div class="card kpi"><div class="lbl">Chế độ hiện tại</div><div class="val">${{demo:'Demo',backfill:'Backfill',idle:'Rảnh'}[s.mode]}</div><div class="note">Flink (demo) và Spark (backfill) không chạy cùng lúc trên máy ~11 GB RAM</div></div>
   <div class="card kpi"><div class="lbl">RAM đang dùng</div><div class="val">${GB(used*1e6)}</div><div class="note">trên tổng ${GB(mem.MemTotal*1e6)}</div></div>
   <div class="card"><div class="lbl2" style="margin-top:0">Chuyển chế độ</div><div class="small" style="line-height:2">Demo: ${copyCmd('bash scripts/mode.sh demo')}<br>Backfill: ${copyCmd('bash scripts/mode.sh backfill')}</div></div></div>
   ${Object.entries(groups).map(([g,name])=>`<div class="card mt"><h2>${name}</h2><table><tbody>${s.components.filter(c=>c.group===g).map(c=>`<tr><td style="width:24px"><span class="dot ${c.up?'on':'off'}"></span></td><td><b>${esc(c.name)}</b><div class="small mut">${esc(c.detail)}</div></td><td class="small">${c.up?'<span class="up">đang chạy</span>':copyCmd(c.hint)}</td></tr>`).join('')}</tbody></table></div>`).join('')}`;
 }};
