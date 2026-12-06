/* Architecture diagram with live status of every component. */
const NODES={
 oracle:{x:30,y:50,w:130,t:'Oracle',s:'nguồn giao dịch',lane:1,
  d:'Cơ sở dữ liệu giao dịch của cửa hàng. Mỗi đơn hàng được ghi cùng một dòng "outbox" trong cùng một giao dịch, nên không bao giờ mất hoặc nhân đôi sự kiện (mẫu thiết kế Transactional Outbox).'},
 relay:{x:200,y:50,w:140,t:'Relay outbox',s:'Oracle → Kafka',lane:1,
  d:'Tiến trình đọc bảng outbox rồi phát từng sự kiện lên Kafka, đảm bảo giao ít nhất một lần; việc trùng lặp được loại bằng event_id.'},
 kafka:{x:380,y:50,w:120,t:'Kafka',s:'hàng đợi sự kiện',lane:1,
  d:'Hàng đợi sự kiện tách các thành phần ra khỏi nhau: Flink, Spark và worker gợi ý cùng đọc một luồng sự kiện mà không ảnh hưởng nhau.'},
 flink:{x:545,y:50,w:140,t:'Flink',s:'cửa sổ 5 s + CEP',lane:1,
  d:'Xử lý luồng thời gian thực: gom giao dịch theo cửa sổ 5 giây (số lượng, doanh thu, tỉ lệ từ chối) và dùng CEP để phát hiện mẫu card-testing (3 lần bị từ chối rồi 1 lần được duyệt trong 2 phút).'},
 pg_rt:{x:725,y:50,w:140,t:'PostgreSQL',s:'rt_payment_minute, fraud_alerts',lane:1,
  d:'Lưu kết quả của Flink để dashboard và Grafana truy vấn với độ trễ vài giây.'},
 grafana:{x:895,y:50,w:100,t:'Dashboard',s:'trang này, Grafana',lane:1,
  d:'Trang "Luồng 1" của ứng dụng này và Grafana đọc trực tiếp từ PostgreSQL.'},
 spark:{x:200,y:215,w:140,t:'Spark',s:'Bronze → Silver → Gold',lane:2,
  d:'Chuỗi xử lý theo lô theo kiến trúc medallion: Bronze lưu dữ liệu thô, Silver làm sạch và loại trùng, Gold dựng đặc trưng. Đây là nơi tính hồ sơ dài hạn của người dùng.'},
 bundle:{x:380,y:215,w:120,t:'Gói đặc trưng',s:'bundle + chỉ mục láng giềng',lane:2,
  d:'Kết quả của batch: hồ sơ người dùng, thống kê sản phẩm và chỉ mục các sản phẩm hay xem cùng nhau, đóng gói theo phiên bản, được xuất bản sang PostgreSQL bằng một thao tác chuyển phiên bản.'},
 pg_reco:{x:545,y:215,w:140,t:'PostgreSQL',s:'reco_* (phục vụ)',lane:2,
  d:'Bảng phục vụ: sản phẩm, hồ sơ, phiên realtime, mô hình đang kích hoạt. API chỉ đọc từ đây nên trả lời trong vài chục mili giây.'},
 worker:{x:545,y:320,w:140,t:'Worker gợi ý',s:'sự kiện → phiên',lane:2,
  d:'Đọc sự kiện từ Kafka, cập nhật phiên hiện tại và hồ sơ dài hạn của người dùng, mỗi sự kiện đúng một lần (sổ cái chống trùng).'},
 api:{x:725,y:215,w:140,t:'API gợi ý',s:'FastAPI + LightGBM',lane:2,
  d:'Với mỗi người dùng: sinh khoảng 200 ứng viên từ 5 nguồn, tính 58 đặc trưng, LightGBM LambdaRank xếp hạng, rồi đổi điểm thành xác suất đã hiệu chuẩn và lọc theo ngưỡng.'},
 ui:{x:895,y:215,w:100,t:'Trang demo',s:'/reco',lane:2,
  d:'Trang "Luồng 2": chọn người dùng, xem gợi ý, mô phỏng hành vi và xem lý do từng gợi ý.'}};
/* Edges are polylines: [from, to, waypoints]. Straight when no waypoints. */
const EDGES=[['oracle','relay'],['relay','kafka'],['kafka','flink'],['flink','pg_rt'],['pg_rt','grafana'],
 ['kafka','spark',[[400,98],[400,150],[270,150],[270,215]]],['spark','bundle'],['bundle','pg_reco'],
 ['kafka','worker',[[490,98],[490,150],[522,150],[522,344],[545,344]]],['worker','pg_reco',[[615,320],[615,263]]],['pg_reco','api'],['api','ui']];
const NODE_STATUS={oracle:'oracle',relay:'relay',kafka:'kafka',flink:'flink',pg_rt:'postgres',grafana:'grafana',
 spark:'spark',pg_reco:'postgres',api:'reco_api',worker:'worker',bundle:'bundle',ui:'ui'};
PAGES.overview={
 selected:'flink',
 async mount(el){
  this.el=el;
  el.innerHTML=`<div class="grid g3" id="sum"></div>
   <div class="card mt"><h2>Hai luồng xử lý từ cùng một nguồn dữ liệu</h2>
    <div class="hint">Bấm vào từng khối để xem vai trò. Chấm xanh: đang chạy. Chấm vàng: tắt có chủ đích (Flink và Spark thay nhau vì giới hạn RAM). Chấm đỏ: lẽ ra phải chạy nhưng chưa chạy.</div>
    <svg class="diagram" viewBox="0 0 1030 400" id="dg"></svg></div>
   <div class="grid g-side mt" style="grid-template-columns:minmax(0,1fr) minmax(0,1fr)"><div class="card" id="detail"></div><div class="card"><h2>Cách đọc sơ đồ</h2>
    <div class="gap2 small" style="line-height:1.7">
     <div><b style="color:var(--s1)">Luồng 1 (trên)</b>: giao dịch đi qua Kafka và Flink, kết quả hiện sau vài giây. Dùng để theo dõi doanh thu và bắt gian lận ngay khi xảy ra.</div>
     <div><b style="color:var(--s2)">Luồng 2 (dưới)</b>: cùng sự kiện đó nuôi hệ gợi ý. Batch (Spark) tính hồ sơ dài hạn, worker cập nhật phiên theo thời gian thực, API ghép cả hai để xếp hạng.</div>
     <div>Vì sao tách hai luồng? Cảnh báo gian lận cần trễ vài giây, còn hồ sơ người dùng cần nhìn lại hàng tuần; hai yêu cầu này cần hai cách xử lý khác nhau.</div></div></div></div>`;
  await this.refresh();
 },
 every:8000,
 async refresh(){
  const s=await api('/api/status');window.__status=s;this.draw(s);
 },
 draw(s){
  const by=Object.fromEntries(s.components.map(c=>[c.key,c]));
  const up=n=>{const k=NODE_STATUS[n];return k?by[k]?.up:null};
  let svg=`<rect class="lane" x="10" y="14" width="1010" height="110" rx="12"/><text class="lane-t" x="24" y="34">LUỒNG 1 · THỜI GIAN THỰC (THANH TOÁN VÀ GIAN LẬN)</text>
   <rect class="lane" x="10" y="180" width="1010" height="200" rx="12"/><text class="lane-t" x="24" y="372">LUỒNG 2 · GỢI Ý SẢN PHẨM (BATCH + THEO PHIÊN)</text>`;
  for(const [a,b,way] of EDGES){const A=NODES[a],B=NODES[b];
   const pts=way||[[A.x+A.w,A.y+24],[B.x-4,B.y+24]];
   svg+=`<path class="edge" d="M${pts.map(q=>q.join(',')).join(' L')}" marker-end="url(#ar)" stroke-linejoin="round"/>`}
  svg=`<defs><marker id="ar" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="var(--mut)"/></marker></defs>`+svg;
  for(const [k,n] of Object.entries(NODES)){const st=up(k);
   svg+=`<g class="node ${this.selected===k?'sel':''}" data-n="${k}"><rect x="${n.x}" y="${n.y}" width="${n.w}" height="48" rx="9"/>
    <circle cx="${n.x+n.w-12}" cy="${n.y+12}" r="4.5" fill="${st==null?'var(--grid)':st?'var(--good)':(by[NODE_STATUS[k]].standby?'var(--warn)':'var(--bad)')}"/>
    <text x="${n.x+10}" y="${n.y+21}">${esc(n.t)}</text><text class="sm" x="${n.x+10}" y="${n.y+37}">${esc(n.s.length>22?n.s.slice(0,21)+'…':n.s)}</text></g>`}
  const dg=$('#dg');dg.innerHTML=svg;
  dg.querySelectorAll('.node').forEach(g=>g.onclick=()=>{this.selected=g.dataset.n;this.draw(s)});
  const n=NODES[this.selected],c=by[NODE_STATUS[this.selected]];
  $('#detail').innerHTML=`<h2>${esc(n.t)} <span class="mut b" style="font-size:12px">· ${esc(n.s)}</span></h2>
   <div class="hint">${c?`<span class="dot ${c.up?'on':c.standby?'':'off'}" ${c.standby?'style="background:var(--warn)"':''}></span> ${c.up?'đang chạy':c.standby?'đang tắt có chủ đích':'chưa chạy'} · ${esc(c.detail)}`:'khối này không có kiểm tra trạng thái'}</div>
   <p style="margin:0 0 10px;line-height:1.65">${esc(n.d)}</p>${c&&!c.up?`<div class="small mut">Bật bằng: ${copyCmd(c.hint)}</div>`:''}`;
  const need=s.components.filter(c=>!c.standby),total=need.length,ok=need.filter(c=>c.up).length;
  const ctl=by.model;
  $('#sum').innerHTML=kpi('Thành phần đang chạy',`${ok}/${total}`,'xem tab Vận hành để bật thêm')+
   kpi('Chế độ',{demo:'Demo',backfill:'Backfill',idle:'Rảnh'}[s.mode],'Flink và Spark không chạy cùng lúc do giới hạn RAM')+
   kpi('Model gợi ý',ctl.up?esc(ctl.detail):'chưa có','LightGBM LambdaRank, 58 đặc trưng');
 }};
