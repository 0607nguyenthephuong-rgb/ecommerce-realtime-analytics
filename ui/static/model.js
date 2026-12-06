/* Model results: training curve, comparison with baselines, features, calibration. */
PAGES.model={
 async mount(el){
  const r=await api('/api/model-report'+(this.sel?'?model='+this.sel:''));this.sel=r.model;
  const t=r.training,e=r.evaluation,c=r.calibration,m=r.manifest;
  const opts=r.versions.map(v=>`<option value="${v}" ${v===r.model?'selected':''}>${v}</option>`).join('');
  const base=e.baselines,grp=e.by_user_group;
  const comp=(x,b)=>[{label:'Mô hình LightGBM',value:x['ndcg@20'],color:'var(--s1)'},{label:'Điểm truy hồi (RRF)',value:b.retrieval_rrf['ndcg@20'],color:'var(--s2)'},{label:'Phổ biến 7 ngày',value:b.popularity_7d['ndcg@20'],color:'var(--mut)'}];
  const rec=(x,b)=>[{label:'Mô hình LightGBM',value:x['recall@20'],color:'var(--s1)'},{label:'Điểm truy hồi (RRF)',value:b.retrieval_rrf['recall@20'],color:'var(--s2)'},{label:'Phổ biến 7 ngày',value:b.popularity_7d['recall@20'],color:'var(--mut)'}];
  const hist=t.history.map(h=>({x:h.epoch,train:h['training:ndcg@20'],valid:h['valid:ndcg@20']}));
  const imp=t.feature_importance;
  el.innerHTML=`<div class="row"><div class="grow"><b>Phiên bản mô hình:</b> <select id="ver">${opts}</select> <span class="mut small">dữ liệu huấn luyện: ${esc(m.dataset_version)}</span></div></div>
  <div class="grid g6 mt">${kpi('Truy vấn huấn luyện',fmt(m.train_groups),fmt(m.train_rows)+' dòng ứng viên')+kpi('Truy vấn kiểm định',fmt(m.validation_groups),'dừng sớm theo tập này')+
   kpi('Truy vấn kiểm tra',fmt(e.queries),fmt(e.positive_queries)+' truy vấn có lượt mua')+kpi('Epoch tốt nhất',fmt(t.best_epoch),'trên '+fmt(t.history.length)+' epoch')+
   kpi('NDCG@20',fmt(e['ndcg@20'],3),'Recall@20 '+fmt(e['recall@20'],3))+kpi('Trần của truy hồi',pct(e.candidate_recall,0),'lượt mua nằm trong 200 ứng viên')}</div>
  <div class="grid g2 mt"><div class="card"><h2>Quá trình huấn luyện</h2><div class="hint">NDCG@20 trên tập huấn luyện và tập kiểm định theo từng epoch. Khi đường kiểm định ngừng tăng, huấn luyện dừng sớm để tránh học thuộc.</div>${legend([{name:'huấn luyện',color:'var(--s1)'},{name:'kiểm định',color:'var(--s2)'}])}<div id="cv"></div></div>
   <div class="card"><h2>Đặc trưng quan trọng nhất</h2><div class="hint">Phần đóng góp (gain) của mỗi đặc trưng vào các quyết định của cây</div><div id="imp"></div></div></div>
  <div class="card mt"><h2>So với các cách xếp hạng đơn giản</h2><div class="hint">Cùng tập kiểm tra, cùng 20 vị trí đầu. Cao hơn là tốt hơn. Model phải thắng hai baseline này thì mới đáng dùng.</div>
   <div class="grid g3"><div><div class="b">Tất cả (${fmt(e.positive_queries)} truy vấn có mua)</div>${groupBars([{title:'NDCG@20',bars:comp(e,base)},{title:'Recall@20',bars:rec(e,base)}],{max:.6})}</div>
   <div><div class="b">Có hồ sơ dài hạn (${fmt(grp.eligible.positive_queries)})</div>${groupBars([{title:'NDCG@20',bars:comp(grp.eligible,grp.eligible.baselines)},{title:'Recall@20',bars:rec(grp.eligible,grp.eligible.baselines)}],{max:.6})}</div>
   <div><div class="b">Chưa có hồ sơ (${fmt(grp.not_eligible.positive_queries)})</div>${groupBars([{title:'NDCG@20',bars:comp(grp.not_eligible,grp.not_eligible.baselines)},{title:'Recall@20',bars:rec(grp.not_eligible,grp.not_eligible.baselines)}],{max:.6})}</div></div></div>
  <div id="cal"></div>
  <div class="card mt"><h2>Giới hạn cần nói rõ</h2><ul style="margin:6px 0 0;padding-left:20px;line-height:1.8">
   <li><b>Trần của bước truy hồi:</b> chỉ ${pct(e.candidate_recall,0)} lượt mua nằm trong danh sách ứng viên; phần còn lại mô hình không thể cứu. Muốn tốt hơn cần cải thiện bước sinh ứng viên.</li>
   <li><b>Quy mô dữ liệu:</b> mẫu khoảng 100 nghìn sự kiện của một tháng (lấy theo người dùng); kết quả là của mẫu này, chưa phải của dữ liệu thật.</li>
   <li><b>Chỉ ${fmt(e.positive_queries)} trong ${fmt(e.queries)} truy vấn kiểm tra có lượt mua</b> (còn lại không có mua trong 24 giờ), nên chênh lệch nhỏ giữa các nhóm cần đọc thận trọng.</li>
   <li><b>Chưa chạy A/B thật:</b> đo ngoại tuyến, chưa đo ảnh hưởng đến người dùng thật.</li></ul></div>`;
  $('#ver').onchange=e=>{this.sel=e.target.value;go()};
  lineChart($('#cv'),{points:hist,lines:[{k:'train',color:'var(--s1)',name:'huấn luyện'},{k:'valid',color:'var(--s2)',name:'kiểm định'}],area:false,ymin:Math.floor(Math.min(...hist.map(h=>Math.min(h.train,h.valid)).slice(3))*10)/10,xf:x=>'epoch '+fmt(x),yf:v=>fmt(v,2),mark:{x:t.best_epoch,label:'tốt nhất'}});
  $('#imp').innerHTML=hbars(imp.slice(0,10).map(f=>({label:FEATURE_VN[f.feature]||f.feature,value:f.gain_share,text:pct(f.gain_share,1)})),{});
  if(c)this.calibration(c);else $('#cal').innerHTML='<div class="card mt"><h2>Hiệu chuẩn xác suất</h2><div class="empty">Phiên bản này chưa được hiệu chuẩn (chạy <code>recommendation.cli calibrate</code>).</div></div>';
 },
 calibration(c){
  const rel=c.test.reliability,th=c.test.thresholds.filter(x=>x.min_probability>0);
  $('#cal').innerHTML=`<div class="card mt"><h2>Từ điểm xếp hạng đến xác suất</h2><div class="hint">Điểm LambdaRank chỉ cho biết thứ tự. Hiệu chuẩn Platt (hồi quy logistic trên tập kiểm định) đổi điểm thành xác suất "sản phẩm được thêm giỏ hoặc mua trong 24 giờ" mà không đổi thứ tự.</div>
   <div class="grid g2"><div><div class="b">Dự đoán so với thực tế</div><div class="small mut">10 nhóm chia theo xác suất dự đoán trên tập kiểm tra. Hai thanh càng bằng nhau thì càng chuẩn. Sai số ECE = ${fmt(rel.ece,5)}.</div>
     ${legend([{name:'dự đoán',color:'var(--s1)'},{name:'thực tế',color:'var(--s2)'}])}${groupBars(rel.bins.slice(-6).map((b,i)=>({title:'Nhóm '+(rel.bins.length-5+i)+'/'+rel.bins.length+(i===5?' · xác suất cao nhất':''),bars:[{label:'dự đoán',value:b.predicted,color:'var(--s1)',text:pct(b.predicted,3)},{label:'thực tế',value:b.observed,color:'var(--s2)',text:pct(b.observed,3)}]})),{})}
     <div class="small mut mt">Chỉ hiển thị 6 nhóm cao nhất; 4 nhóm thấp nhất đều dưới 0,02% và gần như không có lượt mua. Nhóm cao nhất bị dự đoán hơi cao hơn thực tế.</div></div>
    <div><div class="b">Đặt ngưỡng tối thiểu thì được gì, mất gì</div><div class="small mut">Chỉ gợi ý khi đủ tự tin: càng cao thì càng chính xác nhưng càng ít truy vấn có gợi ý.</div>
     <div class="small b mt">Tỉ lệ truy vấn còn có gợi ý</div><div id="t1"></div><div class="small b" style="margin-top:8px">Độ chính xác của mục giữ lại</div><div id="t2"></div></div></div>
   <table class="mt"><thead><tr><th>Ngưỡng</th><th class="r">Truy vấn còn có gợi ý</th><th class="r">Mục trung bình</th><th class="r">Độ chính xác</th></tr></thead><tbody>${c.test.thresholds.map(x=>`<tr><td>${x.min_probability}</td><td class="r">${pct(x.queries_with_items,0)}</td><td class="r">${fmt(x.avg_items_per_served_query,1)}</td><td class="r">${x.precision_of_kept_items==null?'–':pct(x.precision_of_kept_items,2)}</td></tr>`).join('')}</tbody></table></div>`;
  const pts=th.map(x=>({x:x.min_probability,cov:x.queries_with_items,prec:x.precision_of_kept_items||0}));
  $('#t1').innerHTML='';
  lineChart($('#t1'),{points:pts,lines:[{k:'cov',color:'var(--s1)',name:'truy vấn còn có gợi ý'}],area:false,xf:x=>'≥ '+fmt(x,3),yf:v=>pct(v,0)});
  lineChart($('#t2'),{points:pts.filter(p=>p.cov>0),lines:[{k:'prec',color:'var(--s2)',name:'độ chính xác'}],area:false,xf:x=>'≥ '+fmt(x,3),yf:v=>pct(v,1)});
 }};
