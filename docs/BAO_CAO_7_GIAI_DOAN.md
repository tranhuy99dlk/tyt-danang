# Báo cáo phân tích theo 7 giai đoạn vòng đời phân tích dữ liệu lớn

**Đề tài:** Tiếp cận trạm y tế xã/phường Đà Nẵng cũ (56 xã/phường, bản đồ hành chính trước 01/01/2025)
**Học phần:** MIS5007 – Dữ liệu lớn và Ứng dụng · **Người đọc chính:** Ban lãnh đạo Sở Y tế

Quy ước trong báo cáo:
- **Dữ liệu**: con số có trích file nguồn trong ngoặc, ví dụ (`3_mo_ta_kpi/kpi_tong_hop_spark.csv`). Bảng nằm ở `outputs/tables/<thư mục>/`.
- **Giả định**: mang mã A1–A22 (bảng đầy đủ ở [CLAUDE.md](../CLAUDE.md)).
- **Đánh giá của nhóm**: nhận định không đo được bằng dữ liệu, ghi rõ là đánh giá.
- WorldPop là **ước tính mô hình**, không phải số đếm đầu người. Số sau 2024 là **dự báo**, luôn kèm khoảng 80%.

Phần kỹ thuật chi tiết (kiến trúc, lý do từng lựa chọn): [KIEN_TRUC.md](KIEN_TRUC.md). Cách chạy: [HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md). Demo: [HUONG_DAN_DEMO.md](HUONG_DAN_DEMO.md).

---

## Giai đoạn 1 · Xác định vấn đề và mục tiêu

### 1.1 Bài toán nghiệp vụ

Từ 01/01/2025, Nghị quyết 1251/NQ-UBTVQH15 sắp xếp 56 xã/phường của Đà Nẵng cũ thành 47 đơn vị. 17 xã được gộp thành 8 đơn vị mới
(`data/reference/nq1251_sap_xep.csv`). Mỗi xã/phường có một trạm y tế (TYT), nên câu hỏi đặt ra là: mạng lưới 56 trạm đang phục vụ
dân đến đâu, và nên điều chỉnh thế nào. Câu hỏi quản lý được tách thành bốn câu:

| Câu hỏi | Loại phân tích | Trả lời ở |
|---|---|---|
| Bao nhiêu % dân sống trong 3 km tới trạm gần nhất? | Mô tả | Giai đoạn 5, KPI |
| Ai ở ngoài, ở đâu? | Mô tả + chẩn đoán | vùng lõm, KPI theo xã |
| Vì sao họ ở xa (địa hình hay dân cư phân tán)? | Chẩn đoán | `4_chan_doan/white_zones.csv` |
| Đặt thêm trạm ở đâu, trạm nào cần rà soát gộp, đến 2030 thay đổi gì? | Khuyến nghị + dự báo | `5_khuyen_nghi/`, `6_du_bao/` |

### 1.2 Bên liên quan

| Bên liên quan | Vai trò với kết quả | Nguồn xác định |
|---|---|---|
| Ban lãnh đạo Sở Y tế | Người ra quyết định: đặt thêm trạm, rà soát gộp trạm, ưu tiên đầu tư | đề bài học phần |
| Trạm y tế và UBND xã/phường | Bị tác động trực tiếp khi gộp hoặc đặt thêm trạm | đánh giá của nhóm |
| Người dân, đặc biệt người 60+ | Đối tượng hưởng lợi; nhóm 60+ được tính riêng (A3) | đánh giá của nhóm |
| Nhóm phân tích | Vận hành pipeline, cập nhật số hằng năm | đề bài học phần |

### 1.3 Quy trình hiện tại, điểm nghẽn và cơ hội

- **Quy trình hiện tại của Sở Y tế:** dự án **chưa có tài liệu** mô tả Sở đang lập kế hoạch mạng lưới trạm thế nào. Đây là câu hỏi mở cần hỏi Sở,
  nhóm không tự giả định.
- **Điểm nghẽn thấy được từ dữ liệu:**
  - Không có lưới dân số chính thức theo ô. Số liệu dân số chính thức chỉ có theo đơn vị hành chính (`data/reference/dan_so_chinh_thuc_nq1251.csv`),
    nên không đo được khoảng cách từ nhà dân tới trạm.
  - Ranh giới hành chính đang đổi: ranh giới OSM mốc 31/12/2024 đã vẽ theo bản đồ sau sáp nhập, chỉ khớp 45/56 xã. Nhóm phải dùng GADM 4.1 (A12, `1_du_lieu_nguon/qa_boundaries.csv`).
  - Toạ độ trạm là file nhập tay: 65 dòng, trong đó 9 dòng là tiêu đề / tên quận (`2_chat_luong/spark_so_dong_theo_nguon.csv`).
- **Cơ hội:** dữ liệu mở đủ chi tiết đã có sẵn: WorldPop lưới 100 m cho 10 năm, mạng đường OSM, độ cao. Thời điểm sắp xếp hành chính là lúc cần
  đánh giá lại mạng lưới.

### 1.4 Quyết định hành động và KPI

| Quyết định cụ thể | KPI dùng để quyết định | Baseline năm 2024 (dữ liệu) |
|---|---|---|
| Có cần đặt thêm trạm không, đặt ở đâu | % dân trong 3 km đường chim bay (KPI chính, A1) | **98,69%** |
| | % dân trong 3 km theo mạng đường | 96,10% |
| | % dân tới trạm trong 15 phút xe máy | 99,71% |
| | Dân cách trạm > 5 km (vùng trắng) | 2.624 người |
| | Dân cần > 20 phút xe máy (vùng lõm, A18) | 1.790 người |
| Ưu tiên địa bàn nào | Chênh lệch phường – xã miền núi (3 km, chim bay) | 51,84 điểm % |
| Rà soát gộp trạm | Số TYT có ≥ 6 CSKCB trong 2 km (A15) | 17/56 trạm |
| | Ứng viên nên gộp theo 3 điều kiện (A22); số trạm còn lại; % dân trong 3 km sau khi gộp | 12/17 trạm; 44 trạm; 98,69% |
| Chuẩn bị cho 2030 | % dân trong 3 km năm 2030 nếu giữ 56 trạm (**dự báo**) | 98,69% |

Nguồn: `3_mo_ta_kpi/kpi_tong_hop_spark.csv`, `5_khuyen_nghi/ung_vien_gop_tram.csv`, `5_khuyen_nghi/so_sanh_gop_tram_nq1251.csv`, `6_du_bao/access_2030_total.csv`.

**Mức mục tiêu:** không có văn bản quy định "x% dân trong 3 km", và ngưỡng 3 km là giả định nhóm chốt (A1). Vì vậy báo cáo không đặt mục tiêu
cứng. Báo cáo đưa ra **các mức tham khảo đã tính được**: thêm 5 trạm thì 99,53%, thêm 10 trạm thì 99,82% (`5_khuyen_nghi/greedy_before_after.csv`).
Khi Sở có tiêu chí khác, đổi ngưỡng trong `tham_so.toml` rồi chạy lại (mục 5.5).
Khi Sở đặt mục tiêu (ví dụ 99,8% dân) hoặc chỉ tiêu số trạm (ví dụ 60 trạm), nhập thẳng con số đó: máy trả lời cần thêm mấy điểm và đặt ở đâu (A21).

---

## Giai đoạn 2 · Xác định và thu thập dữ liệu

### 2.1 Danh mục dữ liệu (data inventory)

| Nguồn | Loại theo khung | Định dạng gốc | Khối lượng (dữ liệu) | Tần suất cập nhật | Giấy phép / quyền truy cập |
|---|---|---|---|---|---|
| WorldPop R2025A 100 m (S1) | Bên ngoài, có cấu trúc (raster) | GeoTIFF | 11 file; 3.006.720 pixel × năm | Hằng năm | CC BY 4.0, tải tự do |
| WorldPop R2025A 1 km: tổng dân + nhóm tuổi | Bên ngoài, raster | GeoTIFF | 16 + 112 file; 454.656 dòng | Hằng năm, có số chiếu 2025–2030 | CC BY 4.0 |
| OpenStreetMap qua Overpass (S2): ranh giới, mạng đường | Bên ngoài, bán cấu trúc | JSON | 236.981 nút, 253.466 cạnh đồ thị | Liên tục (cộng đồng sửa) | ODbL 1.0 |
| GADM 4.1 cấp 3 | Bên ngoài, vector | GeoJSON | 56 đa giác dùng | Theo phiên bản | Chỉ học thuật, không phân phối lại |
| AWS Terrain Tiles z11 | Bên ngoài, raster | PNG mã hoá độ cao | 12 ô | Gần như cố định | Ghi nguồn |
| Toạ độ 56 trạm (`location-tyt.xlsx`) | "Nội bộ" – nhóm nhập tay theo Cổng dữ liệu Đà Nẵng (A13) | Excel | 65 dòng | Khi trạm đổi vị trí | Giấy phép cổng dữ liệu chưa xác nhận |
| Danh sách 30 CSKCB (`danh-sach-cskcb.xlsx`) | Do người dùng cung cấp, nguồn Sở Y tế (A17) | Excel | 30 dòng | Không rõ | Chưa đối chiếu công bố gốc |
| Danh mục 56 trạm, dân số NQ 1251, 8 đơn vị gộp, 15 gói dịch vụ TT 30/2024 | Tham chiếu | CSV, PDF | 56 / 17 / 11 / 15 dòng | Theo văn bản | Văn bản nhà nước |
| Nguồn nội bộ dạng giao dịch, CRM, log (ví dụ lượt khám tại trạm) | Nội bộ | – | **không có** | – | Chưa được cung cấp |
| Dữ liệu dòng (sự kiện, cảm biến) | Dòng | – | **không có** | – | Bài toán không có nguồn này |

Nguồn số liệu: `data/manifest_raw.csv` (158 file đã tải, 1.066 MB, có URL, SHA-256, giờ tải, giấy phép; 3 file trong đó không còn trên máy và không code nào
đọc: `stations_2024-12-31.json`, `stations_current.json` của OSM, dọn ngày 20/12/2026, khôi phục bằng `git checkout` (mục 5.6), và
`vnm_pop_2025_CN_100m_R2025A_v1.tif`, đã không còn trên máy từ trước 19/12/2026) và
`1_du_lieu_nguon/spark_bang_da_doc.csv` (số dòng Spark đọc từ mỗi bảng Bronze).

### 2.2 Đánh giá nguồn dữ liệu

Các ô dưới đây là **đánh giá của nhóm**, trừ chỗ có trích file.

| Nguồn | Liên quan | Truy cập | Chất lượng | Nhạy cảm | Chi phí thu nhận |
|---|---|---|---|---|---|
| WorldPop 100 m | Cao: là mẫu số (dân) của mọi KPI | Mở | Ước tính mô hình, lệch số liệu NQ 1251 khoảng 21% (MAPE, `2_chat_luong/qa_official_population.csv`) | Thấp: ô 100 m, không có cá nhân | Thấp: tải tự động |
| OSM mạng đường | Cao: khoảng cách theo đường | Mở | Có cả cao tốc dù xe máy không được đi (A6); 97,54% nút thuộc thành phần liên thông lớn nhất (`1_du_lieu_nguon/qa_network.csv`) | Thấp | Thấp |
| GADM | Trung bình: chỉ để gán ô vào xã | Mở, học thuật | Ranh giới thô: 8 trạm nằm ngoài ranh giới xã của chính nó (`7_kiem_chung/qa_summary.csv`) | Thấp | Thấp |
| Toạ độ trạm nhập tay | Cao: vị trí cung cấp dịch vụ | Nhóm tự nhập | 56/56 trạm có toạ độ hợp lệ; chưa kiểm chứng thực địa (A13) | Thấp | Trung bình: công nhập tay |
| CSKCB | Trung bình: chỉ dùng cho A15 | Người dùng cung cấp | Thiếu phòng khám tư nhỏ, nên số đếm là sàn dưới (A17) | Thấp | Thấp |
| Lượt khám tại trạm (không có) | Rất cao: đo nhu cầu thật | Phải xin Sở | – | Cao: dữ liệu sức khoẻ cá nhân | Cao: thủ tục, ẩn danh hoá |

### 2.3 Phương pháp chuyển đổi dữ liệu nhiều nguồn: đã làm gì, có thông tin gì, vì sao

**Vấn đề:** dữ liệu đến từ 5 loại định dạng khác nhau (GeoTIFF, JSON Overpass, GeoJSON, PNG độ cao, Excel), nhưng Spark chỉ đọc tốt CSV, JSON và Parquet.

**Cách làm: mỗi loại nguồn có một bộ chuyển đổi riêng, tất cả đổ về cùng một "hợp đồng Bronze" chung.**

| Bộ chuyển đổi (`scripts/1_thu_thap/`, Python) | Đầu vào | Đầu ra Bronze | Giữ nguyên gì |
|---|---|---|---|
| Raster → bảng pixel (`1b_chuyen_doi_bronze.py`) | GeoTIFF WorldPop 100 m và 1 km | `worldpop/pop_100m_raw.csv`: year, row, col, pop_raw | Mọi giá trị, **kể cả mã NoData −99999** |
| Excel → CSV nguyên văn (`1b`) | `location-tyt.xlsx`, `danh-sach-cskcb.xlsx` | `co_so_y_te/tyt_raw.csv`: dong_excel, cot1, cot2, cot3 | Số dòng Excel và chuỗi gốc, **kể cả dòng tiêu đề** |
| Overpass JSON → đồ thị + ranh giới (`1c_tra_cuu_khong_gian.py`) | JSON đường, ranh giới | `duong_nut.csv`, `duong_canh.csv`, `ranh_gioi_56_xa.geojson` | Hình học gốc; tốc độ theo loại đường (A6) |
| Độ cao + đa giác → bảng tra cứu pixel (`1c`) | Terrain Tiles, GADM | `o_luoi_100m.csv`: ô → xã, độ cao, độ dốc, nút đường gần nhất | Toạ độ gốc; xã rỗng nếu pixel ngoài 56 xã |

**Hợp đồng Bronze chung** cho mọi nguồn:
1. Đường dẫn `bronze/source_system=<nguồn>/ingestion_date=<ngày nạp>/`. Bronze chỉ thêm, không sửa, nên mỗi lần nạp lại là một thư mục mới.
2. File gốc có SHA-256 trong `data/manifest_raw.csv`. Bảng Bronze nào sinh từ file gốc nào ghi ở `1_du_lieu_nguon/bronze_danh_muc.csv`.
3. **Không sửa giá trị nào** ở Bronze. Việc quyết định dòng nào sạch, dòng nào lỗi là của Spark Bước 2, có mã lý do.
4. Spark Bước 1 đọc mọi bảng bằng **schema khai báo** (`b1_doc.py`), không để Spark tự đoán kiểu.

**Có thông tin gì sau khi chuyển đổi** (`1_du_lieu_nguon/spark_bang_da_doc.csv`): 11 bảng CSV. tổng cộng 4.252.689 dòng, cùng 1 file GeoJSON có 56 đa giác.
Bảng lớn nhất là `pop_100m_raw` với 3.006.720 dòng (10 năm × 300.672 pixel của hộp bao).

**Vì sao làm như vậy:**
- Spark không đọc trực tiếp GeoTIFF hay Excel. Đổi sang CSV **giữ nguyên giá trị** thì kiểm tra chất lượng vẫn nằm trong Spark và có mã lý do,
  thay vì bị lọc ngầm trong bước chuyển đổi.
- Giữ NoData và dòng tiêu đề Excel ở Bronze thì đếm được chính xác bao nhiêu dòng bị loại và vì sao (Giai đoạn 3), đồng thời đối soát bảo toàn được:
  dòng thô = dòng sạch + dòng bị loại.
- Hợp đồng chung giúp thêm nguồn mới mà không phải sửa Bước 2–5.

**Gắn thêm nguồn Database hoặc Event** (đề xuất, **chưa làm** vì bài toán không có nguồn này):
- *Database* (ví dụ hệ thống quản lý khám chữa bệnh của Sở): đọc bằng `spark.read.format("jdbc")` với câu truy vấn và schema khai báo, chia song song
  theo `partitionColumn`. **Chụp lại một bản vào Bronze** (`source_system=his/ingestion_date=…`) trước khi kiểm tra, để chạy lại cho cùng kết quả
  dù cơ sở dữ liệu nguồn đã đổi.
- *Event* (ví dụ lượt khám phát sinh theo thời gian thực): đọc bằng Spark Structured Streaming (`readStream` với schema khai báo, watermark theo thời
  điểm sự kiện), ghi nối tiếp vào Bronze. Bước 2–5 có thể chạy theo lô trên Bronze như hiện nay, hoặc trong `foreachBatch`.
- Lý do chưa làm: không có nguồn thật, và quy tắc dự án là không tạo dữ liệu giả. Nhịp ra quyết định của bài toán là theo năm (Giai đoạn 5.2),
  nên xử lý theo lô là đủ.

---

## Giai đoạn 3 · Tích hợp, làm sạch và chuẩn bị dữ liệu

### 3.1 Khám phá phân bố

| Quan sát | Số liệu | Ý nghĩa cho xử lý |
|---|---|---|
| Phần lớn pixel trong hộp bao không thuộc phạm vi | 2.598.456 / 3.006.720 dòng dân số 100 m (86,4%) là NoData hoặc ngoài 56 xã (`2_chat_luong/spark_so_dong_theo_nguon.csv`) | Phải tách "ngoài phạm vi" khỏi "lỗi", nếu không sẽ thành "3 triệu dòng lỗi" |
| Ô có dân thực sự ít | 41.221 ô 100 m có dân trong 56 xã | Bảng phân tích chỉ khoảng 41 nghìn dòng mỗi năm, nhỏ hơn nhiều so với Bronze |
| Dân rất gần trạm, nhưng có đuôi dài | Trung vị 611 m, p95 1.984 m (`3_mo_ta_kpi/kpi_tong_hop_spark.csv`) | Phải báo cáo cả p95, không chỉ trung bình |
| Lệch so với số liệu chính thức | MAPE 21,0% năm 2024; chỉ 2/17 bản ghi trong ±3% (`2_chat_luong/qa_official_population.csv`) | Quy tắc ±3% chỉ cảnh báo, không loại (A11) |
| Dân 60+ | 134.755 / 1.177.774 người (11,4%) năm 2024 | KPI riêng cho 60+ (A3) |

### 3.2 Làm sạch

Spark Bước 2 (`b2_kiem_tra_lam_sach.py`) kiểm tra từng dòng theo mã lý do:

| Nhóm kiểm tra theo khung | Mã lý do | Kết quả lần chạy (`2_chat_luong/spark_quarantine_tong_hop.csv`) |
|---|---|---|
| Dữ liệu thiếu (Null) | `THIEU_KHOA`, `THIEU_TOA_DO`, `THIEU_GIA_TRI`, `THIEU_NUT_DUONG` | 0 dòng |
| Bản sao trùng lặp | `TRUNG_KHOA`, `TRUNG_TRAM` | 0 dòng |
| Sai định dạng / kiểu | `SAI_KIEU_HOAC_SO_COT` (cột `_corrupt_record`), `SAI_DINH_DANG_TOA_DO` | 1 dòng: ô toạ độ "Column1…" không đúng mẫu |
| Sai miền giá trị | `NGOAI_HOP_BAO`, `QUAN_KHONG_HOP_LE`, `NAM_NGOAI_PHAM_VI`, `GIA_TRI_KHONG_DUONG` | 0 dòng |
| Không phải bản ghi | `KHONG_PHAI_BAN_GHI_TRAM` | 8 dòng tiêu đề / tên quận trong Excel |
| Ngoài phạm vi (**không phải lỗi**) | `GIA_TRI_AM_NODATA`, `NGOAI_56_XA` | 3.030.871 dòng, đưa vào `silver/excluded_records` |

**Kết quả:** chỉ có 9 dòng lỗi thật, tất cả nằm trong file nhập tay. 56/56 trạm sạch.

### 3.3 Tích hợp và tạo đặc trưng

Spark Bước 3 (`b3_bien_doi.py`) nối 6 nguồn bằng các khoá sau:

| Phép nối | Khoá | Kỹ thuật Spark |
|---|---|---|
| Dân số 100 m ↔ ô / xã | (row, col) | join, ô 1 km qua (k1_row, k1_col) |
| Ô ↔ 56 trạm, 30 CSKCB | không có khoá bằng nhau: tìm điểm gần nhất | `F.broadcast` + nối chéo (`BroadcastNestedLoopJoin`) |
| Ô ↔ mạng đường | nút đường gần nhất `nut_duong` | Dijkstra trên driver, rồi join lại vào Spark |
| Excel trạm ↔ danh mục 56 xã | tên xã chuẩn hoá (`norm_name`) | UDF + broadcast join |

Các đặc trưng nghiệp vụ được tạo:
- `dist_m`: khoảng cách chim bay, mét, toạ độ UTM 49N.
- `net_dist_m`, `net_time_min`: khoảng cách và thời gian theo đường.
- `detour`: hệ số vòng.
- `pop60`: dân 60+ (A3).
- `nhom`: phường / xã đồng bằng / xã miền núi (A7).
- `kc_cskcb_m`: khoảng cách tới CSKCB.

### 3.4 Nguyên tắc: không xoá điểm bất thường theo cảm tính

Pipeline chỉ loại dòng vi phạm một quy tắc đã định nghĩa. Các điểm bất thường **được giữ lại và gắn cờ**:
- 8 trạm nằm ngoài ranh giới xã của chính nó: giữ lại, vì có thể do ranh giới GADM thô.
- 1 trạm cách tâm dân cư xã hơn 3 km: giữ lại, ghi vào `7_kiem_chung/qa_summary.csv` với nhãn `CẦN XEM`.
- Lệch 21% giữa WorldPop và số liệu NQ 1251 là **cảnh báo**, không xoá.
- Ô rất đông dân và các cụm xa trạm chính là tín hiệu nghiệp vụ (vùng lõm, Giai đoạn 5), không phải nhiễu.
- Dòng NoData không bị xoá: chúng vào `excluded_records` kèm khoá tham chiếu, tra lại được bản gốc ở Bronze.

---

## Giai đoạn 4 · Lưu trữ và quản trị dữ liệu

### 4.1 Kiến trúc phân tầng

| Tầng theo khung | Tầng trong dự án | Định dạng | Dung lượng | Nội dung |
|---|---|---|---|---|
| Dữ liệu gốc | `data/raw/`, `data/reference/` | TIFF, JSON, XLSX, CSV | 1.066 MB tải về (`data/manifest_raw.csv`) | File gốc, không sửa, không xoá |
| Lake | `data/lake/bronze/` (hoặc HDFS `/mis5007/bronze`) | CSV, GeoJSON | 159 MB | Bản ghi thô, giữ nguyên giá trị |
| Đã chuẩn hoá (Parquet) | `data/lake/silver/` | Parquet Snappy, chia thư mục `year` / `ma_quan` | 42,0 MB trên HDFS (trước tối ưu 79,9 MB) | Dữ liệu sạch, quarantine, excluded |
| Phục vụ | `data/lake/gold/` + `outputs/tables/` | Parquet + CSV | Gold 3,2 MB | KPI, ma trận khoảng cách, đề xuất, dự báo |

**Vì sao tầng phục vụ là Gold Parquet + CSV, không phải Warehouse hay NoSQL:** Gold chỉ khoảng 3 MB, người dùng ít và đọc theo năm. Người dùng đã chốt
không dùng PostgreSQL/PostGIS (26/11/2026). Parquet và CSV đọc được bằng Excel và mọi công cụ BI, nên không cần thêm một hệ quản trị cơ sở dữ liệu.

### 4.2 Quản trị

| Yêu cầu | Đã làm | Chưa làm / đề xuất |
|---|---|---|
| Phân quyền | `data/raw`, `data/reference` khoá chỉ đọc trong VS Code; HDFS bật kiểm tra quyền | Cụm demo chạy bằng user `root`; triển khai thật cần tài khoản riêng và Kerberos / ACL |
| Chủ sở hữu | Mỗi nguồn ghi chủ sở hữu và giấy phép trong `data/manifest_raw.csv`: WorldPop (Univ. Southampton), OSM contributors, GADM, Sở Y tế (CSKCB), nhóm (toạ độ nhập tay) | Cần người chịu trách nhiệm cập nhật toạ độ trạm phía Sở |
| Thời gian lưu giữ | Bronze giữ lần nạp mới nhất và một lần trước đó (dọn bằng tay ngày 19/12/2026); quarantine giữ đến khi sửa ở nguồn | Chưa tự động xoá, vì lần nạp cũ giữ cả bản cũ của file người dùng nhập |
| Giấy phép | GADM không phân phối lại, nên `data/lake/` không đưa lên GitHub (`.gitignore`) | Báo cáo phải ghi "© OpenStreetMap contributors", CC BY 4.0 của WorldPop |
| Metadata | Schema khai báo trong `b1_doc.py`; `7_kiem_chung/tu_dien_du_lieu.csv` (ý nghĩa từng trường); `1_du_lieu_nguon/spark_bang_da_doc.csv` | – |
| Truy vết nguồn gốc (lineage) | Chuỗi đầy đủ, xem dưới bảng | – |

Chuỗi truy vết nguồn gốc gồm 5 mắt xích:
1. `data/manifest_raw.csv`: URL, SHA-256 và giờ tải của từng file gốc.
2. `1_du_lieu_nguon/bronze_danh_muc.csv`: file gốc nào sinh ra bảng Bronze nào.
3. Khoá trong `quarantine` / `excluded`: trỏ ngược lại dòng Bronze.
4. `outputs/run_manifest.csv`: script nào tạo file kết quả nào, số dòng, SHA-256.
5. `logs/`: mọi thứ in ra trong từng lần chạy.

---

## Giai đoạn 5 · Xử lý và phân tích

### 5.1 Chọn phương pháp theo câu hỏi nghiệp vụ

| Loại phân tích | Câu hỏi | Phương pháp | Kết quả chính (dữ liệu) |
|---|---|---|---|
| **Mô tả** | Bao nhiêu % dân trong 3 km? | KPI có trọng số dân: groupBy, phân vị có trọng số bằng hàm cửa sổ | 98,69% chim bay; 96,10% đường đi; 99,71% trong 15 phút; tỷ lệ gần như không đổi 2015–2024 (98,688% → 98,686%, `3_mo_ta_kpi/kpi_theo_nam_spark.csv`) |
| **Chẩn đoán** | Ai ở ngoài, vì sao? | Gom cụm ô xa trạm (`scipy.ndimage`), quy tắc địa hình / phân tán (A8) | 98 cụm cách trạm > 5 km với 2.623 người; 118 cụm cần > 20 phút với 1.788 người (`4_chan_doan/white_zones.csv`). Xã thấp nhất: Hòa Ninh 42,19% (đường đi 34,90%), Hòa Bắc 56,52% (`3_mo_ta_kpi/kpi_theo_xa_spark.csv`) |
| **Dự báo** | Đến 2030 thế nào? | So 4 mô hình bằng backtest; ETS tắt dần thắng (MAPE 0,234% dân số, 1,52% dân 60+, `6_du_bao/forecast_model_choice.csv`) | **Dự báo** dân 2030: 1.214.516 (80%: 1.205.428–1.223.605); dân 60+: 170.427 (80%: 163.210–177.645); tỷ lệ trong 3 km vẫn 98,69% nếu giữ 56 trạm |
| **Khuyến nghị** | Đặt thêm ở đâu? Rà soát trạm nào? | Tham lam bao phủ tối đa (A10), số điểm theo mục tiêu (A21); xét đủ 384 tổ hợp NQ 1251; quy tắc A15; phương án gộp theo quy tắc, so với NQ 1251 (A22, mục 5.7) | +5 trạm: 98,69% → 99,53%; gộp 56 → 47 không làm giảm tỷ lệ 3 km (98,69%) nhưng tăng trung vị từ 611 m lên 647–699 m (`5_khuyen_nghi/scenario_nq1251.csv`); 17 trạm rà soát, 14 đã gộp theo NQ 1251, 3 chưa gộp |

### 5.2 Nhịp xử lý: theo lô (batch)

| Tiêu chí | Bài toán này | Kết luận |
|---|---|---|
| Dữ liệu đổi bao lâu một lần | WorldPop hằng năm; OSM khi tải lại; toạ độ trạm khi trạm đổi | Không có dữ liệu thời gian thực |
| Quyết định ra bao lâu một lần | Kế hoạch mạng lưới theo năm, theo đợt sắp xếp hành chính | Độ trễ chấp nhận được tính bằng tuần |
| Chi phí | Một lần chạy khoảng 1 phút trên máy cá nhân (`7_kiem_chung/thoi_gian_5_buoc.csv`) | Không cần hạ tầng chạy liên tục |

→ Chọn **batch**. Near-real-time hay streaming chỉ đáng làm khi có dữ liệu sự kiện, ví dụ lượt khám từng ngày, và có quyết định cần phản ứng nhanh.
Bài toán này hiện không có cả hai.

### 5.3 Phương án xử lý: Spark pipeline 5 bước

```
[1. ĐỌC] ➔ [2. KIỂM TRA & LÀM SẠCH] ➔ [3. BIẾN ĐỔI] ➔ [4. TỔNG HỢP] ➔ [5. GHI]
```

| Bước | File | Việc chính | Kỹ thuật Spark |
|---|---|---|---|
| 1 · Đọc | `b1_doc.py` | Đọc 11 bảng CSV và 1 GeoJSON của Bronze | `StructType` khai báo, `PERMISSIVE` + `_corrupt_record`, `cache()` + `count()` |
| 2 · Kiểm tra & làm sạch | `b2_kiem_tra_lam_sach.py` | Kiểm Null / kiểu / miền giá trị / trùng; tách quarantine và excluded | `when` / `concat_ws` gắn mã lý do, `row_number` tìm bản trùng, broadcast join kiểm toàn vẹn tham chiếu |
| 3 · Biến đổi | `b3_bien_doi.py` | Chuẩn hoá UTM 49N, dân 60+; nối đa nguồn; cột nghiệp vụ; ghi Silver | `F.broadcast`, join, UDF; ghi rồi đọc lại Parquet chia thư mục `year` / `ma_quan` |
| 4 · Tổng hợp | `b4_tong_hop.py`, `b4_khuyen_nghi.py`, `b4_du_bao.py` | KPI, vùng lõm, khuyến nghị, dự báo, đối soát | `groupBy`, hàm cửa sổ (phân vị có trọng số), Spark SQL đối chiếu DataFrame API, `applyInPandas` |
| 5 · Ghi | `b5_ghi.py` | Ghi Gold, bảng CSV phục vụ, đo Parquet/CSV, kiểm tra ghi | Parquet Snappy `partitionBy`, cờ `_SUCCESS` |

**Điều chỉnh có lý do:** tầng Silver được ghi ở Bước 2 (bảng cách ly, đúng như khung quy định) và cuối Bước 3 (dữ liệu sạch), không dồn hết về Bước 5.
Lý do:
- Bước 4 đọc lại từ Parquet đã nén thay vì tính lại cả chuỗi từ 3 triệu dòng CSV.
- Nếu chạy hỏng giữa chừng, dữ liệu sạch vẫn còn.
- Bước 1–4 không ghi CSV hay Gold: mọi kết quả vào hàng chờ, Bước 5 ghi một lần. Nhờ vậy đối soát với bộ số đã chốt chạy được **trước** khi ghi.

**Tối ưu đã đo (27/11/2026):**

| Tối ưu | Đo được (trước → sau) | Kết quả đầu ra |
|---|---|---|
| `excluded_records` chỉ lưu khoá tham chiếu; bản gốc tra lại ở Bronze | Dung lượng file dữ liệu 57,7 MB → 16,3 MB (−72%). Bản cũ dao động 56–79 MB giữa các lần chạy vì thứ tự dòng thay đổi | Không đổi: quarantine vẫn giữ nguyên văn; bảng mẫu giống từng byte |
| Mỗi nguồn đếm một lượt theo (loại, lý do); bảng tổng hợp lý do lấy từ lượt đếm này | Bỏ 1 lượt quét / nguồn và 1 lượt quét toàn bộ 3 triệu dòng bị loại | Giống từng byte |
| Dòng mẫu lấy bằng `orderBy().limit(10)` mỗi nhóm | Bỏ hàm cửa sổ trên 3 triệu dòng dồn vào vài nhóm (lệch dữ liệu) | Giống từng byte |
| p50 và p95 của cùng một biến tính trong một lần quét cửa sổ | Số lần quét cửa sổ: 25 → 15 | Giống từng byte |
| Giải phóng bảng thô khỏi bộ nhớ đệm cuối Bước 2 | Bớt RAM cho Bước 3–5 (có ích khi executor YARN chỉ có 1 GB) | Không đổi |

**Thời gian chạy toàn pipeline Spark** trên MacBook Air M5, 5 cặp chạy xen kẽ ngày 27/11/2026. Log của code cũ lưu ngoài dự án; log của code mới ở `logs/spark_5_buoc_*.log`.

| Cặp | Thứ tự | Code cũ (4 giai đoạn) | Code mới (5 bước) | Tải máy (load average) |
|---|---|---|---|---|
| 1 | cũ trước | 232 giây | 138 giây | 15–21 |
| 2 | cũ trước | 154 giây | 84 giây | 13–21 |
| 3 | cũ trước | 73 giây | 68 giây | khoảng 13 |
| 4 | mới trước | 60 giây | 67 giây | 12 → 9 |
| 5 | mới trước | 51 giây | 47 giây | khoảng 8–9 |

Đọc bảng này như sau:
- Trong lúc đo, macOS chạy nền một tiến trình phân tích ảnh (`mediaanalysisd`) chiếm nhiều CPU, và tải máy giảm dần.
- Ba cặp đầu bản mới luôn chạy sau, tức lúc máy rảnh hơn, nên được lợi. Khi đảo thứ tự (cặp 4–5), chênh lệch đổi chiều.
- Kết luận trung thực: **tổng thời gian không đổi đáng kể**, chênh lệch nằm trong mức nhiễu của máy.
- Số job Spark gần như bằng nhau: 448 (cũ) và 439 (mới). Bước 1 mới đếm dòng ngay khi đọc nên thêm vài job, bù cho các lượt quét đã bỏ.
- Lợi ích chắc chắn của đợt tối ưu là **dung lượng lưu trữ** và **cấu trúc rõ theo 5 bước**. Mỗi bước có thời gian và số job riêng
  (`7_kiem_chung/thoi_gian_5_buoc.csv`), nên nếu cần tối ưu tiếp thì biết bắt đầu từ đâu: Bước 4 (KPI, khuyến nghị, dự báo) và Bước 2 (kiểm tra 3 triệu dòng)
  chiếm nhiều thời gian nhất.

**Đối soát:** 48/48 phép `ĐẠT` trên máy (`7_kiem_chung/doi_soat_spark.csv`). Chạy với executor trên YARN của cụm Docker: 47/47 `ĐẠT` (phép so với pyproj tự bỏ
vì container không có pyproj), 184 giây, ứng dụng `FINISHED` / `SUCCEEDED` (`logs/02_08_spark_20261126T165529Z.log`, `logs/hdfs_yarn_cli_sau_20261126T165855Z.log`).
Chạy lại sau khi đổi tên thư mục (27/11/2026): YARN 171 giây, 47/47 `ĐẠT` (`logs/spark_5_buoc_20261127T005707Z.log`).
Chạy lại với code cuối (20/12/2026, ngưỡng 3 km): HDFS 81 giây, YARN 195 giây, 47/47 `ĐẠT`, ứng dụng `FINISHED` / `SUCCEEDED` (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 8).
Tầng Silver trên HDFS giảm từ 79,9 MB (`logs/hdfs_yarn_cli_sau_20261126T160110Z.log`) xuống 42,0 MB.
 Ngoài hai bảng mới và hai bảng chỉ đổi thứ tự dòng hoặc thời gian đo, mọi bảng CSV kết quả
**giống từng byte** với trước khi tái cấu trúc (so bằng SHA-256).

### 5.4 Tối ưu quy trình vận hành và mã nguồn (14/12/2026)

**Mục tiêu đợt này:**
- Người mới học code đọc và vận hành được dự án.
- Việc kiểm tra trước khi dùng số không phải làm tay.
- **Kết quả không đổi.**

Đợt này không nhằm tăng tốc. Một vòng chạy mất khoảng một phút, không phải điểm nghẽn (đánh giá của nhóm).
Mọi số đo của mục này ở `logs/kiem_chung_toi_uu_code_20261214.log`: trước = mã nguồn ở commit `36db677`, sau = bản ngày 14/12/2026.

**Hiện trạng trước tối ưu – một vòng "chạy → kiểm tra → dùng số":**

| Bước | Ai làm | Cách làm | Thời gian |
|---|---|---|---|
| 1. Chạy | Máy | Cmd + Shift + B: `1b` → `1c` → Spark 5 bước → `bao_cao.py` | Spark 42–43 giây (log mục 5) |
| 2. Kiểm tra | Người | Mở 4 nơi, so với danh sách đã biết: dòng `Doi chieu NQ 1251 … KHOP` trong log Spark, `7_kiem_chung/doi_soat_spark.csv`, `7_kiem_chung/qa_summary.csv` (7 dòng `CẦN XEM` đã biết), `7_kiem_chung/kiem_tra_run_manifest.csv` | chưa có số |
| 3. Lấy số cho slide | Người | Mở 6 bảng: `kpi_tong_hop_spark.csv`, `greedy_before_after.csv`, `forecast_total_2030.csv`, `access_2030_total.csv`, `so_sanh_parquet_csv.csv`, `thoi_gian_5_buoc.csv` | chưa có số |
| 4. Đọc, sửa code | Người mới | Hàm dài nhất 260 dòng (`bao_cao.py: main`); 6 hàm dài trên 100 dòng; 27 hàm lồng trong hàm khác; ruff báo 49 chỗ viết nhiều lệnh trên một dòng và 1 tên biến dễ nhầm (log mục 1, 2) | – |
| 5. Trình diễn cụm (tuỳ chọn) | Người | `hdfs_yarn_cli.sh truoc` đưa **mọi** ngày nạp Bronze lên HDFS | – |

**Lãng phí tìm thấy:**

| Loại lãng phí | Ở đâu | Bằng chứng |
|---|---|---|
| Làm tay | Bước 2–3: mở 10 nơi sau mỗi lần chạy, tự so với danh sách đã biết, tự chép số | Bảng hiện trạng ở trên |
| Dễ phải làm lại | Hằng số định nghĩa lặp ở nhiều file. Ví dụ: hộp bao mở rộng `BBOX1K` ở 2 file; tên 3 nhóm địa bàn ở 2 file; ngưỡng 3 km và 5 km đổi ra mét (`R`, `RW`) ở 4 và 2 file. Sửa một nơi mà quên nơi kia thì kết quả lệch | Log mục 1 |
| Chuyển giao khó | Hàm dài, lồng nhau: muốn biết một bước làm gì phải đọc hết một hàm `chay` hoặc `main` dài 106–260 dòng (6 hàm trên 100 dòng, 27 hàm lồng) | Log mục 1 |
| Xử lý thừa | HDFS nhận mọi ngày nạp Bronze, trong khi Spark chỉ đọc ngày mới nhất. Ngày 27/11/2026 có 2 ngày nạp được đưa lên, chiếm 290,9 MiB | Log mục 6; `logs/hdfs_yarn_cli_sau_20261127T010000Z.log` |
| Chờ đợi | Không đáng kể: một vòng chạy khoảng một phút | Log mục 5 |

**Trạng thái mới (đã làm):**

| Thay đổi | Cách làm |
|---|---|
| Tự động hoá bước 2–3 | Thêm `scripts/3_bao_cao/tom_tat_ket_qua.py`. File này tự chạy cuối `chay_toan_bo.sh`, hoặc chạy riêng bằng task **4 – Tóm tắt kết quả**. Nó chỉ đọc bảng có sẵn và in một màn hình: 4 phép kiểm tra (7 phép từ ngày 19/12/2026, mục 5.5), các số chính kèm file nguồn, thời gian 5 bước, kết luận `SẴN SÀNG DEMO` / `CHƯA SẴN SÀNG`. Không ghi bảng CSV nào |
| Code chia hàm nhỏ, có mục lục | Mỗi file có một hàm mục lục ở cuối (`chay` cho file Spark, `main` cho file khác). Hàm mục lục gọi các hàm nhỏ theo thứ tự chạy |
| Một nơi cho hằng số | `common.py` thêm `MAIN_M`, `WHITE_M` (ngưỡng đổi ra mét), `NHOM_PHUONG`, `NHOM_DONG_BANG`, `NHOM_MIEN_NUI`, `BBOX1K` và hàm `ty_le_pct`. `spark_chung.py` thêm `nc.dung_luong`, `nc.xoa`, `nc.chuoi_ke_hoach` thay cho các đoạn code lặp |
| Một lệnh một dòng | Tách 49 chỗ viết nhiều lệnh trên một dòng. Trong `b1_doc.py`, đổi tên kiểu dữ liệu `I`, `D`, `St` thành `NGUYEN`, `THUC`, `CHUOI` |
| Tài liệu | `HUONG_DAN_DEMO.md` thêm 3 mục: chọn độ dài buổi demo, dùng sản phẩm sau buổi demo, đọc code cho người mới. Các tài liệu khác sửa theo code |

**Giữ nguyên:**
- Thứ tự các thao tác Spark và thứ tự quy tắc kiểm tra.
- Tên cột đầu ra và tên file.
- Tên các hàm mà tài liệu nhắc tới: `tach`, `khai_bao_schema`, `phan_vi`, `gan_nhat`, `DoThi`, `do_dinh_dang`, `doi_soat_tham_chieu`.
- `chay_spark.py` không đổi.

**Đo tác động (trước → sau):**

| Chỉ số | Trước | Sau | Nguồn |
|---|---|---|---|
| Kiểm tra sau mỗi lần chạy | mở 10 nơi, tự so | đọc 1 màn hình | `tom_tat_ket_qua.py` |
| Hàm dài nhất | 260 dòng (`bao_cao.py: main`) | 67 dòng (`bao_cao.py: chot_so_lieu`) | log mục 1 |
| Hàm dài trên 100 dòng / trên 60 dòng | 6 / 10 | 0 / 1 | log mục 1 |
| Hàm lồng trong hàm khác | 27 | 3 | log mục 1 |
| Hàm có độ phức tạp trên 15; độ phức tạp lớn nhất | 8; 49 | 1; 16 | log mục 1 |
| Số dòng trung bình mỗi hàm | 22,2 | 12,6 | log mục 1 |
| Dòng dài trên 150 ký tự | 218 | 42 | log mục 1 |
| Chỗ ruff báo (quy tắc mặc định) | 50 | 0 | log mục 2 |
| Tên hằng số định nghĩa lặp ở nhiều file | 9 | 3 (`NGAY`, và hai tên viết tắt `B`, `FY` của hằng số trong `common.py`) | log mục 1 |
| Tổng số dòng trong `scripts/**/*.py` | 2.928 | 3.727 (+27%) | log mục 1 |
| Bảng CSV và hình so với lần chạy 27/11/2026 | – | 45/51 bảng CSV và 8/8 hình giống từng byte. 6 bảng còn lại chỉ khác ngày nạp, giờ ghi, mã nội bộ của Spark (`year#…`), thời gian chạy | log mục 3 |
| Toàn bộ kết quả, kể cả nội dung Silver / Gold, so với code cũ chạy cùng ngày | – | 80/88 mục giống từng byte, gồm nội dung mọi bảng Silver và Gold. 8 mục còn lại (4 file kế hoạch thực thi, 4 bảng kiểm chứng) cũng khác giữa hai lần chạy cùng code cũ; bỏ giờ ghi, thời gian chạy và mã nội bộ của Spark thì giống nhau | log mục 4 |
| Spark | 439 job; 42–43 giây | 439 job (34/94/105/144/62); 42–43 giây | log mục 5 |

Đọc bảng này như sau:
- **Tổng số dòng tăng 27%**, vì mỗi dòng chỉ còn một lệnh, mỗi dòng có chú thích, và mỗi hàm mới thêm dòng định nghĩa. Mục tiêu là dễ đọc, không phải ít dòng.
- **Thời gian chạy không đổi.** Đợt này không nhằm tăng tốc.
- Thời gian tiết kiệm được khi không phải kiểm tra tay: **chưa có số**, vì chưa đo một người kiểm tra 10 nơi mất bao lâu.
  Lợi ích chắc chắn: không bỏ sót bước kiểm tra nào.
- Còn 3 hàm lồng:
  - `du_bao_mot_xa`: phải lồng để `applyInPandas` mang theo mô hình đã chọn.
  - `schema` trong `khai_bao_schema`.
  - `thuoc_quan` trong `1c`.
- Hàm phức tạp nhất còn lại (đo ngày 14/12/2026) là `ranh_gioi` trong `1c_tra_cuu_khong_gian.py` (độ phức tạp 16). Hàm này chọn nguồn ranh giới GADM hay OSM (A12). Ngày 19/12/2026 hàm này đã được tách (mục 5.6).

**Khuyến nghị tiếp theo và kế hoạch** (việc 1, 2, 4, 5 đã làm ngày 19/12/2026; việc 3 chưa làm, cần nhóm quyết):

| # | Việc | Tác động ước tính | Công sức | Cách kiểm |
|---|---|---|---|---|
| 1 | `hdfs_yarn_cli.sh truoc` chỉ đưa ngày nạp mới nhất lên HDFS (**đã làm**, mục 5.6) | Mỗi ngày nạp 145,5 MiB. Đưa 1 ngày thay vì mọi ngày: với 2 ngày nạp như 27/11/2026, giảm từ 290,9 MiB còn khoảng một nửa (log mục 6) | Nhỏ: sửa lệnh chép trong một file | `hdfs_yarn_cli.sh sau` chỉ liệt kê 1 ngày nạp; chạy lại trên YARN (task **Docker 3c**), đối soát không có dòng `LỆCH` |
| 2 | Hướng dẫn dọn Bronze **bằng tay**: giữ ngày nạp mới nhất và một ngày trước đó (**đã làm**, mục 5.6) | Ngày 14/12/2026 máy có 3 ngày nạp, 436,4 MiB; dọn còn 2 ngày thì bớt 145,5 MiB (log mục 6). Không tự động xoá, vì Bronze là tầng chỉ thêm, không sửa | Nhỏ: một đoạn hướng dẫn | `chay_toan_bo.sh` vẫn chạy, tóm tắt `SẴN SÀNG DEMO` |
| 3 | Chốt bộ tham chiếu mới khi cố ý đổi dữ liệu (dời trạm, năm WorldPop mới) | 34/48 phép đối soát so với bộ số 19/11/2026 (`7_kiem_chung/doi_soat_spark.csv`). Đổi ngưỡng, file trạm hoặc file CSKCB thì các phép này ghi `BỎ QUA`, màn hình tóm tắt vẫn dùng được nhưng mất một lớp đối chiếu. Đổi dữ liệu tải về thì chúng `LỆCH`. Có bộ tham chiếu theo ngày thì lấy lại được lớp đối chiếu này | Vừa: thư mục `tests/tham_chieu_<ngày>/` và một tham số chọn bộ tham chiếu | Màn hình tóm tắt |
| 4 | Tên cột và nhãn "3 km" đi theo ngưỡng | **Đã làm ngày 19/12/2026** theo yêu cầu của người dùng (mục 5.5). Trước đó có 128 dòng ghi cứng "3 km"/"3km" trong 8 file, kể cả chú thích (log mục 7) | Lớn | `logs/kiem_chung_tham_so_khao_sat_20261219.log` |
| 5 | Tách hàm `ranh_gioi` trong `1c`; đưa `NGAY` về `common.py` (**đã làm**, mục 5.6) | `ranh_gioi` còn độ phức tạp 10; còn 1 hàm trên 15: `viet_trang` (16) trong `diem_khao_sat.py`. Hằng số lặp `XY` đã đưa về `common.py` | Nhỏ | Như đợt này: so SHA-256 |

Mọi việc sửa code đều kiểm như đợt này:
- Chạy lại toàn bộ.
- So mã SHA-256 kết quả như log mục 3–4.
- Màn hình tóm tắt phải báo `SẴN SÀNG DEMO`.

### 5.5 Đổi ngưỡng, đặt mục tiêu, đổi số trạm, nhập khảo sát mà không sửa code (19/12/2026)

Ngưỡng và số trạm là giả định của nghiên cứu, nên phải đổi được mà không làm sai nhãn. Người dùng sửa một trong ba file rồi chạy lại toàn bộ:

| Muốn | Sửa file | Pipeline đổi theo | Giả định |
|---|---|---|---|
| Đổi ngưỡng (km, phút, số điểm) | `tham_so.toml` | Phép tính, tên cột, nhãn, hình, điểm đề xuất | A1, A10, A18, A19 |
| Đặt mục tiêu % dân, hoặc tổng số trạm mong muốn | `tham_so.toml` | Số điểm cần thêm, vị trí, file khảo sát, hình h7, h9 | A21 |
| Xét trạm nào nên gộp, tính lại tỷ lệ, so với NQ 1251 | `tham_so.toml`, mục "Gộp trạm" | Danh sách nên gộp / giữ lại, tỷ lệ của mạng lưới sau gộp (mục 5.7) | A15, A22 |
| Thử giả định khác (tốc độ, miền núi, địa hình khó, dân thưa…) | `tham_so.toml`, phần 2 | Các bảng dùng giả định đó | A6, A7, A8, A11 |
| Thêm, bỏ, dời trạm (mặc định 56) | `data/raw/location-tyt.xlsx` | Mọi KPI, vùng phục vụ, khuyến nghị, dự báo tiếp cận | A13, A20 |
| Nhập kết quả khảo sát | `data/khao_sat/diem_khao_sat.xlsx` | Hình h7, h9, bản đồ KML, bảng độ phủ (mục 7.1) | A19 |

**Cần thêm bao nhiêu điểm?** Mô hình chạy thuật toán tham lam một lần, tới khi điểm tốt nhất phủ thêm chưa tới nửa người, nên một lần chạy cho sẵn
số điểm của các mức 80, 90, 95, 98, 99, 99,5, 99,8, 99,9 và 100% dân (`5_khuyen_nghi/so_diem_can_them.csv`). Mức khác, hoặc tổng số trạm khác, thì ghi vào
`tham_so.toml` rồi chạy lại. Cột 3 km lấy từ bảng đó (cấu hình mặc định); cột 3,5 km lấy từ `logs/kiem_chung_muc_tieu_gop_tram_20261220.log`, mục 3:

| Muốn đạt | Ngưỡng 3 km (hiện 98,69%) | Ngưỡng 3,5 km (hiện 99,30%) |
|---|---|---|
| 99,5% dân | thêm 5 điểm | thêm 2 điểm |
| 99,8% dân | thêm 10 điểm | thêm 6 điểm |
| 99,9% dân | thêm 13 điểm | thêm 8 điểm |
| 100% (làm tròn: còn khoảng 1 người ở ngoài, vì dân số ước tính có phần lẻ) | thêm 41 điểm | thêm 27 điểm |

Cách đọc:
- **Lợi ích giảm dần rất nhanh.** Với 3 km, 5 điểm đầu phủ thêm 9.910 người (`5_khuyen_nghi/greedy_sites.csv`, cấu hình mặc định), còn những điểm cuối chỉ phủ thêm
  vài người mỗi điểm. Vì vậy "phủ hết 100%" không phải mục tiêu hợp lý (đánh giá của nhóm).
- **Số điểm gần như ít nhất có thể.** Đối chiếu với lời giải tối ưu (quy hoạch nguyên) ở 7 trường hợp: 6 trường hợp trùng số điểm ít nhất,
  1 trường hợp (3 km, 99,9%) tham lam cần 13 điểm trong khi ít nhất là 12 (cùng log, mục 4).
- **Từng trạm quan trọng tới đâu** xem ở `5_khuyen_nghi/cham_diem_tram.csv`. Với 3 km, 19/56 trạm là trạm duy nhất trong 3 km của ít nhất một người
  (17 trạm của từ 144 người trở lên; 2 trạm chỉ 1 và 3 người, đều là số ước tính), nhiều nhất là Hòa Khương (11.685 người). Bảng này để rà soát,
  không phải đề nghị đóng trạm: nó chấm từng trạm riêng lẻ và chỉ xét khoảng cách (A16). Muốn xét gộp nhiều trạm cùng lúc: mục 5.7.

Cách giữ cho số không bị dùng nhầm:
- Nhập sai (dấu phẩy thay dấu chấm, toạ độ viết ngược, trạm ngoài 56 xã…) thì chương trình nêu đúng dòng, đúng lý do, không tự đoán.
- Đã sửa mà chưa chạy lại toàn bộ thì Spark và phần báo cáo tự dừng, vì bảng đang có là của cấu hình cũ.
- `7_kiem_chung/tham_so_da_dung.csv` ghi ngưỡng và mã nội dung file trạm, file CSKCB của lần chạy.
- Với cấu hình mặc định, mọi con số và 8 hình giữ nguyên như trước khi thêm các chức năng này.

Cách kiểm và kết quả từng phép thử: `logs/kiem_chung_tham_so_khao_sat_20261219.log`, `logs/kiem_chung_muc_tieu_gop_tram_20261220.log`. Cách nhập từng bước: [HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md), mục A10.

### 5.6 Dọn dữ liệu và rút gọn code (19–20/12/2026)

Mọi số của mục này ở `logs/kiem_chung_muc_tieu_gop_tram_20261220.log`.

**Dọn dữ liệu không dùng** (ngày 20/12/2026, theo yêu cầu của người dùng). Mọi mục được kiểm tra trước khi dọn (thư mục trống, giống từng byte bản còn giữ), rồi chuyển vào Thùng rác của máy (khôi phục được), không xoá hẳn:

| Đã dọn | Dung lượng | Vì sao không cần |
|---|---|---|
| Thư mục trống `data/raw/worldpop/age100m/` | 0 | Sót lại từ bản code đầu tiên; dân 60+ tính từ `age1km` (A3) |
| `data/raw/gadm/gadm41_VNM_3.json` | 11,5 MB | Bản giải nén, giống từng byte bản trong `gadm41_VNM_3.json.zip`; code đọc thẳng file `.zip` |
| `data/raw/osm/stations_2024-12-31.json`, `stations_current.json` và 2 câu truy vấn của chúng | 0,06 MB | Cơ sở y tế trên OSM của pipeline cũ; nay dùng toạ độ nhập tay (A13) và danh sách CSKCB (A17). Bốn file này do git theo dõi: việc xoá nằm trong commit `85c937e`; khôi phục bằng `git checkout 8d82b8d -- data/raw/osm/` |
| Hai lần nạp Bronze 26/11/2026 và 27/11/2026 | 2 × 145,5 MiB | Giống từng byte lần nạp 14/12/2026; Spark chỉ đọc lần mới nhất |

**Rút gọn code.** Kết quả với cấu hình mặc định không đổi: 56/64 file kết quả có từ trước giống từng byte, gồm 8 hình và mọi bảng phân tích. 8 file còn lại là sổ,
bảng kiểm chứng và từ điển: chỉ khác giờ ghi, thời gian chạy, số thứ tự nội bộ của Spark, và các dòng mới thêm (thêm 4 bảng CSV, 1 bảng Gold, 21 tham số).

| Thay đổi | Trước → sau |
|---|---|
| 384 kịch bản gộp trạm NQ 1251: khoảng cách ô – trạm tính một lần rồi dùng lại | 1,79–1,86 giây → 0,05 giây (3 lần đo, lệch lớn nhất 2,3 × 10⁻¹³ m) |
| Tham số: tên, mặc định, kiểu, mô tả gom về một bảng `THAM_SO` | 10 tham số khai báo ở 3 nơi → 31 tham số ở 1 nơi |
| Hàm đọc bảng `doc` và hàm viết số `so_vn` dùng chung | 5 hàm gần giống nhau ở 3 file → 2 hàm ở `common.py` |
| Ghi bảng Gold nhỏ qua `nc.gold_nho`; bảng rỗng thì Bước 5 xoá bản cũ để không đọc nhầm số của lần chạy trước | 6 chỗ lặp → 1 hàm |
| Hàm dài nhất | 68 dòng → 54 dòng |
| Hàm có độ phức tạp trên 15 | 2 (`ranh_gioi`, `viet_trang`) → 1 (`viet_trang`, 16) |
| Đưa Bronze lên HDFS | mọi lần nạp → chỉ lần mới nhất |
| Thời gian chạy Spark, cấu hình mặc định, 3 lần chạy xen kẽ code cũ / code mới (log mục 9) | 50, 66, 57 giây → 59, 57, 58 giây; 443 → 444 job Spark |

**Thời gian chạy gần như không đổi.** Khoảng thời gian của hai bản chồng lên nhau (code cũ 50–66 giây, code mới 57–59 giây; trung bình 57,7 và 58,0 giây),
nên không nói code mới nhanh hơn hay chậm hơn. Code mới làm thêm việc (thuật toán tham lam chạy tới khi phủ hết, chấm điểm trạm, phương án gộp trạm) mà
tổng thời gian vẫn trong mức dao động của máy. Job thêm là lần ghi bảng Gold mới `kich_ban_gop_tram`. Đợt này không nhằm tăng tốc.

**Soát lại toàn bộ code lần 2 (20/12/2026, `logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 13).** Không còn hàm, hằng số, bảng kết quả hay tham số nào khai báo mà không dùng;
không có TODO hay đoạn code bị tắt; không hàm nào vượt độ phức tạp McCabe 10 (ruff C901). Đã bỏ dòng khai báo mã hoá `utf-8` thừa ở đầu 16 file
(Python 3 mặc định đọc UTF-8) và cho 4 chỗ đọc/ghi GeoJSON trong `1c_tra_cuu_khong_gian.py` tự đóng file. Chạy lại toàn bộ trên bản sao của dự án:
48/48 đối soát `ĐẠT`, `SẴN SÀNG DEMO`, 61/68 file kết quả giống từng byte (8 hình và mọi bảng phân tích); 7 file còn lại chỉ khác ngày nạp, giờ ghi,
thời gian đo. Logic Spark giữ nguyên: thời gian chạy dao động 50–66 giây giữa các lần chạy cùng code, nên bớt vài job cũng không đo được lợi ích.

### 5.7 Gộp trạm theo quy tắc, tính lại tỷ lệ và so với NQ 1251 (A22, 20/12/2026)

**Câu hỏi.** Nếu dùng quy tắc A15 (trạm có từ 6 cơ sở khám chữa bệnh trong 2 km) để chọn trạm gộp, thì nên gộp trạm nào, gộp xong tỷ lệ tiếp cận
còn bao nhiêu, và kết quả khác NQ 1251 thế nào?

**Cách làm (A22).** Xét lần lượt 17 ứng viên A15, trạm ít ảnh hưởng nhất trước. Một trạm **nên gộp** khi đạt cả ba điều kiện, tính trên mạng lưới
đã bỏ các trạm gộp trước đó:
1. Không ai bị đẩy ra ngoài 3 km.
2. Trạm nhận phần lớn dân của trạm bị gộp cách không quá 2 km.
3. Không trạm nhận nào phải phục vụ quá 76.954 người, bằng trạm đông nhất hiện nay (Hòa Khánh Bắc).

Ba mức này nhập ở `tham_so.toml` (mục "Gộp trạm") và là **lựa chọn của nhóm**, không dựa trên văn bản quy định. Mạng lưới sau gộp được tính lại
các tỷ lệ như Bước 3 và đặt cạnh hai kịch bản NQ 1251 của `5_khuyen_nghi/scenario_nq1251.csv`.

**Kết quả** (cấu hình mặc định; `5_khuyen_nghi/so_sanh_gop_tram_nq1251.csv`):

| Mạng lưới | Số trạm | Trong 3 km (chim bay) | Trong 3 km (đường đi) | Trong 15 phút | Khoảng cách trung vị | Dân phải đổi trạm |
|---|---|---|---|---|---|---|
| Hiện trạng | 56 | 98,69% | 96,10% | 99,71% | 611 m | 0 |
| Gộp theo quy tắc (A22) | 44 | 98,69% | 96,09% | 99,71% | 728 m | 150.148 |
| NQ 1251, giữ trạm tốt nhất mỗi nhóm | 47 | 98,69% | 96,10% | 99,71% | 647 m | 129.869 |
| NQ 1251, giữ trạm kém nhất mỗi nhóm | 47 | 98,69% | 96,09% | 99,71% | 699 m | 163.510 |

Trạm nên gộp và trạm giữ lại (`5_khuyen_nghi/phuong_an_gop_tram.csv`):
- **Nên gộp 12 trạm:** Tân Chính, Nam Dương, Thạc Gián, Hải Châu II, Phước Ninh, Bình Thuận, Vĩnh Trung, Bình Hiên, Chính Gián, Hải Châu I,
  Xuân Hà, Tam Thuận. Cả 12 đều là phường mà NQ 1251 đã gộp.
- **Giữ lại 5 trạm:**
  - Thạch Thang, Hòa Thuận Đông, An Hải Tây, Hòa Thuận Tây: gộp thì một trạm nhận phải phục vụ 79.330–86.685 người, quá mức 76.954.
  - Khuê Trung: trạm nhận phần lớn dân (Hòa Thọ Đông) cách 2.679 m.

Cách đọc:
- **Quy tắc và NQ 1251 cùng hướng.** Mọi trạm mà quy tắc chọn gộp đều nằm trong 17 phường NQ 1251 đã gộp. Nhưng ngưỡng A15 được chọn **sau khi** đã biết
  NQ 1251, nên mức trùng này là lạc quan, không phải bằng chứng độc lập (A15).
- **Quy tắc gộp mạnh tay hơn.** Quy tắc gộp 12 trạm, NQ 1251 bỏ 9. Ở 5 trong 8 nhóm NQ 1251, quy tắc bỏ hết trạm của nhóm (ví dụ cả Thạc Gián và Vĩnh Trung);
  dân chuyển sang trạm của phường lân cận như Thạch Thang, Hòa Thuận Đông, Hòa Khê, An Hải Tây. Tỷ lệ trong 3 km không đổi, nhưng khoảng cách trung vị tăng
  lên 728 m, xa hơn cả kịch bản NQ 1251 kém nhất (699 m).
- **Trạm nhận có thể ở quận khác.** Ví dụ Phước Ninh (Quận Hải Châu) chuyển phần lớn dân sang An Hải Tây (Quận Sơn Trà), cách 1.089 m. Điều kiện 2 chỉ xét khoảng cách.
- **Ở ngưỡng hẹp hơn, kết quả khác.** Thử với ngưỡng 1 km (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log`, mục 3): quy tắc chỉ gộp 7 trạm và giữ nguyên 74,41% dân trong 1 km,
  vì điều kiện 1 không cho ai ra ngoài ngưỡng. NQ 1251 làm tỷ lệ 1 km giảm xuống 73,85% (giữ trạm tốt nhất) hoặc 70,00% (giữ trạm kém nhất).
- **Giới hạn.** Máy chỉ xét khoảng cách và số dân. Chưa xét năng lực, nhân lực (định mức người làm việc theo Thông tư Bộ Y tế: giai đoạn sau, câu hỏi mở 7), gói dịch vụ theo TT 30/2024 (A16), quỹ đất, ý kiến người dân.
  Đây là danh sách để **rà soát**, không phải đề nghị đóng trạm.

Kiểm tra độc lập: một chương trình viết riêng, không dùng code của dự án, tính lại danh sách ứng viên, danh sách nên gộp và dòng "gộp theo quy tắc"
ở 14 cấu hình. Kết quả trùng ở cả 14 (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log`, mục 5).

---

## Giai đoạn 6 · Trực quan hoá và diễn giải kết quả

### 6.1 Sản phẩm trực quan

| Hình (`outputs/figures/`) | Thông điệp cho người quyết định |
|---|---|
| `h1_ban_do_khoang_cach.png` | Khoảng cách từ từng ô 100 m tới trạm gần nhất; 98,69% dân trong 3 km, phần còn lại ở các xã Hòa Vang có tỷ lệ thấp (Hòa Ninh, Hòa Bắc, `3_mo_ta_kpi/kpi_theo_xa_spark.csv`) |
| `h2_vung_trang_dia_hinh.png` | Vùng cách trạm > 5 km kèm nguyên nhân: 1.864 / 2.623 người ở cụm mang cả địa hình và dân cư phân tán, 759 người ở cụm chỉ do phân tán (`4_chan_doan/white_zones.csv`) |
| `h3_ty_le_3km_theo_xa.png` | Hòa Ninh (42,19%) và Hòa Bắc (56,52%) thấp hơn hẳn các xã còn lại |
| `h4_mat_do_vs_khoang_cach.png` | Quan hệ giữa mật độ dân của ô và khoảng cách tới trạm |
| `h5_du_bao_dan_so.png` | **Dự báo** 2030 kèm khoảng 80%, đối chiếu số chiếu WorldPop |
| `h7_de_xuat_vi_tri.png`, `h9_truoc_sau_de_xuat.png` | Vị trí đề xuất và độ phủ trước / sau khi thêm trạm |
| `h8_ban_do_hanh_chinh_truoc_2025.png` | Phạm vi 56 xã/phường trước sắp xếp |

`h6` chỉ được vẽ khi có xã giảm tiếp cận đến 2030. Lần chạy này có 0 xã giảm (`6_du_bao/access_2030_total.csv`) nên không có h6.

### 6.2 Ba thông điệp chính

1. **Mạng lưới 56 trạm đã phủ gần hết dân:** 98,69% dân trong 3 km, 99,71% tới trạm trong 15 phút xe máy. Vấn đề còn lại nằm ở **2 xã miền núi**,
   nơi tỷ lệ chỉ 47,87%, chênh 51,84 điểm % so với phường.
2. **Gộp trạm theo NQ 1251 không làm mất độ phủ 3 km** (vẫn 98,69% ở cả kịch bản tốt nhất và kém nhất), nhưng dân phải đi xa hơn: trung vị tăng từ 611 m
   lên 647–699 m tuỳ trạm được giữ. Vì vậy **chọn giữ trạm nào quan trọng hơn gộp hay không**. Gộp theo quy tắc A15 với ba điều kiện (A22) chọn 12 trạm,
   đều ở phường NQ 1251 đã gộp; độ phủ 3 km cũng không đổi, nhưng trung vị tăng lên 728 m (mục 5.7).
3. **Thêm 5 trạm đúng chỗ** đưa tỷ lệ lên 99,53% và giảm số dân cách trạm > 5 km từ 2.624 xuống 1.693 người. Đây là kết quả của thuật toán trên dữ liệu
   ước tính, cần khảo sát thực địa trước khi quyết định.

### 6.3 Có cần dashboard không: hiện chưa cần

| Tiêu chí | Bài toán này | Hướng |
|---|---|---|
| Ai dùng | Ban lãnh đạo Sở, số người ít | Báo cáo + bản đồ là đủ |
| Bao lâu xem một lần | Theo năm, theo đợt sắp xếp | Không cần màn hình theo dõi liên tục |
| Dữ liệu đổi bao lâu | Hằng năm (Giai đoạn 5.2) | Dashboard sẽ đứng yên cả năm |
| Nhu cầu xem chi tiết từng xã | Có, nhưng 56 xã | Bảng `3_mo_ta_kpi/kpi_theo_xa_spark.csv` lọc bằng Excel, cùng hình h3 |

→ **Không làm dashboard ở giai đoạn này.** Nên làm dashboard khi có một trong các điều kiện sau:
- Sở cung cấp dữ liệu phát sinh hằng ngày hoặc hằng tháng, ví dụ lượt khám.
- Nhiều phòng ban cùng theo dõi KPI theo xã.
- Có mục tiêu KPI cần giám sát định kỳ.

Khi đó, các bảng Gold (`data/lake/gold/`) đã sẵn sàng làm nguồn cho công cụ BI mà không phải sửa pipeline.

---

## Giai đoạn 7 · Triển khai, giám sát và đánh giá giá trị

Phần này là **đề xuất**: kết quả chưa được tích hợp vào quy trình của Sở Y tế.

### 7.1 Tích hợp vào quy trình ra quyết định

| Kết quả | Dùng cho quyết định | Hành động đề xuất |
|---|---|---|
| `5_khuyen_nghi/ung_vien_gop_tram.csv`: 3 trạm chưa gộp (Khuê Trung, Thạch Thang, Hòa Thuận Tây) | Rà soát gộp trạm | Sở rà soát chức năng dự phòng theo địa bàn; đây **không phải đề nghị đóng trạm** (A16) |
| `5_khuyen_nghi/so_diem_can_them.csv`: cần thêm mấy điểm cho từng mức % dân | Chọn mục tiêu, dự trù số trạm | Chọn một mức, ghi vào `tham_so.toml`, chạy lại để có danh sách vị trí (mục 5.5) |
| `5_khuyen_nghi/cham_diem_tram.csv`: trạm nào là trạm duy nhất của một nhóm dân | Giữ trạm nào khi sắp xếp | Cân nhắc giữ các trạm hạng đầu; hạng cuối chỉ là gợi ý rà soát (A16) |
| `5_khuyen_nghi/greedy_sites.csv`: điểm đặt mới | Đặt thêm trạm / điểm trạm | Khảo sát thực địa 5 điểm đầu tiên, tại toạ độ trong `5_khuyen_nghi/diem_khao_sat.csv` (bảng bên dưới) |
| `3_mo_ta_kpi/kpi_theo_xa_spark.csv` | Ưu tiên đầu tư | Ưu tiên Hòa Ninh, Hòa Bắc |
| `5_khuyen_nghi/scenario_nq1251.csv` | Chọn trạm giữ lại khi gộp | Dùng kịch bản "giữ trạm tốt nhất mỗi nhóm" làm tham chiếu |
| `5_khuyen_nghi/phuong_an_gop_tram.csv`, `5_khuyen_nghi/so_sanh_gop_tram_nq1251.csv`: 12 trạm nên gộp theo quy tắc, tỷ lệ sau gộp so với NQ 1251 | Rà soát gộp trạm | Đối chiếu với các phường đã gộp; thận trọng nhất với các trạm "giữ lại" (trạm nhận quá tải, hoặc ở xa). Đổi ba điều kiện trong `tham_so.toml` nếu Sở có chuẩn khác (mục 5.7) |

#### Đi khảo sát ở đâu (A19, 19/12/2026)

Khảo sát **5 điểm đề xuất đầu tiên**, cả 5 đều ở huyện Hòa Vang (người dùng chốt ngày 19/12/2026). Mô hình tính 10 điểm
(`5_khuyen_nghi/greedy_sites.csv`): 5 điểm đầu phủ thêm 9.910 người, 5 điểm sau chỉ thêm 3.386 người. Vì vậy 5 điểm sau chỉ để dự phòng.

Điểm của mô hình là **tâm một ô 100 m**, được chọn vì phủ thêm nhiều dân nhất (A10). Mô hình không xét độ dốc, độ cao hay đường đi.
Đối chiếu với lưới 100 m thì **2 trong 5 điểm cần thay**: điểm 2 cách đường 79 m; điểm 4 dốc 12° và cách đường 144 m.
`scripts/3_bao_cao/diem_khao_sat.py` giữ nguyên kết quả mô hình và tính thêm nơi nên tới:
- **Ô tới được:** có dân, dốc ≤ 8°, cao ≤ 150 m, cách nút đường OSM ≤ 50 m (tức có đường ngay trong ô). Điểm mô hình nằm trên ô tới được thì giữ.
  Ngưỡng 50 m do người dùng chốt ngày 19/12/2026.
- **Điểm thay thế:** nếu không, lấy ô tới được trong 3 km giữ lại nhiều dân phủ thêm nhất.

| # | Xã (tên trước 01/01/2025) | Điểm khảo sát (vĩ độ, kinh độ) | Loại | Dân phủ thêm (so với điểm mô hình) | Dời trong 300 m còn ít nhất | Khu dân chưa được phủ đông nhất (trong 500 m) |
|---|---|---|---|---|---|---|
| 1 | Xã Hòa Phong | [15.98375, 108.10542](https://www.google.com/maps/search/?api=1&query=15.98375,108.10542) | điểm mô hình | 3.351 (100,0%) | 97,6% | [15.98458, 108.10875](https://www.google.com/maps/search/?api=1&query=15.98458,108.10875) (978 người) |
| 2 | Xã Hòa Ninh | [16.04292, 108.05042](https://www.google.com/maps/search/?api=1&query=16.04292,108.05042) | thay thế: cách đường 79 m | 2.455 (100,7%) | 94,6% | [16.02542, 108.06458](https://www.google.com/maps/search/?api=1&query=16.02542,108.06458) (367 người) |
| 3 | Xã Hòa Nhơn | [16.02458, 108.11208](https://www.google.com/maps/search/?api=1&query=16.02458,108.11208) | điểm mô hình | 2.333 (100,0%) | 99,0% | [16.03292, 108.12208](https://www.google.com/maps/search/?api=1&query=16.03292,108.12208) (648 người) |
| 4 | Xã Hòa Bắc | [16.12375, 108.00375](https://www.google.com/maps/search/?api=1&query=16.12375,108.00375) | thay thế: dốc 12°; cách đường 144 m | 875 (97,2%) | 93,6% | [16.11875, 107.98375](https://www.google.com/maps/search/?api=1&query=16.11875,107.98375) (295 người) |
| 5 | Xã Hòa Khương | [15.94542, 108.14792](https://www.google.com/maps/search/?api=1&query=15.94542,108.14792) | điểm mô hình | 888 (100,0%) | 97,0% | [15.93292, 108.13458](https://www.google.com/maps/search/?api=1&query=15.93292,108.13458) (607 người) |

Nguồn: `5_khuyen_nghi/diem_khao_sat.csv`. Bản đồ cùng nội dung: `5_khuyen_nghi/diem_khao_sat.kml`; cách đưa lên điện thoại ở
[HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md), mục A8. Số dân là ước tính WorldPop năm 2024.

Cách đọc:
- **Dùng điểm khảo sát không làm giảm độ phủ:** với 5 điểm, tỷ lệ dân trong 3 km vẫn là 99,53%, bằng điểm mô hình.
- **Toạ độ là tâm ô 100 m, không phải thửa đất.** Cột "Dời trong 300 m" cho biết tìm đất quanh đó thì còn giữ được bao nhiêu phần lợi ích.
- **Điểm 5 cách trạm hiện có 1.920 m** (cột `cach_tram_m`). Mô hình chọn điểm này vì vòng 3 km vừa chạm tới khu dân ở phía ngoài,
  nên hãy xem khu dân đó trước.
- **Muốn khảo sát thêm các điểm dự phòng** thì tăng `so_diem_khao_sat` trong `tham_so.toml` rồi chạy lại. Đừng đi thẳng tới toạ độ trong `greedy_sites.csv`:
  điểm 7, 8, 9, 10 nằm ở độ cao 351–480 m (`luoi_100m/dan_cu_luoi_100m.csv`).

Việc cần kiểm tại chỗ, vì dữ liệu chưa có:
1. Có người ở thường xuyên không, đang khám bệnh ở đâu.
2. Trong 300 m có đất công hoặc nhà công dùng được không; quy hoạch là gì.
3. Xe máy, ô tô tới được quanh năm không; có ngập hay sạt lở không.
4. Đi từ khu dân tới trạm hiện có thật sự mất bao lâu, so với cột `phut_xe_may_toi_tram` (tính từ điểm khảo sát).

#### Nhập kết quả khảo sát và đo lại độ phủ

Người khảo sát nhập toạ độ thực địa, kết quả Chọn / Loại và ghi chú vào ô vàng của `data/khao_sat/diem_khao_sat.xlsx`, rồi chạy lại dự án.
Vị trí thực địa thay cho vị trí gợi ý trên hình h7, h9 và bản đồ KML. `5_khuyen_nghi/do_phu_khao_sat.csv` so độ phủ từng phương án.
Hiện chưa có kết quả khảo sát nào, nên bảng có ba dòng:

| Phương án | Trong 3 km | Theo mạng đường | Trong 15 phút xe máy | Dân cách trạm > 5 km |
|---|---|---|---|---|
| Hiện tại: 56 trạm | 98,69% | 96,10% | 99,71% | 2.624 |
| Thêm 5 điểm mô hình | 99,53% | 97,07% | 99,78% | 1.693 |
| Thêm 5 điểm gợi ý khảo sát | 99,53% | 97,12% | 99,78% | 1.661 |

Sau khi nhập, bảng có thêm hai dòng: các điểm đang dùng (vị trí thực địa và gợi ý chưa khảo sát), và chỉ các điểm đã khảo sát và chọn.
KPI hiện trạng 98,69% không đổi, vì điểm khảo sát chưa phải trạm thật. Trạm đi vào hoạt động thì thêm vào `data/raw/location-tyt.xlsx` (A20) để đo lại KPI.

### 7.2 Giám sát

| Giám sát gì | Cách làm | Ngưỡng báo động (đề xuất) |
|---|---|---|
| KPI theo năm | Mỗi khi WorldPop phát hành năm mới: tải (`1a`), chạy lại `chay_toan_bo.sh`, so `kpi_theo_nam_spark.csv` | % trong 3 km giảm > 0,1 điểm % |
| Suy giảm mô hình dự báo | So dự báo cũ với số WorldPop năm mới; theo dõi MAPE backtest (hiện 0,234%) | MAPE vượt biên độ khoảng 80% (0,725% với dân số) |
| Chất lượng dữ liệu đầu vào | `qa_summary.csv` (hiện 7 dòng `CẦN XEM`), số dòng quarantine (hiện 9) | Quarantine tăng; xuất hiện lỗi ở nguồn khác ngoài file nhập tay |
| Pipeline chạy đúng | Màn hình tóm tắt cuối mỗi lần chạy (`tom_tat_ket_qua.py`, mục 5.4) đọc `doi_soat_spark.csv` (48 phép), `qa_summary.csv`, `kiem_tra_run_manifest.csv`, dòng NQ 1251 trong log Spark; thời gian từng bước ở `thoi_gian_5_buoc.csv` | Kết luận `CHƯA SẴN SÀNG`; bất kỳ dòng `LỆCH` hay `FAIL` nào |

### 7.3 Đánh giá giá trị và cải tiến lặp

- **Tác động dự kiến** của mỗi phương án đã có số tính trước, ví dụ thêm K trạm (`5_khuyen_nghi/greedy_before_after.csv`). Sau khi Sở hành động, chạy lại
  pipeline với toạ độ trạm mới để đo **tác động thực** trên cùng KPI.
- **Giới hạn cần cải tiến**, xếp theo mức ảnh hưởng (đánh giá của nhóm):
  1. Mạng đường còn gồm cao tốc (A6).
  2. "Xã miền núi" mới phân loại theo địa hình, chưa có danh sách chính thức (A7).
  3. Toạ độ trạm chưa kiểm chứng thực địa (A13).
  4. Danh sách CSKCB thiếu phòng khám tư (A17).
  5. WorldPop lệch số liệu chính thức khoảng 21%.
  6. Điểm đề xuất chưa xét quỹ đất, quy hoạch, ngập lụt (A10, A19).
- **Dữ liệu nên xin thêm:** lượt khám theo trạm (đo nhu cầu thật), danh sách xã miền núi chính thức, toạ độ đã kiểm chứng.

---

## Câu hỏi còn mở

1. Sở Y tế hiện lập kế hoạch mạng lưới trạm theo quy trình nào, dùng chỉ tiêu gì? Phần này cần để hoàn thiện Giai đoạn 1.
2. Có mục tiêu chính thức nào về khoảng cách hoặc thời gian tới trạm không? Nếu có, mục tiêu đó sẽ thay cho giả định 3 km (A1). Sở có chỉ tiêu bao nhiêu % dân, hay bao nhiêu trạm không? Nhập được thẳng vào `tham_so.toml` (A21).
3. Sở có cung cấp được dữ liệu lượt khám (đã ẩn danh) không? Nếu có, bài toán chuyển từ "khoảng cách" sang "nhu cầu thật", và lúc đó mới cân nhắc dashboard.
4. Khi cập nhật dữ liệu (dời trạm, đổi ngưỡng, năm WorldPop mới), nhóm có chốt bộ số tham chiếu mới thay cho bộ 19/11/2026 không? Nếu không, 34/48 phép đối soát bị `BỎ QUA` (đổi ngưỡng, trạm) hoặc `LỆCH` (dữ liệu tải về mới), tức là thiếu một lớp đối chiếu (mục 5.4, khuyến nghị 3).
5. Nghiên cứu có báo cáo thêm ngưỡng nào khác 3 km không? Đổi được trong `tham_so.toml` (mục 5.5), nhưng mỗi ngưỡng cần một lý do ghi trong báo cáo.
6. Sở chấp nhận mức nào cho ba điều kiện gộp trạm: bao nhiêu người được phép ra ngoài ngưỡng, trạm nhận cách tối đa bao xa, một trạm phục vụ tối đa bao nhiêu người (A22)?
   Sở có dữ liệu năng lực trạm (nhân lực, lượt khám) để thay điều kiện số dân không? Khi đó phương án gộp mới phản ánh đúng khả năng nhận thêm dân.
7. Giai đoạn sau, các tham số năng lực trạm sẽ dựa vào Thông tư Bộ Y tế hướng dẫn định mức số lượng người làm việc tại Trạm Y tế (`data/reference/2 - Thong tu ve dinh muc SLNLV Tram Y te - 30.11.2026.signed.pdf`, bản chưa ghi số và ngày
   ban hành). Nhóm chốt ngày 20/12/2026 chưa làm trong giai đoạn, quy mô hiện tại. Cần thêm: khu vực I–III của từng xã, danh sách điểm y tế, số người làm việc hiện có của từng trạm.
