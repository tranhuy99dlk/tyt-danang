# Hướng dẫn chạy dự án: không cần Docker và có Docker

Dành cho người mới học code, tự chạy dự án trên MacBook bằng VS Code. Có hai cách chạy:

| | **Phần A – Không Docker (mặc định)** | **Phần B – Có Docker (tuỳ chọn)** |
|---|---|---|
| Dùng khi | Làm báo cáo, demo, sửa đầu vào, đọc code | Trình diễn HDFS, YARN, JupyterLab của học phần |
| Spark chạy ở đâu | `local[*]` – mọi nhân CPU của chính máy | Trong container; executor trên NodeManager YARN |
| Dữ liệu nằm ở | `data/lake/bronze`, `silver`, `gold` trên máy | `hdfs://namenode:9000/mis5007/bronze`, `silver`, `gold` |
| Cần cài | VS Code, uv, Java 17 | Thêm Docker Desktop (RAM cho Docker nên 10–12 GB) |
| Thời gian một lần chạy | khoảng 1 phút | HDFS khoảng 1,5 phút; YARN khoảng 3–5 phút |
| Kết quả có khác không | Bộ số chuẩn để làm báo cáo | Cùng code, cùng kết quả; dự báo 2030 lệch vài người do thư viện trong container khác phiên bản |

Làm Phần A trước. Phần B chỉ làm khi cần trình diễn cụm và **luôn kết thúc bằng bước B6** để có lại bộ số chuẩn trên máy.

> **Quy ước**
> - `Cmd` là phím ⌘ trên Mac, `Ctrl` là phím Control.
> - "Gõ lệnh" nghĩa là gõ hoặc dán dòng lệnh vào **Terminal** rồi bấm Enter. Từ bước A3 trở đi, dùng Terminal ngay trong VS Code (`Ctrl` + `` ` ``).
> - "Chạy task X" nghĩa là: Cmd + Shift + P → gõ **Tasks: Run Task** → chọn X. Mọi lệnh trong tài liệu đều đã có task tương ứng.
> - Chữ sau dấu `#` trong khối lệnh là chú thích, gõ hay không đều được.

---

## Phần A – Chạy trên máy bằng VS Code (không cần Docker)

Lần đầu mất khoảng 30–40 phút, phần lớn là chờ cài phần mềm và tải 1 GB dữ liệu. Từ lần thứ hai chỉ cần bấm một phím và chờ khoảng 1 phút.
Mỗi bước có mục **"Thấy gì là đúng"**: chưa thấy đúng thì chưa sang bước sau, xem Phần C.4 (xử lý sự cố).

### A1. Cài phần mềm nền (một lần)

1. **Homebrew** (công cụ cài phần mềm cho macOS): mở ứng dụng Terminal (Cmd + Space, gõ "Terminal"), gõ `brew --version`.
   Nếu báo `command not found` thì cài theo trang https://brew.sh, xong đóng và mở lại Terminal.
2. **VS Code**: tải tại https://code.visualstudio.com, kéo vào thư mục Applications, mở lên một lần.
3. **uv** (quản lý Python) và **Java 17** (Spark cần Java):

```bash
brew install uv openjdk@17
```

Không cần chạy lệnh `sudo ln …` mà Homebrew gợi ý sau khi cài Java; dự án tự tìm Java ở `/opt/homebrew/opt/openjdk@17`.

**Thấy gì là đúng:** `uv --version` in ra `uv 0.x…`; `/opt/homebrew/opt/openjdk@17/bin/java -version` in ra `openjdk version "17…"`.

### A2. Lấy thư mục dự án

```bash
cd ~/Desktop
git clone https://github.com/tranhuy99dlk/tyt-danang.git mis5007_tram_y_te
```

Không dùng được GitHub thì xin file nén từ nhóm và giải nén ra Desktop. Thư mục phải có sẵn `data/raw/location-tyt.xlsx`,
`data/raw/danh-sach-cskcb.xlsx` và thư mục `data/reference/`. Những file này do nhóm chuẩn bị, script không tải lại được.

### A3. Mở dự án trong VS Code và cài extension

1. VS Code → **File → Open Folder…** → chọn thư mục dự án → **Open**. Nếu được hỏi "Do you trust the authors…" → **Yes, I trust the authors**.
2. Góc dưới phải hiện "This workspace has extension recommendations" → **Install All**. Không thấy thì bấm Cmd + Shift + X, gõ `@recommended`
   rồi cài cả 5 extension: Python, Pylance, Python Debugger, Jupyter, Rainbow CSV.
3. Mở Terminal trong VS Code: menu **Terminal → New Terminal**.

**Thấy gì là đúng:** cột Explorer bên trái (Cmd + Shift + E) hiện các thư mục `scripts`, `docs`, `data`, `outputs`.

### A4. Tạo môi trường Python cho dự án

```bash
uv venv --python 3.11 .venv                                         # thư mục .venv chứa Python 3.11 riêng cho dự án
uv pip install --python .venv/bin/python -r requirements.lock.txt   # cài đúng phiên bản thư viện nhóm đã chạy (có pyspark)
```

Sau đó Cmd + Shift + P → **Python: Select Interpreter** → chọn dòng có `.venv`.

**Thấy gì là đúng:** lệnh dưới in ra `OK 3.1.1 3.5.10`; góc dưới phải VS Code ghi `3.11.x ('.venv')`.

```bash
.venv/bin/python -c "import pandas, rasterio, shapely, scipy, statsmodels, pyspark; print('OK', pandas.__version__, pyspark.__version__)"
```

### A5. Kiểm tra máy

Chạy task **0 – Kiểm tra máy** (hoặc gõ `bash scripts/0_kiem_tra_may.sh`).

**Thấy gì là đúng:** dòng cuối `KET QUA: du dieu kien.` Gặp dòng `[THIEU]` thì làm theo gợi ý ngay trên dòng đó. Dòng `[LUU Y]` về Docker là bình thường
ở Phần A.

### A6. Tải dữ liệu nguồn (khoảng 1 GB, một lần)

Chạy task **1a – Tải dữ liệu nguồn (~1 GB, một lần)**. Lần thử ngày 26/11/2026 mất khoảng 5 phút.

**Thấy gì là đúng:** gần cuối có `OK=153  FAIL=0`. Nếu dự án lấy từ GitHub, 2 truy vấn OpenStreetMap in `SKIP` vì dữ liệu đã có sẵn.
Có dòng `FAIL` thì chạy lại task: file đã tải xong sẽ được bỏ qua.

### A7. Chạy toàn bộ

Bấm **Cmd + Shift + B** (task mặc định **Chạy toàn bộ (1 thu thập → 2 Spark 5 bước → 3 báo cáo → tóm tắt)**). Lần chạy ngày 14/12/2026
mất khoảng 50 giây: log đầu tiên `logs/1b_chuyen_doi_bronze_20261214T115941Z.log`, log cuối `logs/tom_tat_ket_qua_20261214T120031Z.log`.

Terminal lần lượt in:

| Dòng | Phần | Việc |
|---|---|---|
| `=== 1_thu_thap/1b_chuyen_doi_bronze ===` | 1 · Thu thập | Chuyển đổi raster WorldPop, Excel, bảng tham chiếu sang CSV thô → tầng Bronze |
| `=== 1_thu_thap/1c_tra_cuu_khong_gian ===` | 1 · Thu thập | Ranh giới 56 xã, ô nào thuộc xã nào, độ cao, đồ thị đường → Bronze |
| `=== 2_spark_5_buoc/chay_spark ===` | 2 · Spark | Các dòng `===== BUOC 1 - Doc` … `===== BUOC 5 - Ghi`, cuối cùng là bảng thời gian và số job của từng bước |
| `=== 3_bao_cao/diem_khao_sat ===` | 3 · Báo cáo | Gợi ý nơi đi khảo sát cho 5 điểm đề xuất đầu tiên (cách A; cách B, C ở mục 1b: mọi điểm), đọc toạ độ thực địa bạn đã nhập, tính lại độ phủ; ghi bảng CSV và bản đồ KML |
| `=== 3_bao_cao/bao_cao ===` | 3 · Báo cáo | Vẽ hình, từ điển dữ liệu, kiểm tra sổ kết quả, chốt số liệu |
| `=== 3_bao_cao/tom_tat_ket_qua ===` | 3 · Báo cáo | Màn hình tóm tắt: 7 phép kiểm tra, số chính kèm file nguồn, thời gian 5 bước, kết luận. Chỉ đọc bảng có sẵn, không tính số mới |

**Thấy gì là đúng:** màn hình tóm tắt kết thúc bằng `4. KẾT LUẬN: SẴN SÀNG DEMO – …`. Màn hình này đã tự kiểm các dòng dưới đây;
chúng vẫn được liệt kê để biết mỗi kiểm tra nằm ở đâu trong terminal. Mẫu đầy đủ của màn hình tóm tắt và cách đọc:
[HUONG_DAN_DEMO.md](HUONG_DAN_DEMO.md), mục 1.

- `4. Doi chieu NQ 1251: 17 xa gop thanh 8 don vi - code va file tham chieu KHOP`
- `QA: 28 kiem tra, 7 CAN XEM` (7 mục là hạn chế đã biết của dữ liệu, xem C.2)
- `Doi soat: 48 phep, 0 LECH.`
- `Kiem tra run_manifest: 64 file, 64 DAT, 0 CAN XEM`
- Dòng cuối `Xong. Ket qua: outputs/tables (CSV), outputs/figures (PNG), data/lake (bronze/silver/gold)…`

Màn hình tóm tắt báo `4. KẾT LUẬN: CHƯA SẴN SÀNG` thì task dừng ở đó, không in dòng `Xong`: đọc danh sách việc cần xem ngay bên dưới
dòng kết luận, rồi xem C.4.

### A8. Xem kết quả trong VS Code

Bảng kết quả nằm trong `outputs/tables/`, chia theo nhóm nội dung của báo cáo:

| Thư mục | Nội dung | Giai đoạn vòng đời |
|---|---|---|
| `1_du_lieu_nguon/` | Danh mục Bronze, bảng Spark đã đọc, QA ranh giới, QA mạng đường, toạ độ 56 xã | 2 · Thu thập |
| `2_chat_luong/` | Số dòng sạch / lỗi / ngoài phạm vi, mẫu dòng bị loại, lệch tổng dân ±3%, kiểm tra trạm và lưới, danh sách trạm và CSKCB đã làm sạch | 3 · Làm sạch |
| `3_mo_ta_kpi/` | Mọi bảng KPI (năm, xã, nhóm, quận, vùng phục vụ trạm) | 5 · Mô tả |
| `4_chan_doan/` | Vùng lõm và nguyên nhân | 5 · Chẩn đoán |
| `5_khuyen_nghi/` | Cần thêm bao nhiêu điểm, đặt ở đâu, chấm điểm từng trạm, trạm nào nên gộp và tỷ lệ sau khi gộp so với NQ 1251, điểm khảo sát thực địa (CSV và KML), độ phủ trước / sau khảo sát, kịch bản NQ 1251, TYT – CSKCB, ứng viên rà soát gộp, bảng bản đồ trước/sau | 5 · Khuyến nghị |
| `6_du_bao/` | Chuỗi theo xã, backtest, dự báo 2030, tiếp cận 2030 | 5 · Dự báo |
| `7_kiem_chung/` | Đối soát, QA tổng hợp, đo Parquet/CSV, thời gian 5 bước, phạm vi, từ điển dữ liệu, kiểm tra sổ, số liệu chốt, ngưỡng và file đã dùng | 4 · Quản trị, 7 · Giám sát |
| `luoi_100m/` | Lưới 100 m dạng CSV (dân cư; khoảng cách tới trạm và CSKCB) cho Excel / GIS | 6 · Phục vụ |

| Muốn xem | Mở | Cách xem |
|---|---|---|
| KPI chính | `outputs/tables/3_mo_ta_kpi/kpi_tong_hop_spark.csv` | Bấm vào file: Rainbow CSV tô màu từng cột |
| Bản đồ, biểu đồ | `outputs/figures/h1…h9_*.png` | Bấm vào file, VS Code hiện ảnh |
| Cần thêm bao nhiêu điểm để đạt 99,5%, 99,8%… dân | `outputs/tables/5_khuyen_nghi/so_diem_can_them.csv` | Cột `so_diem_can_them`, `dat_duoc`; vị trí của các điểm đang chọn ở `greedy_sites.csv` cùng thư mục |
| Trạm nào nên gộp; gộp xong còn bao nhiêu % dân trong ngưỡng, so với NQ 1251 | `outputs/tables/5_khuyen_nghi/phuong_an_gop_tram.csv`, `so_sanh_gop_tram_nq1251.csv` cùng thư mục | Cột `ket_luan`, `ly_do`; bảng so sánh mỗi dòng là một mạng lưới trạm (mục 1c) |
| Nơi đi khảo sát 5 điểm đề xuất đầu tiên (cách B, C: mọi điểm) | `outputs/tables/5_khuyen_nghi/diem_khao_sat.csv`, bản đồ `diem_khao_sat.kml` cùng thư mục | Cột `google_maps` là link mở đúng vị trí; cách đưa bản đồ lên điện thoại ở ngay dưới bảng này |
| Chỗ nhập toạ độ khảo sát thực địa | `data/khao_sat/diem_khao_sat.xlsx` (mở bằng Excel) | Gõ vào ô vàng; từng bước ở mục A10 |
| Mọi kiểm tra và số chính trên một màn hình | Task **4 – Tóm tắt kết quả (kiểm tra trước khi demo)**, hoặc `logs/tom_tat_ket_qua_<giờ>.log` | Dòng `4. KẾT LUẬN` |
| Đối soát (mọi dòng phải ĐẠT) | `outputs/tables/7_kiem_chung/doi_soat_spark.csv` | Cột `ket_qua` |
| Thời gian từng bước Spark | `outputs/tables/7_kiem_chung/thoi_gian_5_buoc.csv` | Cột `thoi_gian_giay`, `so_job_spark` |
| Con số dùng trong báo cáo lấy từ file nào | `outputs/tables/7_kiem_chung/so_lieu_chot.csv` | Cột `file`, `cach_lay` |
| Spark thực thi truy vấn thế nào | `logs/plan_khoang_cach_2024.txt`, `logs/plan_pruning_2024.txt` | Cmd + F tìm `Broadcast`, `PartitionFilters` |
| Nhật ký lần chạy | `logs/spark_5_buoc_<giờ>.log` | Mở file mới nhất |
| Hồ dữ liệu | `data/lake/` | Thư mục con chia theo `source_system=…`, `year=…`, `ma_quan=…` |

**Đưa điểm khảo sát lên điện thoại**
1. Trên máy tính, mở https://www.google.com/mymaps và đăng nhập tài khoản Google.
2. Chọn **Tạo bản đồ mới** → **Nhập** → chọn file `outputs/tables/5_khuyen_nghi/diem_khao_sat.kml`.
3. Trên điện thoại, mở Google Maps bằng cùng tài khoản → thẻ **Bạn** → mục **Bản đồ** → chọn bản đồ vừa tạo. Tên mục có thể khác theo phiên bản ứng dụng.
4. Chạm vào một ghim rồi bấm **Chỉ đường**. Tên ghim cho biết loại: "Điểm khảo sát" là nơi nên tới, "Khu dân chưa được phủ" là nơi cần hỏi dân,
   "Điểm mô hình (đã thay)" chỉ để đối chiếu. Sau khi bạn nhập kết quả khảo sát, bản đồ có thêm ghim xanh lá "Vị trí thực địa",
   và điểm bị loại có thêm chữ "(đã loại)".

Chỉ cần một điểm thì mở link ở cột `google_maps`. Để bản đồ ở chế độ riêng tư: từ điển dữ liệu xếp điểm đề xuất loại "Nội bộ – chưa công bố".
Hai file này bị ghi đè mỗi lần chạy, nên **đừng gõ kết quả khảo sát vào đó**: nhập ở `data/khao_sat/diem_khao_sat.xlsx` (mục A10).
Bản đồ trên Google không tự cập nhật: nhập thêm kết quả rồi chạy lại thì phải nhập lại file KML vào Google My Maps.

Bảng "câu hỏi nào xem file nào" đầy đủ ở C.1. Báo cáo theo 7 giai đoạn: [BAO_CAO_7_GIAI_DOAN.md](BAO_CAO_7_GIAI_DOAN.md).

### A9. Chạy từng phần, debug, đọc code

**Chạy riêng từng phần.** Dùng các task **1b**, **1c**, **2 – Pipeline Spark 5 bước**, **3a – Khảo sát thực địa**, **3 – Báo cáo**, **4 – Tóm tắt kết quả**, hoặc mở file
rồi bấm F5 và chọn **Chạy / debug script đang mở**. Thứ tự bắt buộc là `1a` → `1b` → `1c` → `2` → `3a` → `3` → `4`, vì phần sau đọc kết quả
của phần trước. Task 4 chỉ đọc, chạy khoảng 1 giây, chạy lại bao nhiêu lần cũng được.
Đổi ngưỡng hoặc file Excel mà chỉ chạy lẻ một phần thì chương trình tự dừng và nhắc chạy lại toàn bộ.
Các file `b1_…` – `b5_…` không chạy riêng được: `2_spark_5_buoc/chay_spark.py` gọi lần lượt từng file.

**Đặt điểm dừng (breakpoint):**
1. Mở `scripts/2_spark_5_buoc/b4_tong_hop.py`. Cmd + F, gõ `# các bảng KPI vào hàng chờ`: đây là dòng gọi `xuat_kpi(...)`
   trong hàm `chay` ở cuối file, chạy ngay sau khi bảng KPI tổng hợp `kq` tính xong.
2. Bấm vào khoảng trống bên trái số dòng: hiện chấm đỏ.
3. Cmd + Shift + D → chọn **Debug pipeline Spark 5 bước** → F5.
4. Khi dừng: khung **Variables** hiện các biến của hàm `chay`: `kq` (KPI tổng hợp), `g1` (theo năm), `g3` (theo xã), `g4` (theo nhóm)…;
   trong **Debug Console** gõ `kq.head(10)`.
5. F11 đi vào bên trong hàm `xuat_kpi`, F10 chạy từng dòng, F5 chạy tiếp tới hết, Shift + F5 dừng hẳn.

Điểm dừng đặt bên trong hàm chạy trên executor (UDF `norm_name`, `utm49n_cap`; `backtest_mot_xa`, `du_bao_mot_xa` của `applyInPandas`)
sẽ không dừng, vì Spark chạy các hàm đó ở tiến trình con.

**Thứ tự đọc code** (mỗi dòng đều có chú thích tiếng Việt ở cuối dòng). Mỗi file có một hàm **mục lục** ở cuối file: `chay` cho file
Spark, `main` cho file khác. Đọc hàm đó trước để biết file làm những việc gì, theo thứ tự nào. Cần chi tiết thì giữ Cmd và bấm vào tên
hàm (hoặc đặt con trỏ lên tên rồi bấm F12) để nhảy tới hàm đó; Ctrl + - để quay lại. Cách đọc chi tiết hơn: [HUONG_DAN_DEMO.md](HUONG_DAN_DEMO.md), mục 6.

| Thứ tự | File | Đọc để hiểu |
|---|---|---|
| 1 | `tham_so.toml`, rồi `scripts/chung/common.py` | Tham số bạn nhập (3 km, 15 phút, mục tiêu…); bảng `THAM_SO` khai báo tên, mặc định, kiểu; cách code kiểm tra và đặt tên cột theo ngưỡng; tham số khác (năm 2015–2024, hộp bao…), hằng số dùng chung (`MAIN_M`, `WHITE_M`, `NHOM_PHUONG`…, `BBOX1K`), bảng `THU_MUC_BANG`, hàm dùng chung |
| 2 | `scripts/1_thu_thap/1b_chuyen_doi_bronze.py` | Chuyển đổi đa nguồn vào Bronze, vì sao giữ nguyên giá trị |
| 3 | `scripts/1_thu_thap/1c_tra_cuu_khong_gian.py` | Điểm trong đa giác, độ cao, đồ thị đường |
| 4 | `scripts/2_spark_5_buoc/chay_spark.py` | 5 bước nối tiếp, mỗi bước là một khối `with nc.buoc(...)` |
| 5 | `scripts/2_spark_5_buoc/spark_chung.py` | SparkSession, ghi/đọc Parquet an toàn, hàng chờ kết quả, đo thời gian |
| 6 | `b1_doc.py` → `b2_kiem_tra_lam_sach.py` → `b3_bien_doi.py` → `b4_tong_hop.py` (+ `b4_khuyen_nghi.py`, `b4_du_bao.py`) → `b5_ghi.py` | 5 bước Đọc → Kiểm tra & làm sạch → Biến đổi → Tổng hợp → Ghi |
| 7 | `scripts/3_bao_cao/diem_khao_sat.py` | Chọn nơi đi khảo sát, ghi file Excel có ô nhập, đọc lại phần đã nhập, tính lại độ phủ, ghi bản đồ KML |
| 8 | `scripts/3_bao_cao/bao_cao.py` | Vẽ hình, từ điển dữ liệu, chốt số |
| 9 | `scripts/3_bao_cao/tom_tat_ket_qua.py` | Đọc lại kết quả kiểm tra, in số chính kèm file nguồn, kết luận sẵn sàng hay chưa (file ngắn nhất, dễ đọc nhất) |

### A10. Sửa đầu vào, đổi tham số rồi chạy lại

Có **ba file dành cho bạn sửa**, không phải sửa code. Sửa file nào cũng kết thúc như nhau: **lưu, đóng file Excel, bấm Cmd + Shift + B**
(khoảng 1 phút). Bảng, tên cột, nhãn, hình, điểm đề xuất, bản đồ KML và màn hình tóm tắt đều đổi theo.

| Muốn | File |
|---|---|
| 1. Đổi ngưỡng, đặt mục tiêu "cần thêm bao nhiêu trạm", xét gộp trạm, thử giả định khác | `tham_so.toml` |
| 2. Dời, thêm, bỏ trạm y tế (mặc định 56 trạm) | `data/raw/location-tyt.xlsx` |
| 3. Nhập kết quả khảo sát thực địa | `data/khao_sat/diem_khao_sat.xlsx` |

Trước khi sửa file 1 hoặc 2, chép bản gốc ra chỗ khác để quay lại được. VS Code mở `data/raw/` và `data/reference/` ở chế độ chỉ đọc
để tránh sửa nhầm, nên hãy mở file Excel bằng Excel (bấm chuột phải vào file → **Reveal in Finder** → bấm đúp).

#### 1. Đổi ngưỡng nghiên cứu

1. Trong VS Code, mở `tham_so.toml` ở thư mục gốc của dự án.
2. Sửa số sau dấu `=`. Số lẻ dùng **dấu chấm**: `2.5`, không viết `2,5`.
3. Lưu (Cmd + S) rồi bấm Cmd + Shift + B.

| Dòng trong file | Mặc định | Nghĩa |
|---|---|---|
| `nguong_chinh_km` | 3 | Ngưỡng của KPI chính, cũng là bán kính phủ của mỗi điểm đề xuất |
| `nguong_so_sanh_km` | [2, 3, 5] | Các mốc tính kèm để so sánh |
| `nguong_vung_trang_km` | 5 | Cách trạm xa hơn mức này là "vùng trắng"; không được nhỏ hơn ngưỡng chính |
| `thoi_gian_dat_phut` | 15 | KPI "% dân tới trạm trong … phút" xe máy |
| `thoi_gian_vung_lom_phut` | 20 | Cần lâu hơn mức này là "vùng lõm" |
| `so_diem_de_xuat` | 10 | Số điểm tối đa mô hình tìm (cách A ở mục 1b) |
| `muc_tieu_phu_pct` | 0 | % dân cần đạt trong ngưỡng chính (cách B ở mục 1b); 0 = không dùng |
| `tong_so_tram` | 0 | Tổng số trạm mong muốn (cách C ở mục 1b); 0 = không dùng |
| `so_diem_khao_sat` | 5 | Số điểm đầu tiên đưa đi khảo sát và vẽ lên hình h7, h9 (chỉ dùng với cách A) |
| `doc_toi_da_do`, `cao_toi_da_m`, `cach_duong_toi_da_m` | 8, 150, 50 | Điều kiện của "nơi tới khảo sát được" (A19) |
| `gop_tram_so_cskcb`, `gop_tram_ban_kinh_km` | 6, 2 | Ứng viên gộp trạm: trạm có từ 6 CSKCB trong 2 km (mục 1c) |
| `gop_tram_mat_phu_toi_da`, `gop_tram_kc_nhan_toi_da_km`, `gop_tram_tai_toi_da_pct` | 0, 2, 100 | Ba điều kiện để một ứng viên nên gộp (mục 1c) |

Ví dụ, đổi `nguong_chinh_km = 5` thì cột `ty_le_trong_3km_pct` thành `ty_le_trong_5km_pct`, KPI chính là 99,78% và các điểm đề xuất
chuyển sang nơi khác (kết quả thử: `logs/kiem_chung_tham_so_khao_sat_20261219.log`). Mỗi ngưỡng là một **giả định**: đổi thì ghi lý do vào báo cáo.

#### 1b. Cần thêm bao nhiêu trạm, đặt ở đâu? Đặt mục tiêu để máy trả lời

Chọn **một** trong ba cách, cũng sửa trong `tham_so.toml`:

| Cách | Bạn biết trước | Dòng cần sửa | Máy trả lời |
|---|---|---|---|
| A (mặc định) | Số điểm muốn thêm | `so_diem_de_xuat = 10` | Đặt ở đâu, phủ thêm bao nhiêu dân |
| B | % dân cần đạt trong ngưỡng chính | `muc_tieu_phu_pct = 99.8` | Cần thêm mấy điểm, đặt ở đâu |
| C | Tổng số trạm muốn có | `tong_so_tram = 60` | Thêm mấy điểm cho đủ, đặt ở đâu |

1. Sửa đúng một dòng của cách bạn chọn. Dùng B thì để `tong_so_tram = 0`; dùng C thì để `muc_tieu_phu_pct = 0`.
2. Lưu (Cmd + S) rồi bấm Cmd + Shift + B.
3. Đọc dòng `Đang chọn: …` trên màn hình tóm tắt: số điểm cần thêm, tổng số trạm, % dân đạt được.

Ví dụ thật, 56 trạm đang có (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log`, mục 3):

| Ngưỡng | Bạn nhập | Máy trả lời | Đặt ở |
|---|---|---|---|
| 3 km (hiện phủ 98,69%) | `muc_tieu_phu_pct = 99.8` | Thêm **10 điểm** (tổng 66 trạm), đạt 99,82% | Hòa Phong, Hòa Ninh, Hòa Nhơn, Hòa Bắc, Hòa Khương, Hoà Hải, Thọ Quang (2 điểm), Hòa Phú, Hòa Hiệp Bắc |
| 3 km | `tong_so_tram = 60` | Thêm **4 điểm**, đạt 99,45% | Hòa Phong, Hòa Ninh, Hòa Nhơn, Hòa Bắc |
| 3,5 km (hiện phủ 99,30%) | `muc_tieu_phu_pct = 99.8` | Thêm **6 điểm** (tổng 62 trạm), đạt 99,83% | Hòa Ninh, Hòa Phú, Hòa Bắc, Thọ Quang (2 điểm), Hòa Phú |
| 3,5 km | `tong_so_tram = 60` | Thêm **4 điểm**, đạt 99,74% | Hòa Ninh, Hòa Phú, Hòa Bắc, Thọ Quang |

| Câu hỏi | Mở (trong `outputs/tables/5_khuyen_nghi/`) |
|---|---|
| Cần thêm mấy điểm cho mục tiêu của tôi, và cho các mức tham khảo? | `so_diem_can_them.csv`. Dòng đầu là cách đang chọn; các dòng sau là các mức 80, 90, 95, 98, 99, 99,5, 99,8, 99,9, 100% (chỉ mức hiện chưa đạt). Mức khác, hoặc số trạm khác: ghi vào `muc_tieu_phu_pct` / `tong_so_tram` rồi chạy lại |
| Đặt ở đâu? | `greedy_sites.csv` (chỉ các điểm của cách đang chọn), hình h7, h9; nơi nên tới khảo sát: `diem_khao_sat.csv` |
| Trạm nào, điểm nào quan trọng nhất với độ phủ? | `cham_diem_tram.csv`: cột `hang`, `dan_chi_tram_nay_phu`, `nhan_xet` |

Cách đọc `cham_diem_tram.csv`: lọc cột `loai` (= `đang có` hoặc `đề xuất`) trước, vì cột `hang` đánh số riêng trong từng loại.
Với trạm đang có, hạng 1 là trạm mà thiếu nó thì nhiều người nhất ra ngoài ngưỡng chính (`dan_chi_tram_nay_phu`). Các trạm không ai chỉ trông vào
thì xếp theo tổng quãng đường mọi người phải đi thêm nếu thiếu trạm (dân phục vụ × `di_xa_them_tb_m`). Số người là ước tính WorldPop: vài trạm chỉ có vài người
"chỉ trông vào", nên đừng đọc từng con số nhỏ như số đếm.

Dòng mới trên màn hình tóm tắt, ngay dưới `Đang chọn: …`:
- `CẦN XEM: mô hình KHÔNG ĐẠT mục tiêu …`: đặt hết các điểm còn có ích mà vẫn chưa đạt, vì một phần dân ở ngoài tầm mọi ứng viên. Bảng ghi `dat_duoc = False`.
- `CẦN XEM: mô hình đạt mục tiêu, nhưng đặt ở nơi tới được thì chỉ đạt …`: mục tiêu đạt trên mô hình, nhưng chưa đạt nếu dời các điểm sang nơi tới khảo sát được
  (`do_phu_khao_sat.csv`). Chỉ là cảnh báo.
- `Chỉ cần … điểm … là phủ mọi người`: bạn muốn nhiều trạm hơn số cần để phủ hết; thêm nữa không phủ thêm ai.
- `Muốn … trạm, ít hơn số đang có`: máy không đề nghị đóng trạm nào; xem `cham_diem_tram.csv` và phương án gộp ở mục 1c.

Cần biết khi dùng:
- Với cách B, C, mọi điểm máy tìm ra đều vào file khảo sát và hình h7, h9. Muốn quay lại như cũ thì để cả hai dòng mục tiêu bằng 0.
- Máy chọn lần lượt từng điểm phủ thêm nhiều dân nhất (thuật toán tham lam, A10). Kết quả gần tối ưu, không bảo đảm ít điểm nhất tuyệt đối.
- `tong_so_tram` nhỏ hơn số trạm đang có thì máy **không** đề nghị đóng trạm nào. Để rà soát, đọc `cham_diem_tram.csv`: hạng càng lớn thì trạm càng ít
  ảnh hưởng tới độ phủ. Bảng chấm từng trạm riêng lẻ, nên bỏ cùng lúc nhiều trạm gần nhau thì ảnh hưởng lớn hơn: muốn xét gộp nhiều trạm cùng lúc thì dùng
  phương án gộp ở mục 1c. Độ phủ cũng không nói hết vai trò của trạm (A16).
- Mục tiêu là lựa chọn của người ra quyết định, không có văn bản quy định: ghi lý do vào báo cáo (A21).

#### 1c. Trạm nào nên gộp? Tính lại tỷ lệ và so với NQ 1251

Máy làm ba việc, mỗi lần chạy:
1. Tìm **ứng viên gộp**: trạm có từ `gop_tram_so_cskcb` cơ sở khám chữa bệnh (CSKCB) trong `gop_tram_ban_kinh_km` quanh trạm (A15; mặc định 6 CSKCB trong 2 km).
2. Xét lần lượt từng ứng viên, trạm ít ảnh hưởng nhất trước. Ứng viên **nên gộp** khi đạt **cả ba** điều kiện (A22), tính trên mạng lưới đã bỏ các trạm gộp trước đó:

| Dòng trong `tham_so.toml` | Mặc định | Điều kiện |
|---|---|---|
| `gop_tram_mat_phu_toi_da` | 0 | Gộp xong, tổng cộng không quá bấy nhiêu người bị đẩy ra ngoài ngưỡng chính |
| `gop_tram_kc_nhan_toi_da_km` | 2 | Trạm nhận phần lớn dân của trạm bị gộp cách không quá bấy nhiêu km |
| `gop_tram_tai_toi_da_pct` | 100 | Không trạm nhận nào phải phục vụ quá bấy nhiêu % số dân của trạm đông nhất hiện nay |

3. Tính lại các tỷ lệ của mạng lưới sau khi gộp (đường chim bay, theo đường đi, trong 15 phút xe máy, khoảng cách, số dân phải đổi trạm, trạm đông nhất)
   và đặt cạnh hai kịch bản NQ 1251: giữ trạm tốt nhất, hoặc kém nhất, của mỗi nhóm xã bị gộp.

Muốn đổi cách xét: sửa các dòng `gop_tram_…` trong `tham_so.toml`, lưu (Cmd + S) rồi bấm Cmd + Shift + B. Đọc kết quả trong `outputs/tables/5_khuyen_nghi/`:

| Câu hỏi | Mở | Cột |
|---|---|---|
| Trạm nào nên gộp, vì sao trạm khác giữ lại? | `phuong_an_gop_tram.csv` (mỗi ứng viên một dòng, theo thứ tự đã xét) | `ket_luan`, `ly_do`, `tram_nhan_chinh`, `kc_toi_tram_nhan_m`, `di_xa_them_tb_m`, `xa_bi_gop_nq1251` |
| Gộp xong còn bao nhiêu % dân trong ngưỡng? Hơn hay kém NQ 1251? | `so_sanh_gop_tram_nq1251.csv` (mỗi dòng một mạng lưới) | `so_tram`, `ty_le_trong_3km_pct`, `ty_le_trong_3km_mang_duong_pct`, `kc_trung_vi_m`, `dan_doi_tram`, `so_tram_bo_trung_nq1251` |

Kết quả với cấu hình mặc định (ngưỡng 3 km), lấy từ hai bảng trên:

| Mạng lưới | Số trạm | Dân trong 3 km | Theo đường đi | Khoảng cách trung vị | Dân phải đổi trạm |
|---|---|---|---|---|---|
| Hiện trạng | 56 | 98,69% | 96,10% | 611 m | 0 |
| Gộp theo quy tắc (A22) | 44 | 98,69% | 96,09% | 728 m | 150.148 |
| NQ 1251, giữ trạm tốt nhất mỗi nhóm | 47 | 98,69% | 96,10% | 647 m | 129.869 |
| NQ 1251, giữ trạm kém nhất mỗi nhóm | 47 | 98,69% | 96,09% | 699 m | 163.510 |

- 12/17 ứng viên nên gộp, và cả 12 đều ở xã mà NQ 1251 đã gộp.
- Giữ lại 5 trạm:
  - Thạch Thang, Hòa Thuận Đông, An Hải Tây, Hòa Thuận Tây: gộp thì một trạm nhận phải phục vụ hơn 76.954 người (trạm đông nhất hiện nay);
  - Khuê Trung: trạm nhận phần lớn dân (Hòa Thọ Đông) cách 2.679 m.
- Quy tắc gộp nhiều hơn NQ 1251 (12 trạm so với 9) mà độ phủ 3 km không đổi. Đổi lại, dân đi xa hơn: khoảng cách trung vị 728 m, so với 647–699 m của NQ 1251.

Cần biết khi dùng:
- Đây là danh sách để **rà soát**, không phải đề nghị đóng trạm. Máy chỉ xét khoảng cách và số dân, chưa xét năng lực, nhân lực, gói dịch vụ của trạm (A16).
  Năng lực trạm sẽ tính ở giai đoạn sau theo định mức người làm việc trong Thông tư Bộ Y tế (bản PDF trong `data/reference/`), chưa có trong phiên bản này.
- Ba mức mặc định (0 người, 2 km, 100%) là lựa chọn của nhóm, không có văn bản quy định. Đổi thì ghi lý do vào báo cáo (A22).
- Ngưỡng ứng viên 6 CSKCB trong 2 km được chọn **sau khi** đã biết NQ 1251 gộp xã nào, nên mức trùng với NQ 1251 là lạc quan (A15).
- Đổi `gop_tram_so_cskcb` hoặc `gop_tram_ban_kinh_km` thì danh sách ứng viên đổi, nên 34 phép đối soát với bộ chốt 19/11/2026 ghi `BỎ QUA`.
  Đổi ba dòng điều kiện thì không.
- Không có ứng viên nào (ví dụ ghi `gop_tram_so_cskcb = 50`) thì `phuong_an_gop_tram.csv` chỉ có dòng tiêu đề, và mạng lưới "gộp theo quy tắc" giống hiện trạng.
- Thứ tự xét là tham lam (trạm ít ảnh hưởng nhất trước), không bảo đảm bỏ được nhiều trạm nhất.

#### 1d. Thử giả định khác (phần 2 của `tham_so.toml`)

Chỉ sửa khi muốn biết kết quả có nhạy với giả định không. Cách làm như mục 1; xong thì trả lại số mặc định.

| Dòng trong file | Mặc định | Nghĩa | Mã |
|---|---|---|---|
| `he_so_toc_do_xe_may` | 1 | Nhân với tốc độ xe máy theo loại đường; `0.8` = chậm hơn 20% vì mưa, đông xe | A6 |
| `toc_do_di_bo_kmh` | 5 | Tốc độ đi bộ từ nhà ra đường và từ đường vào trạm | A6 |
| `mien_nui_doc_do`, `mien_nui_cao_m` | 5, 50 | Xã có độ dốc hoặc độ cao trung bình vượt mức này là xã miền núi | A7 |
| `dia_hinh_kho_doc_do`, `dia_hinh_kho_cao_m`, `dia_hinh_kho_he_so_vong` | 8, 150, 1.5 | Vượt một trong ba mức thì vùng xa trạm được ghi nguyên nhân "Địa hình" | A8 |
| `dan_thua_moi_o`, `dan_thua_moi_cum` | 10, 300 | Dưới một trong hai mức thì ghi nguyên nhân "Dân cư phân tán" | A8 |
| `khoi_ung_vien_o` | 3 | Cứ mỗi khối 3 × 3 ô lấy một ứng viên đặt trạm; số nhỏ hơn thì tìm kỹ hơn, chạy lâu hơn | A10 |
| `doi_diem_trong_m`, `gom_khu_dan_m` | 300, 500 | Bán kính tìm đất quanh điểm khảo sát; bán kính gom nhà dân thành một khu | A19 |
| `lech_dan_canh_bao_pct`, `lech_dan_chap_nhan_pct` | 3, 20 | Tổng dân WorldPop lệch số liệu chính thức quá mức này thì cảnh báo, hoặc không chấp nhận | A11 |

Giống ngưỡng chính, một số dòng ở đây nằm trong tên cột: đổi `doi_diem_trong_m`, `gom_khu_dan_m` thì cột `giu_lai_khi_doi_300m_pct`, `dan_trong_500m`
của `diem_khao_sat.csv` đổi số theo; đổi `lech_dan_…` thì cột `trong_3pct`, `trong_20pct_A11` của `qa_official_population.csv` đổi theo.

#### 2. Dời, thêm, bỏ trạm y tế

Số trạm **đang có** không nhập bằng một con số, vì mỗi trạm phải có vị trí mới tính được khoảng cách. Đó là số dòng có toạ độ hợp lệ trong
`data/raw/location-tyt.xlsx`. (Số trạm **mong muốn** thì nhập ở `tong_so_tram`, mục 1b.) Cột thứ hai là tên, cột thứ ba là `vĩ độ, kinh độ`.

| Muốn | Cột thứ hai (tên) | Cột thứ ba (toạ độ) |
|---|---|---|
| Dời một trạm | giữ nguyên | sửa thành toạ độ mới |
| Thêm một trạm | viết ở dòng mới cuối file, tên bắt đầu bằng `Trạm mới`, ví dụ `Trạm mới Hòa Phong 2` | toạ độ của trạm, ví dụ `15.98375, 108.10542` |
| Bỏ một trạm | giữ nguyên | xoá toạ độ, ghi `BỎ` |

- **Đừng xoá hẳn dòng của một trạm.** Khi đó dự án hiểu là trạm vẫn còn nhưng thiếu toạ độ, và đặt trạm ở tâm dân cư của xã (A5).
- Trạm thêm nhận mã `TYT57`, `TYT58`…; xã của trạm được tìm theo toạ độ, nên toạ độ phải nằm trong 56 xã/phường cũ.
- Mọi trạm, cũ hay thêm, được coi có năng lực phục vụ như nhau (A20).
- **Kiểm tra sau khi chạy:** dòng `Trạm y tế` trên màn hình tóm tắt ghi tổng số trạm, tên trạm thêm, tên trạm bỏ. Dòng nhập sai không được
  tính; màn hình tóm tắt nêu rõ dòng số mấy, vì sao. Chi tiết: `2_chat_luong/spark_quarantine_tong_hop.csv` (nguồn `tyt_raw`), `2_chat_luong/qa_stations.csv`.

#### 3. Nhập kết quả khảo sát thực địa

Mở `data/khao_sat/diem_khao_sat.xlsx` bằng Excel. Mỗi dòng là một điểm gợi ý, có link Google Maps. Chỉ gõ được vào **ô vàng**; các ô khác đã khoá.

| Tình huống | Ô "TOẠ ĐỘ THỰC ĐỊA (nhập)" | Ô "KẾT QUẢ (Chọn / Loại)" |
|---|---|---|
| Tìm được chỗ đặt trạm khác vị trí gợi ý | dán toạ độ, ví dụ `15.98500, 108.10800` | `Chọn` |
| Vị trí gợi ý dùng được luôn | để trống | `Chọn` |
| Điểm này không dùng được | để trống | `Loại` |
| Tự tìm được một điểm ngoài danh sách | dán toạ độ vào một dòng vàng trống bên dưới; tên xã ghi hay không đều được | `Chọn` |
| Chưa đi khảo sát | để trống | để trống |

Lấy toạ độ trên Google Maps: điện thoại thì bấm giữ đúng vị trí, máy tính thì bấm chuột phải, rồi chép dãy số dạng `15.98500, 108.10800`
(vĩ độ trước, kinh độ sau). Nhập xong, **lưu và đóng file** rồi bấm Cmd + Shift + B.

Sau khi chạy lại:
- Hình h7, h9 và bản đồ KML vẽ vị trí thực địa màu **xanh lá**, cùng vị trí gợi ý của các điểm chưa khảo sát.
- `5_khuyen_nghi/do_phu_khao_sat.csv` so độ phủ: hiện tại, thêm điểm mô hình, thêm điểm gợi ý, thêm các điểm đang dùng, chỉ các điểm đã khảo sát và chọn.
- Dòng `Khảo sát thực địa` trên màn hình tóm tắt đếm số điểm và nêu ô nào nhập sai, vì sao. Cột "Tình trạng" trong file Excel cũng ghi lý do.
- KPI hiện trạng (98,69%) **không đổi**, vì điểm khảo sát chưa phải trạm thật. Trạm xây xong thì thêm vào `location-tyt.xlsx` theo mục 2.

Phần bạn đã nhập được giữ lại qua mọi lần chạy, kể cả khi đổi ngưỡng làm danh sách gợi ý thay đổi. Trước mỗi lần ghi lại, bản cũ được chép vào
`logs/diem_khao_sat_ban_cu_<giờ>.xlsx`. Ghi chú chỉ nằm trong file Excel này, không ra bảng CSV hay bản đồ; nếu ghi chú có tên người hoặc số điện thoại
thì **đừng đưa file này lên GitHub**.

#### Các thay đổi khác

| Việc | Làm thế nào | Đọc gì sau khi chạy |
|---|---|---|
| Cập nhật danh sách CSKCB | `data/raw/danh-sach-cskcb.xlsx`, sheet đầu; cột `STT`, `Mã`, `Tên`, `Tuyến CMKT`, `Hạng bệnh viện`, `Cấp CMKT` (`Cấp ban đầu` / `Cấp cơ bản` / `Cấp chuyên sâu`), `Điểm`, `Địa chỉ`, `tọa độ` | `2_chat_luong/cskcb_danang.csv`; ghi thay đổi vào A17 trong `CLAUDE.md` |
| Đổi năm, tốc độ của từng loại đường, hộp bao | `scripts/chung/common.py`: `YEARS` / `BASE_YEAR` (2015–2024 / 2024), `PROJ_YEARS` / `FORECAST_YEAR`, `SPEED_KMH`, `BBOX`, `CRS_M`. Chúng gắn với dữ liệu đã tải nên không đưa vào `tham_so.toml` | Đổi `YEARS` phải sửa dòng `YRS=` trong `1a_tai_du_lieu.sh` và tải thêm; đổi `BASE_YEAR` làm đổi tên cột (`pop_2024`); ghi giả định vào `CLAUDE.md` |
| Thêm một quy tắc kiểm tra | Trong `b2_kiem_tra_lam_sach.py`, chèn cặp `("MA_LY_DO", điều_kiện_vi_phạm)` vào lời gọi `tach(...)` của nguồn cần thêm. Mã chỉ đánh dấu "ngoài phạm vi" (không phải lỗi) thì thêm vào `MA_NGOAI_PHAM_VI` | `2_chat_luong/spark_quarantine_tong_hop.csv` |
| Thêm một tham số mới | Một dòng trong bảng `THAM_SO` và một hằng số ở mục 2b của `scripts/chung/common.py`, một dòng trong `tham_so.toml` | `7_kiem_chung/tham_so_da_dung.csv` có dòng mới |
| Thêm một bảng kết quả mới | Thêm tên file vào `THU_MUC_BANG` (`common.py`); trong Spark Bước 1–4 gửi vào hàng chờ bằng `nc.xuat("ten.csv", df, S, note=…)`, Bước 5 tự ghi | `outputs/run_manifest.csv` có dòng mới |

---

## Phần B – Chạy có Docker (HDFS + YARN + JupyterLab, tuỳ chọn)

Cụm gồm 5 container: NameNode, DataNode, ResourceManager, NodeManager và JupyterLab có PySpark. Cùng một code Spark 5 bước như Phần A;
chỉ khác hai biến môi trường: `HDFS_URI` (đọc/ghi HDFS) và `SPARK_MASTER=yarn` (executor chạy trên YARN).

### B1. Chuẩn bị Docker Desktop (một lần)

1. Tải Docker Desktop tại https://www.docker.com/products/docker-desktop/, mở lên và chờ biểu tượng cá voi báo "running".
2. Docker Desktop → **Settings → Resources → Memory**: đặt 10–12 GB nếu máy có đủ RAM. Lý do: với máy ảo 7,7 GB, cả cụm đã dùng tới 7.387 MiB
   khi chạy YARN (đo 26/11/2026; đo lại 19/12/2026: 7.338 MiB), quá sát giới hạn: ngày 19/12/2026, 1 trong 4 lần chạy YARN bị dừng vì hết RAM.
   Chạy trên HDFS (task 3a) chỉ cần khoảng 5,9 GB nên để mức mặc định vẫn được.
3. Trên MacBook chip Apple (M1–M5): 4 image Hadoop chỉ có bản amd64 nên Docker chạy qua giả lập, chậm hơn nhưng vẫn chạy được.
   Image JupyterLab có bản arm64.

### B2. Bật cụm

Chạy task **Docker 1 – Bật cụm HDFS + YARN + JupyterLab**. Lần đầu phải tải 5 image (khoảng 9 GB).

**Thấy gì là đúng:** sau khoảng 30–40 giây, chạy lại `docker compose -f docker/docker-compose.yml ps`: cả 5 dòng có `(healthy)`.

### B3. Đưa Bronze lên HDFS

Phải chạy xong Phần A trước bước này, để có `data/lake/bronze` đầy đủ. Sau đó chạy task **Docker 2 – Đưa Bronze lên HDFS** (khoảng nửa phút).

HDFS giữ một **bản sao riêng** của Bronze (chỉ lần nạp mới nhất, vì Spark chỉ đọc lần đó). Vì vậy mỗi lần chạy lại Phần A, hãy chạy lại Docker 2 rồi mới chạy Spark trên cụm. Nếu quên mà file trạm
hoặc file CSKCB đã đổi, Spark dừng và nhắc `CAN CHAY task Docker 2 …`.

**Thấy gì là đúng:** dòng cuối `Da ghi logs/hdfs_yarn_cli_truoc_<giờ>.log`; trên http://localhost:9871 → Utilities → Browse the file system có `/mis5007/bronze`.

### B4. Chạy pipeline Spark 5 bước trên cụm

| Cách | Task | Thời gian | Ghi chú |
|---|---|---|---|
| **B4a – trên HDFS** (Spark `local[*]` trong container) | **Docker 3a – Chạy Spark 5 bước trên HDFS** | khoảng 1,5 phút | Đọc Bronze từ HDFS, ghi Silver / Gold lên HDFS |
| **B4b – trên YARN** (executor trên NodeManager) | Lần đầu: **Docker 3b – Đóng gói Python cho YARN** (khoảng 1 phút, gói 247 MB). Gói nằm lại trên HDFS khi dừng cụm, nên lần sau bỏ qua 3b. Sau đó: **Docker 3c – Chạy Spark 5 bước trên YARN** | khoảng 3–5 phút | NodeManager không có Python nên phải gửi kèm gói Python amd64 |

**Thấy gì là đúng:**
- Log in đủ 5 khối `===== BUOC 1` … `BUOC 5` và dòng `Doi soat: 47 phep, 0 LECH.` Có 47 thay vì 48 phép vì phép so với pyproj tự bỏ: container không có pyproj.
  Nếu đã đổi ngưỡng, file trạm hoặc file CSKCB thì dòng này là `Doi soat: 14 phep, 0 LECH.` (13 phép kiểm và 1 dòng `BỎ QUA`).
- Riêng YARN: dòng đầu log có `master=yarn`. Lần chạy lại ngày 27/11/2026 sau khi đổi tên: HDFS 77 giây, YARN 171 giây, cả hai 47/47 ĐẠT, ứng dụng
  `FINISHED` / `SUCCEEDED` (`logs/spark_5_buoc_20261127T005538Z.log`, `logs/spark_5_buoc_20261127T005707Z.log`).
- Thử lại ngày 19/12/2026 với ngưỡng 3,5 km: HDFS 81 giây, YARN 197 giây, `0 LECH`; KPI và điểm đề xuất trùng bản chạy trên máy (`logs/kiem_chung_cum_docker_20261219.log`).
- Chạy lại ngày 20/12/2026 với code cuối (ngưỡng 3 km): HDFS 81 giây, YARN 195 giây, 47/47 `ĐẠT`, ứng dụng `FINISHED` / `SUCCEEDED`; KPI, khuyến nghị và phương án gộp trạm trùng bản chạy trên máy, dự báo 2030 (ETS) lệch tối đa 289 người (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 8).

### B5. Xem kết quả trên cụm

Chạy task **Docker 4 – Liệt kê HDFS, fsck, ứng dụng YARN**. Kết quả ghi vào `logs/hdfs_yarn_cli_sau_<giờ>.log`; phải có `Status: HEALTHY`.

| Giao diện | Địa chỉ | Xem gì |
|---|---|---|
| HDFS NameNode | http://localhost:9871 | Utilities → Browse the file system → `/mis5007/bronze`, `silver`, `gold` |
| YARN ResourceManager | http://localhost:8088 | Applications: `mis5007_tram_y_te` `FINISHED` / `SUCCEEDED`; Nodes |
| JupyterLab | http://localhost:8888 | Mật khẩu ở dòng `JUPYTER_TOKEN` trong `docker/docker-compose.yml`; mở `work/mis5007_tram_y_te/notebooks/pyspark_hdfs_5_buoc.ipynb` |
| Spark UI | http://localhost:4041 | Chỉ có khi đang có job Spark chạy trong container |

Mở notebook ngay trong VS Code: mở `notebooks/pyspark_hdfs_5_buoc.ipynb` → **Select Kernel** → **Existing Jupyter Server** →
nhập `http://localhost:8888/?token=` kèm giá trị `JUPYTER_TOKEN`.

Danh sách ứng dụng trên YARN chỉ còn khi cụm đang bật. Dừng cụm là mất danh sách này, nên chụp màn hình nếu cần làm minh chứng.

### B6. Dừng cụm và lấy lại bộ số chuẩn trên máy (bắt buộc)

1. Chạy task **Docker 5 – Dừng cụm (giữ dữ liệu HDFS)**.
2. Bấm **Cmd + Shift + B** để chạy lại Phần A.

Lý do: khi chạy trên cụm, các bảng trong `outputs/tables/` là kết quả từ container, nơi thư viện khác phiên bản (dự báo 2030 lệch khoảng 7 người).
Báo cáo phải dùng bộ số chạy trên máy.

Quản lý cụm: `docker compose -f docker/docker-compose.yml ps | stop | start`. Lệnh `down -v` gỡ hẳn cụm và **xoá toàn bộ dữ liệu HDFS**.

### B7. Chạy lại trên cụm sau khi đổi ngưỡng, trạm hoặc dữ liệu

Cụm chỉ chạy phần Spark. Phần thu thập (`1b`, `1c`) và phần báo cáo luôn chạy trên máy, nên thứ tự là **máy → cụm → máy**.

| # | Làm | Thấy gì là đúng |
|---|---|---|
| 1 | Sửa file (mục A10), lưu, đóng Excel, rồi bấm **Cmd + Shift + B** và chờ chạy **hết** | `4. KẾT LUẬN: SẴN SÀNG DEMO` |
| 2 | Nếu định chạy YARN: tăng Memory của Docker Desktop lên 10–12 GB (mục B1). Rồi chạy task **Docker 1 – Bật cụm** | Sau khoảng 30 giây, các container ghi `(healthy)` |
| 3 | Task **Docker 2 – Đưa Bronze lên HDFS** | `Da ghi logs/hdfs_yarn_cli_truoc_<giờ>.log` |
| 4 | Task **Docker 3a** (HDFS) hoặc **Docker 3c** (YARN) | `Doi soat: … phep, 0 LECH.` |
| 5 | Task **Docker 4** | `Status: HEALTHY`; nếu chạy YARN thì ứng dụng `FINISHED` / `SUCCEEDED` |
| 6 | Task **Docker 5**, rồi bấm **Cmd + Shift + B** | `4. KẾT LUẬN: SẴN SÀNG DEMO`: bảng trở lại bộ số chạy trên máy |

Không phải dựng lại image hay container: thư mục dự án được gắn thẳng vào container JupyterLab, nên code mới và `tham_so.toml` có hiệu lực ngay.

---

## Phần C – Tra cứu

### C.1. Câu hỏi nào, xem file nào

Đường dẫn tính từ `outputs/tables/`.

| Câu hỏi | File | Cột / dòng cần đọc |
|---|---|---|
| Bao nhiêu % dân trong 3 km tới trạm? Theo đường đi, 15 phút? | `3_mo_ta_kpi/kpi_tong_hop_spark.csv` | dòng loại "KPI chính" |
| Dân bình quân mỗi trạm, p50, p95, dân > 5 km, người 60+, > 20 phút, CSKCB | `3_mo_ta_kpi/kpi_tong_hop_spark.csv` | dòng loại "KPI phụ", "KPI phụ (mới)" |
| Phường và xã miền núi chênh bao nhiêu? | `3_mo_ta_kpi/kpi_theo_nhom_spark.csv` | `ty_le_trong_3km_pct` theo `nhom` |
| So sánh 7 quận/huyện; xã nào yếu nhất? | `3_mo_ta_kpi/kpi_theo_quan_spark.csv`, `3_mo_ta_kpi/kpi_theo_xa_spark.csv` | sắp theo `ty_le_trong_3km_mang_duong_pct` |
| Thay đổi qua các năm 2015–2024 | `3_mo_ta_kpi/kpi_theo_nam_spark.csv`, `3_mo_ta_kpi/kpi_theo_xa_nam_spark.csv` | mỗi dòng một năm |
| Mỗi trạm phục vụ bao nhiêu dân? | `3_mo_ta_kpi/tram_vung_phuc_vu_spark.csv` | `dan_phuc_vu` |
| Dân ở xa tập trung ở đâu, vì sao? | `4_chan_doan/white_zones.csv`, hình h1, h2 | `loai_vung`, `nguyen_nhan` |
| Nên đặt thêm điểm ở đâu, được bao nhiêu? | `5_khuyen_nghi/greedy_sites.csv`, `5_khuyen_nghi/greedy_before_after.csv`, `5_khuyen_nghi/ban_do_truoc_sau_de_xuat.csv`, hình h7, h9 | `thu_tu`, `dan_moi_duoc_phu`, `ty_le_3km` theo `K` |
| Cần thêm bao nhiêu điểm để đạt x% dân, hoặc để đủ N trạm? | `5_khuyen_nghi/so_diem_can_them.csv` | `so_diem_can_them`, `tong_so_tram`; dòng đầu là mục tiêu đang chọn |
| Trạm nào quan trọng nhất với độ phủ, bao nhiêu dân chỉ trông vào trạm đó? | `5_khuyen_nghi/cham_diem_tram.csv` | `hang`, `dan_chi_tram_nay_phu`, `nhan_xet` |
| Đi khảo sát các điểm đó ở đâu? | `5_khuyen_nghi/diem_khao_sat.csv`, bản đồ `5_khuyen_nghi/diem_khao_sat.kml` | `lat`, `lon`, `google_maps`; `loai_diem`, `ly_do_thay`; `giu_lai_khi_doi_<m>m_pct` (mặc định 300 m) |
| Khảo sát xong thì độ phủ đổi thế nào? | `5_khuyen_nghi/do_phu_khao_sat.csv`, hình h7, h9 | mỗi dòng một phương án; `so_tram`, `ty_le_trong_3km_pct` |
| Sáp nhập 56 → 47 trạm ảnh hưởng thế nào? | `5_khuyen_nghi/scenario_nq1251.csv` | 3 kịch bản |
| Theo quy tắc thì trạm nào nên gộp; gộp xong tỷ lệ còn bao nhiêu, so với NQ 1251? | `5_khuyen_nghi/phuong_an_gop_tram.csv`, `5_khuyen_nghi/so_sanh_gop_tram_nq1251.csv` | `ket_luan`, `ly_do`, `tram_nhan_chinh`; `ty_le_trong_3km_pct`, `kc_trung_vi_m`, `dan_doi_tram` theo `kich_ban` |
| Trạm nào cần rà soát gộp? Quy tắc khớp NQ 1251 tới đâu? | `5_khuyen_nghi/ung_vien_gop_tram.csv`, `5_khuyen_nghi/doi_soat_nq1251_quy_tac.csv`, `5_khuyen_nghi/doi_soat_nq1251_theo_xa.csv` | `trang_thai_nq1251`; `dung_TP`, `bao_dong_gia_FP`, `bo_sot_FN` |
| Quanh mỗi TYT có bao nhiêu CSKCB? | `5_khuyen_nghi/tyt_cskcb.csv`, `5_khuyen_nghi/tyt_cskcb_theo_nhom.csv` | `cskcb_2km`, `kc_cskcb_gan_nhat_m` |
| Dự báo 2030; mô hình nào, sai số bao nhiêu; xã nào giảm tiếp cận? | `6_du_bao/forecast_total_2030.csv`, `6_du_bao/forecast_commune_2030.csv`, `6_du_bao/forecast_model_choice.csv`, `6_du_bao/access_2030_change.csv`, hình h5 | `dan_2030`, `dan_2030_lo80`, `dan_2030_hi80`; `MAPE_pct`; `giam_tiep_can` |
| Trạm có đặt đúng chỗ không? | `2_chat_luong/tram_y_te_56.csv`, `2_chat_luong/qa_stations.csv` | `kc_tram_tam_dan_cu_m`, `trong_ranh_gioi_xa` |
| Dữ liệu nào đã đọc, bao nhiêu dòng? | `1_du_lieu_nguon/bronze_danh_muc.csv`, `1_du_lieu_nguon/spark_bang_da_doc.csv` | `so_dong_doc` |
| Phạm vi Đà Nẵng cũ, 56 xã/phường | `7_kiem_chung/pham_vi_da_nang_cu.csv`, `1_du_lieu_nguon/xa_phuong_56_toa_do.csv`, hình h8 | khung toạ độ, số trên bản đồ |
| Lưới từng ô 100 m | `luoi_100m/dan_cu_luoi_100m.csv`, `luoi_100m/tiep_can_luoi_100m.csv` | ý nghĩa cột ở `7_kiem_chung/tu_dien_du_lieu.csv` |
| Parquet khác CSV thế nào khi quét? | `7_kiem_chung/so_sanh_parquet_csv.csv`, `logs/plan_pruning_2024.txt` | `dung_luong_file_quet_byte`, `partition_filters` |
| Bước Spark nào tốn thời gian nhất? | `7_kiem_chung/thoi_gian_5_buoc.csv` | `thoi_gian_giay`, `so_job_spark` |
| Con số nào dùng trong báo cáo, lấy từ đâu? | `7_kiem_chung/so_lieu_chot.csv` | `file`, `cach_lay`, `sha256_file` |
| Lần chạy này dùng ngưỡng nào, khác mặc định chỗ nào? | `7_kiem_chung/tham_so_da_dung.csv` | `gia_tri`, `mac_dinh`, `da_doi` |

Bảng Parquet tương ứng nằm trong `data/lake/gold/`. Số trong tên cột (`3km`, `5km`, `15_phut`…) là ngưỡng mặc định: đổi ngưỡng trong `tham_so.toml` thì tên cột đổi theo.

### C.2. Đọc kết quả kiểm tra trước khi dùng số

| Bảng | Đọc cột | Bình thường | Phải xử lý khi |
|---|---|---|---|
| `7_kiem_chung/doi_soat_spark.csv` | `ket_qua` | Mọi dòng `ĐẠT` (48 phép). Nếu bạn đã đổi ngưỡng, file trạm hoặc file CSKCB: 14 phép `ĐẠT`, còn 34 phép so với bộ số 19/11/2026 gộp thành một dòng `BỎ QUA` kèm lý do | Có dòng `LỆCH` |
| `7_kiem_chung/qa_summary.csv` | `dat` | 7 dòng `CẦN XEM` đã biết (dưới đây) | Xuất hiện `CẦN XEM` mới |
| `2_chat_luong/spark_so_dong_theo_nguon.csv` | `so_dong_loi_du_lieu`, `so_dong_ngoai_pham_vi` | Lỗi thật chỉ 9 dòng ở `tyt_raw` (dòng tiêu đề, tên quận trong Excel); ngoài phạm vi rất nhiều ở pixel dân số (NoData, ngoài 56 xã) | Lỗi xuất hiện ở nguồn khác, hoặc `tyt_raw` còn dưới 56 dòng sạch |

Bảy mục `CẦN XEM` đã biết, đều là hạn chế của dữ liệu:
- 8 trạm nằm ngoài ranh giới xã của chính nó, xa nhất 104 m, nhiều khả năng do ranh giới GADM thô.
- 1 trạm cách tâm dân cư xã trên 3 km: Trạm Y tế xã Hòa Ninh (3.150 m).
- 8 phường có ranh giới OSM khác GADM (IoU < 0,7).
- WorldPop lệch số liệu NQ 1251 khoảng 21% ở cả năm 2023 và 2024. Mục này chiếm 2 dòng `CẦN XEM`.
- Quy tắc ±3% chỉ 2/17 bản ghi đạt ở cả năm 2023 và 2024. Mục này cũng chiếm 2 dòng `CẦN XEM`, và chỉ là **cảnh báo**, không phải lỗi.

### C.3. Biến môi trường

| Biến | Script đọc | Mặc định | Tác dụng |
|---|---|---|---|
| `PAR` | `1a_tai_du_lieu.sh` | `4` | Số luồng tải song song |
| `PYTHON` | `chay_toan_bo.sh` | `.venv/bin/python` | Trình thông dịch Python |
| `JAVA_HOME` | `spark_chung.py` | tự tìm `/opt/homebrew/opt/openjdk@17` | Java cho Spark |
| `HDFS_URI` | `spark_chung.py` | không đặt | Đặt thì Bronze / Silver / Gold nằm trên HDFS (Phần B) |
| `SPARK_MASTER` | `spark_chung.py` | `local[*]` | `yarn` để chạy executor trên YARN (cần `HDFS_URI`) |
| `SPARK_DRIVER_MEMORY` | `spark_chung.py` | `4g` (`2g` khi YARN) | Bộ nhớ driver |
| `SPARK_SHUFFLE_PARTITIONS` | `spark_chung.py` | `16` | Số phân vùng khi shuffle |
| `SPARK_UI` | `spark_chung.py` | `false` | `true` bật Spark UI (http://localhost:4040 trên máy) |
| `SPARK_PARTITION_OVERWRITE` | `spark_chung.py` | `static` | `dynamic` chỉ ghi đè phân vùng có trong dữ liệu mới |
| `HDFS_REPLICATION` | `spark_chung.py` | `1` | Hệ số nhân bản khi ghi HDFS |
| `SPARK_EXECUTOR_INSTANCES`, `SPARK_EXECUTOR_CORES`, `SPARK_EXECUTOR_MEMORY`, `YARN_PY_ARCHIVE` | `spark_chung.py` | `2`, `2`, `1g`, gói trên HDFS | Tài nguyên executor khi chạy YARN |
| `HDFS_DIR`, `NN`, `RM`, `NB`, `REBUILD` | `hdfs_yarn_cli.sh`, `yarn_python_env.sh` | `/mis5007`, tên container, `0` | Thư mục gốc trên HDFS, tên container, `REBUILD=1` để đóng gói lại Python |

### C.4. Xử lý sự cố

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `uv: command not found` sau khi cài | Terminal cũ chưa nhận đường dẫn | Đóng và mở lại Terminal / VS Code |
| Góc dưới phải không ghi `.venv`; `ModuleNotFoundError` | Chưa chọn trình thông dịch hoặc chưa cài thư viện | Cmd + Shift + P → **Python: Select Interpreter** → `.venv`; chạy lại lệnh cài ở A4 |
| `Unable to locate a Java Runtime`, `JAVA_GATEWAY_EXITED` | Chưa cài Java 17 | `brew install openjdk@17` |
| Máy Mac chip Intel báo không thấy Java | Java nằm ở chỗ khác | Sửa `JAVA_HOME` trong `.vscode/settings.json`, `tasks.json`, `launch.json` thành `/usr/local/opt/openjdk@17` |
| `1a_tai_du_lieu.sh` báo `FAIL` | Mạng chập chờn, máy chủ bận | Chạy lại task; file đã tải được bỏ qua |
| `FileNotFoundError: Chua co Bronze …` | Chạy Spark khi chưa chạy `1b`, `1c` | Cmd + Shift + B |
| `Python in worker has different version` | Spark gọi nhầm Python hệ thống | Chạy bằng task hoặc F5 (đã dùng `.venv`) |
| `RuntimeError: Thieu …/_SUCCESS` | Lần ghi Parquet trước bị ngắt giữa chừng | Chạy lại task **2 – Pipeline Spark 5 bước** |
| Spark báo `Java heap space` | Driver thiếu bộ nhớ | Đặt `SPARK_DRIVER_MEMORY=6g` trước lệnh chạy |
| `doi_soat_spark.csv` có `LỆCH` ở phần "So voi 19/11/2026" | Dữ liệu tải về (WorldPop, mạng đường, ranh giới) đã đổi so với lần chốt | Bình thường nếu chủ động tải lại dữ liệu: ghi lý do vào báo cáo; không đổi gì thì đọc log. Đổi ngưỡng, file trạm, file CSKCB thì các phép này hiện `BỎ QUA`, không hiện `LỆCH` |
| `doi_soat_spark.csv` có `LỆCH` ở phần bảo toàn | Lỗi trong pipeline | Đọc log mới nhất `logs/spark_5_buoc_*.log` |
| `tham_so.toml CAN SUA: …` | Nhập sai: dùng dấu phẩy cho số lẻ, ghi thêm dấu %, viết sai tên, ngưỡng vùng trắng nhỏ hơn ngưỡng chính, nhập cả hai dòng mục tiêu… | Sửa đúng dòng được nêu. Không nhớ số cũ thì xoá cả dòng, dự án dùng lại giá trị mặc định |
| `CAN CHAY LAI TOAN BO (Cmd+Shift+B) …` | Đã đổi ngưỡng hoặc file Excel nhưng chỉ chạy lẻ một phần | Bấm Cmd + Shift + B |
| `CAN CHAY LAI TOAN BO … lan nap truoc bi ngat giua chung` | Lần chạy `1b` hoặc `1c` trước bị dừng giữa chừng, file Bronze thiếu dòng | Bấm Cmd + Shift + B và chờ chạy hết. Đang chạy trên cụm thì chạy lại cả task **Docker 2** |
| `CAN CHAY task Docker 2 …` | Bronze trên HDFS chưa có, hoặc file trạm / file CSKCB trên HDFS khác bản trên máy | Chạy task **Docker 2**, rồi chạy lại task Docker 3 |
| `CAN CHAY diem_khao_sat.py TRUOC …` | Đã sửa file khảo sát rồi chạy thẳng task 3 | Chạy task **3a** rồi task **3**, hoặc bấm Cmd + Shift + B |
| `… diem_khao_sat.xlsx dang mo trong Excel` | File khảo sát đang mở nên chương trình chưa ghi lại được | Lưu, đóng file, chạy lại |
| `Khong doc duoc … diem_khao_sat.xlsx`, `… thieu cot` | File khảo sát bị hỏng hoặc bị đổi tên cột | Sửa lại tên cột, hoặc chép đè bản cũ `logs/diem_khao_sat_ban_cu_<giờ>.xlsx` rồi đổi về đúng tên file |
| F5 không chạy | Thiếu extension | Cài **Python Debugger** |
| `docker: Cannot connect to the Docker daemon` | Docker Desktop chưa mở | Mở Docker Desktop, chờ "running" |
| `port is already allocated` | Cổng bị chương trình khác dùng | Đổi số bên trái dấu `:` trong `docker/docker-compose.yml` |
| Trên HDFS báo `Path does not exist: …/bronze/…` | Chưa đưa Bronze lên HDFS | Task **Docker 2** |
| `SPARK_MASTER=yarn` báo không thấy `pyspark_env.tar.gz` | Chưa đóng gói Python | Task **Docker 3b** |
| `SystemExit: SPARK_MASTER=yarn can HDFS_URI` | YARN cần dữ liệu trên HDFS | Dùng task **Docker 3c** (đã có `HDFS_URI`) |
| Chạy YARN mà báo `Answer from Java side is empty`, `Connection refused` | Máy ảo Docker hết RAM, kernel giết cả tiến trình Spark | Tăng Memory của Docker Desktop lên 10–12 GB (B1) rồi chạy lại; hoặc dùng task **Docker 3a**, cần ít RAM hơn |
| `Lost executor … Exit status: 137` | Máy ảo Docker hết RAM, kernel giết executor (Spark tự chạy lại) | Giữ `SPARK_EXECUTOR_MEMORY=1g`; tăng Memory cho Docker Desktop (B1) |
| Executor YARN lỗi `./pyenv/bin/python` hoặc import numpy | Gói Python cũ | `REBUILD=1 bash scripts/cum_hdfs_yarn/yarn_python_env.sh` |
| Màn hình tóm tắt báo `CHƯA SẴN SÀNG`, task dừng | Có phép đối soát `LỆCH`, file sổ kết quả không `ĐẠT`, không thấy dòng NQ 1251 `KHOP`, một dòng trạm hoặc ô khảo sát nhập sai, đã đổi ngưỡng hoặc file mà chưa chạy lại, hoặc thiếu bảng | Đọc danh sách việc cần xem ngay dưới dòng kết luận; cách xử lý từng trường hợp: [HUONG_DAN_DEMO.md](HUONG_DAN_DEMO.md), mục 7 |
| Ổ đĩa đầy dần | Mỗi ngày chạy `1b` lại thêm một lần nạp Bronze (145,5 MiB, thư mục `ingestion_date=<ngày>`; `logs/kiem_chung_toi_uu_code_20261214.log` mục 6) | Spark chỉ đọc lần nạp mới nhất. Xoá **bằng tay** các thư mục `ingestion_date` cũ trong `data/lake/bronze/source_system=*/`, giữ ngày mới nhất và một ngày trước đó để còn so sánh, và chỉ giữ lần nạp đầy đủ: lần nạp bị ngắt giữa chừng (Spark dừng với dòng `… lan nap truoc bi ngat giua chung`) thì chạy lại toàn bộ rồi xoá thư mục ngày đó nếu nó không còn là ngày mới nhất (không có lệnh tự xoá vì Bronze là tầng chỉ thêm). Lần chạy sau, `bao_cao.py` tự bỏ khỏi `outputs/run_manifest.csv` các dòng trỏ tới file đã xoá (dòng log `Bo … dong so run_manifest …`). Lần dọn gần nhất: 20/12/2026 (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log`) |

Không tìm ra nguyên nhân: mở log mới nhất của phần bị lỗi trong `logs/`.

### C.5. Khi đưa số liệu vào báo cáo

- Mỗi con số phải dẫn về một file trong `outputs/tables/` hoặc `logs/`; `7_kiem_chung/so_lieu_chot.csv` đã ghi sẵn file và cách lấy. Chưa có file thì ghi "chưa có số".
- Lỗi dữ liệu là 9 dòng; 3.030.871 dòng còn lại là **ngoài phạm vi** (NoData, ngoài 56 xã), không phải lỗi (`2_chat_luong/spark_quarantine_tong_hop.csv`).
- WorldPop là ước tính mô hình. Quy tắc ±3% chỉ là cảnh báo. Số sau 2024 là **dự báo**, luôn kèm khoảng 80% (A9).
- Ngưỡng 3 km là giả định của nhóm (A1), luôn kèm 2 km, 5 km, đường đi, 15 phút; 20 phút là A18. Dùng ngưỡng khác thì ghi rõ ngưỡng và lý do; cấu hình của lần chạy nằm ở `7_kiem_chung/tham_so_da_dung.csv`.
- `ung_vien_gop_tram.csv` là danh sách **rà soát**, không phải đề nghị đóng trạm (A15, A16). Số đếm CSKCB là sàn dưới (A17).
- Không dẫn "tăng tốc 10–15 lần", "tiết kiệm 70% I/O" (chưa từng đo); dẫn `7_kiem_chung/so_sanh_parquet_csv.csv`.
- Ghi giấy phép: WorldPop CC BY 4.0; "© OpenStreetMap contributors" (ODbL 1.0); GADM chỉ dùng học thuật, không phân phối lại; AWS Terrain Tiles ghi nguồn.

## Danh sách tự kiểm tra

- [ ] Góc dưới phải VS Code ghi `3.11.x ('.venv')`.
- [ ] Task **0 – Kiểm tra máy** báo `KET QUA: du dieu kien.`
- [ ] Cmd + Shift + B chạy xong; màn hình tóm tắt ghi `4. KẾT LUẬN: SẴN SÀNG DEMO` (đã gồm đối soát `48/48 phép ĐẠT`,
      sổ kết quả `64 file, 64 ĐẠT`, NQ 1251 `KHOP`).
- [ ] `3_mo_ta_kpi/kpi_tong_hop_spark.csv`: tổng dân 2024 = 1.177.774; trong 3 km = 98,69%; theo mạng đường = 96,10%; trong 15 phút = 99,71%.
- [ ] `outputs/figures/` có h1–h5, h7–h9.
- [ ] (Nếu đã đi khảo sát) dòng `Khảo sát thực địa` của màn hình tóm tắt đếm đúng số điểm bạn đã nhập và không báo ô nào nhập sai.
- [ ] (Nếu làm Phần B) đã dừng cụm và chạy lại Cmd + Shift + B.
