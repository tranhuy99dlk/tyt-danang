# Hướng dẫn demo và giới thiệu sản phẩm trên VS Code

Kịch bản từng bước để trình bày đồ án MIS5007 như một **sản phẩm thực tế**: mở VS Code, chạy thật, chỉ vào file thật, đọc số thật.
Mỗi bước của kịch bản có bốn phần: **Thao tác** (bấm gì, mở file nào), **Nói** (câu mẫu), **Người xem thấy**, **Vì sao**.

**Số liệu dùng trong tài liệu này:**
- Mọi con số là của **cấu hình mặc định** (ngưỡng 3 km, 56 trạm) và dẫn về file trong `outputs/tables/`. Lần chạy gần nhất: 20/12/2026 lúc 08:01
  (`logs/spark_5_buoc_20261220T010156Z.log`, giờ UTC trong tên file): `SẴN SÀNG DEMO`, 48/48 đối soát, 64/64 file đúng SHA-256.
- Đợt tối ưu code ngày 14/12 và phần nhập ngưỡng, trạm, khảo sát ngày 19/12/2026 không làm đổi số khi giữ cấu hình mặc định
  (`logs/kiem_chung_toi_uu_code_20261214.log`, `logs/kiem_chung_tham_so_khao_sat_20261219.log`). Phần mục tiêu % dân, tổng số trạm, gộp trạm
  và đợt soát code ngày 20/12/2026 cũng vậy (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 2 và 13).
- Nếu đã đổi dữ liệu, ngưỡng hoặc số trạm rồi chạy lại, **đọc số mới từ file**, không đọc số trong tài liệu này.
  Task **4 – Tóm tắt kết quả** in sẵn các số chính, mỗi số kèm tên file nguồn.

Cách cài và chạy: [HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md). Nội dung báo cáo đầy đủ: [BAO_CAO_7_GIAI_DOAN.md](BAO_CAO_7_GIAI_DOAN.md).
"Chạy task X" nghĩa là: Cmd + Shift + P → gõ **Tasks: Run Task** → chọn X.

| Mục | Dùng khi |
|---|---|
| [0. Sản phẩm là gì](#0-sản-phẩm-là-gì) | Mở đầu: giới thiệu 30 giây và 2 phút |
| [1. Chuẩn bị](#1-chuẩn-bị) | Một ngày trước, 30 phút trước, 1 phút trước |
| [2. Chọn độ dài buổi demo](#2-chọn-độ-dài-buổi-demo) | 5, 10 hoặc 18 phút |
| [3. Kịch bản từng bước](#3-kịch-bản-từng-bước-trên-vs-code-18-phút) | Trên sân khấu |
| [4. Đi theo một ô dữ liệu](#4-đi-theo-một-ô-dữ-liệu-từ-bronze-tới-kết-quả) | Khi được hỏi "dữ liệu đi qua từng bước thế nào" |
| [5. Dùng sản phẩm sau buổi demo](#5-dùng-sản-phẩm-sau-buổi-demo) | Trả lời câu hỏi của Sở Y tế, cập nhật dữ liệu |
| [6. Đọc code cho người mới](#6-đọc-code-cho-người-mới) | Khi được hỏi về code, hoặc tự ôn trước khi bảo vệ |
| [7. Khi gặp sự cố](#7-khi-gặp-sự-cố) | Lỗi lúc chạy trực tiếp |
| [8. Câu hỏi thường gặp](#8-câu-hỏi-thường-gặp) | Phần hỏi đáp |
| [9. Gắn với chuẩn đầu ra học phần](#9-gắn-với-chuẩn-đầu-ra-học-phần) | Bảo vệ đồ án |
| [10. Những câu không nên nói](#10-những-câu-không-nên-nói) | Đọc lại trước khi lên trình bày |

---

## 0. Sản phẩm là gì

### Giới thiệu trong 30 giây

> "Đây là một hệ thống phân tích dữ liệu lớn giúp Sở Y tế trả lời bốn câu hỏi: bao nhiêu phần trăm dân sống trong 3 km tới trạm y tế,
> ai đang ở ngoài, vì sao, và nên đặt thêm hoặc rà soát trạm nào. Đầu vào là dữ liệu mở – lưới dân số WorldPop 100 m của 10 năm,
> bản đồ đường OpenStreetMap, độ cao – cùng toạ độ 56 trạm. Đầu ra là bộ chỉ số, bản đồ và danh sách khuyến nghị, mỗi con số đều truy
> được về file nguồn. Toàn bộ chạy lại bằng một phím trong khoảng một phút, rồi máy tự kiểm tra kết quả."

| | Nội dung |
|---|---|
| Người dùng | Ban lãnh đạo Sở Y tế (ra quyết định), nhóm phân tích (vận hành hằng năm) |
| Đầu vào | 158 file nguồn mở (1.066 MB, `data/manifest_raw.csv`) + 2 file Excel nhóm chuẩn bị + 4 bảng tham chiếu; ngưỡng nghiên cứu và mục tiêu nhập ở `tham_so.toml`, kết quả khảo sát nhập ở `data/khao_sat/diem_khao_sat.xlsx` |
| Xử lý | Thu thập đa nguồn → hồ dữ liệu Bronze / Silver / Gold → pipeline Spark 5 bước → báo cáo → màn hình tóm tắt tự kiểm tra |
| Đầu ra | 58 bảng CSV, 8 hình, 1 file bản đồ KML để đi khảo sát, 15 bảng Gold Parquet, sổ truy vết SHA-256 |
| Giá trị | Biết chính xác 2.624 người ở xa trạm hơn 5 km nằm ở đâu và vì sao; biết thêm 5 trạm đúng chỗ thì tỷ lệ dân trong 3 km tăng từ 98,69% lên 99,53% |

### Giới thiệu sản phẩm trong 2 phút

Dùng khi giới thiệu cho người không cần xem kỹ thuật. Mỗi dòng nói một câu, chỉ vào đúng một thứ trên màn hình.

| Phần | Câu nói mẫu | Chỉ vào |
|---|---|---|
| Vấn đề | "Từ 01/01/2025 Đà Nẵng sắp xếp lại xã/phường. Sở cần biết mạng lưới 56 trạm y tế còn phủ đủ dân không, và nên thêm hay rà soát trạm nào." | Hình `h8_ban_do_hanh_chinh_truoc_2025.png` |
| Giải pháp | "Một pipeline dữ liệu lớn chạy bằng một phím: gom dữ liệu dân số, đường, độ cao với toạ độ 56 trạm, xử lý bằng Spark, ra chỉ số, bản đồ và khuyến nghị." | Cây thư mục `scripts/` |
| Kết quả | "98,69% dân sống trong 3 km tới trạm. Nhưng 2 xã miền núi chỉ đạt 47,87%. Thêm 5 điểm đúng chỗ thì tỷ lệ chung lên 99,53%." | `3_mo_ta_kpi/kpi_tong_hop_spark.csv`, hình `h9_truoc_sau_de_xuat.png` |
| Tin cậy | "48 phép đối soát đều đạt. Mỗi con số có file nguồn và mã SHA-256. Sau mỗi lần chạy, máy tự kiểm tra và báo SẴN SÀNG." | Màn hình tóm tắt trong Terminal |
| Cách dùng | "Sở đặt mục tiêu 99,8% dân, hay muốn có 60 trạm: ghi một con số, bấm một phím, máy trả lời cần thêm mấy điểm và đặt ở đâu." | Mục 5 của tài liệu này |
| Giới hạn | "Dân số là ước tính mô hình WorldPop. Ngưỡng 3 km là giả định của nhóm. Toạ độ trạm chưa kiểm chứng thực địa." | Mục 10 |

### Ba thông điệp người nghe phải nhớ

1. **Mạng lưới đã phủ gần hết dân: vấn đề nằm ở 2 xã miền núi và ở vị trí trạm, không phải thiếu trạm đại trà.**
   - 98,69% dân trong 3 km; 99,71% dân tới trạm trong 15 phút (`3_mo_ta_kpi/kpi_tong_hop_spark.csv`).
   - Xã miền núi chỉ có 47,87% dân trong 3 km (cùng file).
   - Trạm Hòa Ninh cách tâm dân cư của xã 3.150 m (`2_chat_luong/tram_y_te_56.csv`).
2. **Dữ liệu được xử lý có kiểm soát.**
   - Chỉ 9 dòng lỗi thật bị cách ly.
   - 3.030.871 dòng ngoài phạm vi được tách riêng và **không** gọi là lỗi (`2_chat_luong/spark_quarantine_tong_hop.csv`).
   - 48/48 phép đối soát ĐẠT (`7_kiem_chung/doi_soat_spark.csv`).
3. **Lựa chọn kỹ thuật có số đo chứng minh:** trên cùng một truy vấn, Parquet phân vùng quét ít hơn CSV phẳng 38,79 lần
   (`7_kiem_chung/so_sanh_parquet_csv.csv`).

---

## 1. Chuẩn bị

### Một ngày trước

- [ ] Bấm **Cmd + Shift + B**. Chờ khoảng một phút. Dòng gần cuối Terminal phải là `4. KẾT LUẬN: SẴN SÀNG DEMO …`.
- [ ] Trong màn hình tóm tắt, phần 1 phải có đúng **7 dòng `CẦN XEM`** đã biết (danh sách ở
      [HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md#c2-đọc-kết-quả-kiểm-tra-trước-khi-dùng-số)). Có dòng mới thì tìm hiểu trước buổi demo.
- [ ] Ghi số liệu lên slide **từ** màn hình tóm tắt hoặc từ `7_kiem_chung/so_lieu_chot.csv` (file này có file nguồn và SHA-256 cho từng con số).
- [ ] Chụp màn hình dự phòng: màn hình tóm tắt, cây thư mục `data/lake/`, các hình h1, h3, h8, h9.
- [ ] (Chỉ khi demo cụm) Chạy Phần B của hướng dẫn chạy tới bước B5, chụp http://localhost:9871 và http://localhost:8088, rồi **giữ cụm bật**
      tới buổi demo hoặc dùng ảnh chụp.

### 30 phút trước

- [ ] Mở VS Code ở thư mục dự án, đóng hết tab thừa. Đóng các ứng dụng nặng khác để lúc chạy trực tiếp máy không bị chậm.
- [ ] Phóng to cho khán giả đọc được: Cmd + `=` hai–ba lần; chữ Terminal to theo.
- [ ] Mở sẵn các tab theo thứ tự sẽ trình bày (tab mở trước nằm bên trái):
  1. `README.md` (bấm chuột phải → **Open Preview**)
  2. `outputs/figures/h8_ban_do_hanh_chinh_truoc_2025.png`
  3. `outputs/tables/1_du_lieu_nguon/spark_bang_da_doc.csv`
  4. `scripts/2_spark_5_buoc/chay_spark.py`
  5. `scripts/2_spark_5_buoc/b2_kiem_tra_lam_sach.py`
  6. `outputs/tables/2_chat_luong/spark_quarantine_tong_hop.csv`
  7. `logs/plan_khoang_cach_2024.txt`
  8. `outputs/tables/7_kiem_chung/so_sanh_parquet_csv.csv`
  9. `outputs/tables/3_mo_ta_kpi/kpi_tong_hop_spark.csv`
  10. `outputs/figures/h1_ban_do_khoang_cach.png`
  11. `outputs/figures/h9_truoc_sau_de_xuat.png`
  12. `outputs/tables/7_kiem_chung/doi_soat_spark.csv`
  13. `outputs/tables/5_khuyen_nghi/phuong_an_gop_tram.csv`
  14. `tham_so.toml` (chỉ khi làm phần "Đổi tham số ngay trước khán giả")
- [ ] Mở sẵn một Terminal trong VS Code (`Ctrl` + `` ` ``) và kéo khung Terminal cao khoảng 1/3 màn hình.

### 1 phút trước

- [ ] Chạy task **4 – Tóm tắt kết quả (kiểm tra trước khi demo)**. Task này chỉ **đọc** bảng đã có, chạy xong trong khoảng một giây,
      không tính lại số nào. Thấy `SẴN SÀNG DEMO` là được.
- [ ] Bấm Cmd + K trong Terminal để xoá màn hình. Khán giả sẽ thấy một lần chạy sạch từ đầu.

### Màn hình tóm tắt trông như thế nào

Đây là kết quả thật của lần chạy toàn bộ dự án ngày 20/12/2026 (giờ Việt Nam), cấu hình mặc định (`logs/tom_tat_ket_qua_20261219T174122Z.log`, giờ UTC trong tên file).

```
TÓM TẮT KẾT QUẢ – kiểm tra trước khi demo (chỉ đọc bảng trong outputs/tables/, không tính số mới)
1. KIỂM TRA
  Cấu hình             : mặc định (tham_so.toml)
  Trạm y tế            : 56 trạm đang dùng; 0 thêm; 0 bỏ; 0 không có toạ độ nên dùng vị trí ước lượng (A5)
  Đối soát             : 48/48 phép ĐẠT  (7_kiem_chung/doi_soat_spark.csv)
  Kiểm tra chất lượng  : 28 kiểm tra, 21 ĐẠT, 7 CẦN XEM (cảnh báo, không phải lỗi)  (7_kiem_chung/qa_summary.csv)
      CẦN XEM [Sai toạ độ] Trạm nằm ngoài ranh giới xã của chính nó: 8
      CẦN XEM [Sai toạ độ] Trạm cách tâm dân cư xã > 3 km: 1
      CẦN XEM [Sai toạ độ] Xã có IoU OSM-GADM < 0,7: 8
      CẦN XEM [Lệch tổng] WorldPop 2023: bản ghi lệch số liệu NQ 1251 trong ±3% (quy tắc thiết kế): 2/17
      CẦN XEM [Lệch tổng] WorldPop 2023 so với số liệu NQ 1251 (17 đơn vị/nhóm): MAPE (%): 21.2
      CẦN XEM [Lệch tổng] WorldPop 2024: bản ghi lệch số liệu NQ 1251 trong ±3% (quy tắc thiết kế): 2/17
      CẦN XEM [Lệch tổng] WorldPop 2024 so với số liệu NQ 1251 (17 đơn vị/nhóm): MAPE (%): 21.0
  Sổ kết quả (SHA-256) : 64 file, 64 ĐẠT  (7_kiem_chung/kiem_tra_run_manifest.csv)
  Đối chiếu NQ 1251    : 17 xa gop thanh 8 don vi - code va file tham chieu KHOP  (logs/spark_5_buoc_<giờ>.log)
  Khảo sát thực địa    : 0 thực địa, 0 đã loại, 5 chưa khảo sát  (nhập ở data/khao_sat/diem_khao_sat.xlsx)
2. CON SỐ CHÍNH (năm hiện trạng là ước tính WorldPop; sau 2024 là dự báo)
  Tổng dân 56 xã/phường năm 2024 (WorldPop, ước tính)           1.177.774 người
  Tổng dân 60+ năm 2024                                           134.755 người
  Số trạm y tế                                                         56 trạm
  Tỷ lệ dân trong 3 km đường chim bay tới trạm gần nhất             98,69 %
  Tỷ lệ dân trong 3 km theo mạng đường                               96,1 %
  Tỷ lệ dân tới trạm trong 15 phút xe máy                           99,71 %
      (nguồn: 3_mo_ta_kpi/kpi_tong_hop_spark.csv)
  Tỷ lệ dân trong 3 km nếu thêm 5 điểm đề xuất                      99,53 %
      (nguồn: 5_khuyen_nghi/greedy_before_after.csv, dòng K = 5; K = 0 là hiện trạng)
  Cần thêm để đạt 99,5 / 99,8 / 99,9 / 100% dân trong 3 km   5 / 10 / 13 / 41 điểm
      (nguồn: 5_khuyen_nghi/so_diem_can_them.csv; vị trí 10 điểm đang chọn: 5_khuyen_nghi/greedy_sites.csv; mức khác: ghi muc_tieu_phu_pct rồi chạy lại)
  Ứng viên gộp trạm (A15) nên gộp theo 3 điều kiện (A22)            12/17 trạm (12 ở xã NQ 1251 cũng gộp)
  Trong 3 km: 56 trạm (hiện trạng)                                  98,69 %  (đường đi 96,1%, trung vị 611 m)
  Trong 3 km: 44 trạm - gộp theo quy tắc (A15, A22)                 98,69 %  (đường đi 96,09%, trung vị 728 m)
  Trong 3 km: 47 trạm - NQ 1251, giữ trạm tốt nhất mỗi nhóm         98,69 %  (đường đi 96,1%, trung vị 647 m)
  Trong 3 km: 47 trạm - NQ 1251, giữ trạm kém nhất mỗi nhóm         98,69 %  (đường đi 96,09%, trung vị 699 m)
      (nguồn: 5_khuyen_nghi/phuong_an_gop_tram.csv, 5_khuyen_nghi/so_sanh_gop_tram_nq1251.csv)
  Tổng dân 56 xã năm 2030 – DỰ BÁO, không phải số đo            1.214.516 người (khoảng 80%: 1.205.428 – 1.223.605)
      (nguồn: 6_du_bao/forecast_total_2030.csv)
  Tỷ lệ dân trong 3 km năm 2030 – DỰ BÁO, giữ 56 trạm               98,69 %
      (nguồn: 6_du_bao/access_2030_total.csv)
  Byte phải quét: CSV phẳng (P2) so với Parquet phân vùng (P1)        38,79 lần
      (nguồn: 7_kiem_chung/so_sanh_parquet_csv.csv, cột byte_quet_gap_bao_nhieu_lan_P1)
3. THỜI GIAN 5 BƯỚC SPARK (lần chạy mới nhất)
  Bước 1  Doc                       4.7 giây    34 job Spark
  Bước 2  Kiem tra & lam sach      16.6 giây    98 job Spark
  Bước 3  Bien doi                  9.8 giây   105 job Spark
  Bước 4  Tong hop                 13.2 giây   144 job Spark
  Bước 5  Ghi                       7.8 giây    63 job Spark
  Tổng 5 bước: 52.1 giây, 444 job Spark  (nguồn: 7_kiem_chung/thoi_gian_5_buoc.csv)
4. KẾT LUẬN: SẴN SÀNG DEMO – hình ở outputs/figures/, bảng ở outputs/tables/, kịch bản ở docs/HUONG_DAN_DEMO.md
```

Cách đọc:
- **Hai dòng đầu** (`Cấu hình`, `Trạm y tế`) cho biết đang dùng ngưỡng nào, bao nhiêu trạm. Đổi ngưỡng hoặc file trạm thì dòng `Cấu hình` ghi
  `ĐÃ ĐỔI` kèm từng mục, và 34 phép so với bộ số 19/11/2026 ghi `BỎ QUA` (mục 5.2).
- **Phần 1** quyết định kết luận. Một phép đối soát `LỆCH`, một file sai mã SHA-256, không thấy dòng NQ 1251 `KHOP`, một dòng trạm hoặc ô khảo sát
  nhập sai, hay ngưỡng đã đổi mà chưa chạy lại đều làm kết luận thành `CHƯA SẴN SÀNG`.
- **7 dòng `CẦN XEM`** là cảnh báo đã biết về dữ liệu, không phải lỗi. Máy in ra để không giấu, nhưng không làm hỏng kết luận.
- **Phần 2** là số dùng khi nói. Mỗi số có tên file nguồn bên dưới, đúng quy tắc "không bịa số". Dòng `Cần thêm để đạt …` trả lời sẵn câu
  "cần bao nhiêu trạm"; khi bạn nhập mục tiêu trong `tham_so.toml` thì có thêm dòng `Đang chọn: …`, và có thể thêm một dòng giải thích ngay dưới
  (mục tiêu không đạt được, nơi tới được chưa đạt mục tiêu, muốn nhiều trạm hơn số cần, hay muốn ít trạm hơn số đang có: hướng dẫn chạy, mục A10, phần 1b).
  Năm dòng `Ứng viên gộp trạm …` / `Trong 3 km: …` so mạng lưới hiện nay với phương án gộp theo quy tắc và hai kịch bản NQ 1251 (A22).
- **Phần 3** cho biết bước nào tốn thời gian nhất (Bước 2 và Bước 4).

---

## 2. Chọn độ dài buổi demo

| Độ dài | Người nghe | Đi theo | Chạy trực tiếp |
|---|---|---|---|
| 5 phút | Lãnh đạo Sở; giới thiệu sản phẩm | Mục 0 (2 phút) → Bước 6 (KPI, h1, h9) → câu kết của Bước 8 | Không. Mở màn hình tóm tắt đã chạy ở bước "1 phút trước" |
| 10 phút | Hội đồng, đối tác | Bước 1 → Bước 3 (trong lúc chờ chạy, nói nội dung Bước 2) → Bước 6 → Bước 7 → Bước 8 | Có, khoảng một phút |
| 18 phút | Bảo vệ học phần MIS5007 | Bước 1 → Bước 8 | Có. Thêm 2 phút đổi tham số (cuối mục 3, nên dùng `tong_so_tram = 60`), 3 phút cụm HDFS / YARN nếu đã chuẩn bị |

Thời gian chạy trực tiếp lấy từ lần chạy 14/12/2026:
- Cả bốn phần mất khoảng 50 giây. Đó là khoảng cách giữa giờ trong tên hai file `logs/1b_chuyen_doi_bronze_20261214T115941Z.log` và
  `logs/tom_tat_ket_qua_20261214T120031Z.log`.
- Riêng Spark mất 42 giây (`logs/spark_5_buoc_20261214T115946Z.log`, dòng `Thoi gian chay`); lần chạy 19/12/2026 mất 51 giây (`logs/spark_5_buoc_20261219T062544Z.log`).
- Lần chạy kiểm chứng 20/12/2026 (bản sao của dự án): cả pipeline 56 giây, riêng Spark 45 giây (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 13).

---

## 3. Kịch bản từng bước trên VS Code (18 phút)

Kịch bản đi theo 7 giai đoạn của vòng đời phân tích dữ liệu lớn. Phần kỹ thuật đi theo 5 bước Spark.

### Bước 1 · Vấn đề và sản phẩm (phút 0–2) – Giai đoạn 1

| | |
|---|---|
| **Thao tác** | Tab `README.md` (Preview): đọc câu hỏi quản lý. Chuyển sang tab `h8_ban_do_hanh_chinh_truoc_2025.png` |
| **Nói** | Đọc đoạn giới thiệu 30 giây ở mục 0. Sau đó: "Phạm vi là 56 xã/phường của Đà Nẵng **trước** ngày 01/01/2025 (45 phường, 11 xã). Từ 2025, Nghị quyết 1251 gộp 17 xã thành 8 đơn vị, nên câu hỏi mạng lưới trạm trở nên cấp thiết." |
| **Người xem thấy** | Bản đồ 56 đơn vị đánh số |
| **Vì sao** | Người nghe là lãnh đạo: mở đầu bằng quyết định cần ra, không bằng công nghệ |

### Bước 2 · Dữ liệu nhiều nguồn và cách thu thập (phút 2–4) – Giai đoạn 2

| | |
|---|---|
| **Thao tác** | Cột Explorer (Cmd + Shift + E): mở `scripts/1_thu_thap/` (3 file `1a`, `1b`, `1c`). Mở tab `spark_bang_da_doc.csv`. Mở `data/lake/bronze/` → `source_system=worldpop` → `ingestion_date=…` |
| **Nói** | "Dữ liệu đến từ 5 định dạng: GeoTIFF, JSON của OpenStreetMap, GeoJSON, ảnh độ cao, Excel. Mỗi loại có một bộ chuyển đổi đưa về **một hợp đồng chung**: thư mục theo nguồn và ngày nạp, giữ nguyên giá trị (kể cả mã NoData), ghi SHA-256. Spark đọc 11 bảng, 4.252.689 dòng, cộng 56 đa giác ranh giới." |
| **Người xem thấy** | Bảng danh mục: nguồn, ngày nạp, số cột schema, số dòng đọc; thư mục Bronze chia theo nguồn / ngày |
| **Vì sao** | Trả lời câu "đã làm gì với dữ liệu nhiều nguồn, vì sao làm vậy" (báo cáo mục 2.3) |

### Bước 3 · Chạy trực tiếp (phút 4–6) – Giai đoạn 5, Spark 5 bước

| | |
|---|---|
| **Thao tác** | Bấm **Cmd + Shift + B**. Trong khi chạy (khoảng một phút), chỉ vào Terminal. Chạy xong, cuộn Terminal tới khối `TÓM TẮT KẾT QUẢ` |
| **Nói** | "Một phím chạy cả bốn phần: thu thập → Spark 5 bước → báo cáo → tự kiểm tra. Đây là `BUOC 1 - Doc`, `BUOC 2 - Kiem tra & lam sach` … `BUOC 5 - Ghi`. Dòng `pop_100m_raw` ghi `tho 3006720` và `sach 408264`: 3 triệu dòng thô chỉ còn khoảng 408 nghìn dòng có dân trong phạm vi. Cuối cùng máy tự đọc lại kết quả và in một màn hình tóm tắt: 48/48 phép đối soát đạt, 64/64 file đúng mã SHA-256, kết luận **SẴN SÀNG DEMO**. Không ai phải mở từng file để kiểm tay." |
| **Người xem thấy** | 5 khối `BUOC`; dòng `Doi chieu NQ 1251 … KHOP`; dòng `Doi soat: 48 phep, 0 LECH.`; khối `TÓM TẮT KẾT QUẢ` gồm 4 phần (mục 1) |
| **Vì sao** | Chứng minh pipeline lặp lại được và tự kiểm tra: không chạy tay từng bước, không kiểm tay từng file |

### Bước 4 · Kiểm tra và làm sạch (phút 6–9) – Giai đoạn 3, Spark Bước 1–2

| | |
|---|---|
| **Thao tác** | Tab `chay_spark.py`: chỉ 5 khối `with nc.buoc(1, …)` … `nc.buoc(5, …)`. Tab `b2_kiem_tra_lam_sach.py`: bấm Cmd + ↓ để về cuối file, chỉ hàm `chay` – **mục lục** của Bước 2, mỗi dòng gọi một hàm nhỏ có số mục 2.1 … 2.12. Cmd + click vào `kiem_toa_do_tram` để nhảy tới hàm đó; Ctrl + `-` để quay lại. Cmd + F tìm `def tach`. Chuyển sang tab `spark_quarantine_tong_hop.csv` |
| **Nói** | "Bước 1 đọc bằng schema khai báo (`khai_bao_schema` trong `b1_doc.py`), không để Spark đoán kiểu; dòng sai kiểu rơi vào cột `_corrupt_record`. Bước 2 gắn mã lý do cho từng dòng: thiếu giá trị, sai kiểu, ngoài miền giá trị, trùng khoá. Code chia thành hàm nhỏ: đọc mục lục ở cuối file trước, cần chi tiết mới nhảy vào từng hàm. Kết quả: **9 dòng lỗi thật**, đều là dòng tiêu đề trong file Excel nhập tay. 3.030.871 dòng còn lại là mã NoData và pixel ngoài 56 xã – đó là **ngoài phạm vi, không phải lỗi**, nên được tách sang vùng riêng." |
| **Người xem thấy** | Mục lục ngắn có chú thích tiếng Việt từng dòng; hàm `tach`; bảng 7 nhóm lý do với cột `loai` = `LOI_DU_LIEU` / `NGOAI_PHAM_VI` |
| **Vì sao** | Pipeline có kiểm soát chất lượng và bảng cách ly; code đọc được; trung thực về dữ liệu (không gọi NoData là lỗi) |

### Bước 5 · Biến đổi, lưu trữ và quản trị (phút 9–11) – Giai đoạn 4, Spark Bước 3 và 5

| | |
|---|---|
| **Thao tác** | Explorer: `data/lake/silver/fact_dan_so_o_nam/year=2024/ma_quan=hoa_vang/` (thấy file `.snappy.parquet`). Tab `plan_khoang_cach_2024.txt`: Cmd + F tìm `BroadcastExchange`. Tab `so_sanh_parquet_csv.csv` |
| **Nói** | "Bước 3 nối 6 nguồn: bảng 56 trạm rất nhỏ được **broadcast** tới mọi executor nên bảng 41 nghìn ô không phải shuffle. Đây là bằng chứng trong kế hoạch thực thi. Silver lưu Parquet chia thư mục theo năm và quận: truy vấn năm 2024 chỉ đọc đúng thư mục đó. Đo thật trên cùng một truy vấn: Parquet quét 1.196.358 byte, CSV phẳng quét 46.402.204 byte, gấp 38,79 lần." |
| **Người xem thấy** | Thư mục `year=…/ma_quan=…`; nút `BroadcastExchange`, `BroadcastNestedLoopJoin`; cột `dung_luong_file_quet_byte`, `partition_filters` |
| **Vì sao** | Kiến trúc lưu trữ có thật (không chỉ hình vẽ), quyết định Parquet có số đo |

### Bước 6 · Kết quả cho người quyết định (phút 11–15) – Giai đoạn 5 và 6, Spark Bước 4

| | |
|---|---|
| **Thao tác** | Tab `kpi_tong_hop_spark.csv` → tab `h1_ban_do_khoang_cach.png` → mở `outputs/figures/h3_ty_le_3km_theo_xa.png` → tab `h9_truoc_sau_de_xuat.png` → mở `outputs/tables/5_khuyen_nghi/ung_vien_gop_tram.csv` và `5_khuyen_nghi/scenario_nq1251.csv` → tab `phuong_an_gop_tram.csv` (cột `ket_luan`, `ly_do`) |
| **Nói – mô tả** | "98,69% dân trong 3 km chim bay, 96,10% theo đường đi, 99,71% tới trạm trong 15 phút xe máy. Khoảng cách trung vị 611 m, nhưng 5% dân xa hơn 1.984 m." |
| **Nói – chẩn đoán** | "Phường đạt 99,71%, xã miền núi chỉ 47,87%. Thấp nhất là Hòa Ninh 42,19% (theo đường đi 34,90%). 91 trong 98 cụm dân cách trạm hơn 5 km mang cả yếu tố địa hình và dân cư phân tán." |
| **Nói – khuyến nghị** | "Thêm 5 trạm đúng chỗ: tỷ lệ 3 km từ 98,69% lên 99,53%, số dân cách trạm hơn 5 km từ 2.624 xuống 1.693. Theo quy tắc của nhóm, 17 trạm vào danh sách rà soát; 14 trong số đó NQ 1251 đã gộp, còn 3 trạm chưa gộp – đây là danh sách **rà soát**, không phải đề nghị đóng. Gộp 56 → 47 trạm không làm giảm tỷ lệ 3 km, nhưng khoảng cách trung vị tăng từ 611 m lên 647–699 m tuỳ chọn giữ trạm nào." |
| **Nói – gộp trạm theo quy tắc (A22)** | "Máy xét lần lượt 17 ứng viên, chỉ cho gộp khi đạt cả ba điều kiện: không đẩy ai ra ngoài 3 km, trạm nhận cách không quá 2 km, trạm nhận không đông quá trạm đông nhất hiện nay. Kết quả: 12/17 trạm nên gộp, cả 12 đều ở xã NQ 1251 cũng gộp; còn 44 trạm, tỷ lệ 3 km vẫn 98,69%, khoảng cách trung vị tăng từ 611 m lên 728 m. Đây vẫn là danh sách **rà soát**: máy chỉ xét khoảng cách và số dân, chưa xét nhân lực, năng lực trạm." |
| **Người xem thấy** | Bản đồ khoảng cách; biểu đồ tỷ lệ theo xã; bản đồ trước / sau khi thêm trạm; danh sách 17 trạm có cột `trang_thai_nq1251` |
| **Vì sao** | Trả lời trực tiếp câu hỏi quản lý, đủ ba loại phân tích: mô tả, chẩn đoán, khuyến nghị |

Nguồn số: `3_mo_ta_kpi/kpi_tong_hop_spark.csv`, `3_mo_ta_kpi/kpi_theo_xa_spark.csv`, `4_chan_doan/white_zones.csv`,
`5_khuyen_nghi/greedy_before_after.csv`, `5_khuyen_nghi/ung_vien_gop_tram.csv`, `5_khuyen_nghi/scenario_nq1251.csv`,
`5_khuyen_nghi/phuong_an_gop_tram.csv`, `5_khuyen_nghi/so_sanh_gop_tram_nq1251.csv`.

### Bước 7 · Dự báo 2030 (phút 15–16) – Giai đoạn 5

| | |
|---|---|
| **Thao tác** | Mở `outputs/figures/h5_du_bao_dan_so.png`, rồi `outputs/tables/6_du_bao/forecast_total_2030.csv` |
| **Nói** | "So 4 mô hình bằng backtest, Holt tắt dần (ETS) thắng. **Dự báo** dân năm 2030 là 1.214.516 người, khoảng 80% từ 1.205.428 đến 1.223.605. Nếu giữ 56 trạm, tỷ lệ trong 3 km vẫn 98,69%. Đây là dự báo, không phải số đo." |
| **Người xem thấy** | Đường dự báo kèm dải 80% |
| **Vì sao** | Luôn nói rõ bản chất dự báo và khoảng tin cậy |

Nguồn số: `6_du_bao/forecast_model_choice.csv`, `6_du_bao/forecast_total_2030.csv`, `6_du_bao/access_2030_total.csv`.

### Bước 8 · Tin cậy được không, và triển khai thế nào (phút 16–18) – Giai đoạn 7

| | |
|---|---|
| **Thao tác** | Cuộn Terminal về khối `TÓM TẮT KẾT QUẢ` (hoặc mở ảnh chụp). Tab `doi_soat_spark.csv` (bấm vào cột `ket_qua`). Mở `outputs/tables/7_kiem_chung/so_lieu_chot.csv` |
| **Nói** | "48 phép đối soát, tất cả ĐẠT: bảo toàn số dòng và tổng dân, hai cách tính độc lập (KDTree, Spark SQL so với DataFrame), so với bộ số đã chốt ngày 19/11. Mỗi con số trên slide có file nguồn và mã SHA-256. 7 dòng `CẦN XEM` là cảnh báo đã biết về dữ liệu – ví dụ WorldPop lệch số liệu NQ 1251 khoảng 21% – máy in ra chứ không giấu. Triển khai: chạy lại mỗi năm khi WorldPop phát hành số mới, theo dõi KPI theo năm và sai số dự báo. Nhóm **không** làm dashboard, vì quyết định ra theo năm và ít người dùng; các bảng Gold đã sẵn sàng nếu sau này cần. Hạn chế chính: WorldPop là ước tính mô hình, ngưỡng 3 km là giả định của nhóm, toạ độ trạm chưa kiểm chứng thực địa." |
| **Người xem thấy** | Kết luận `SẴN SÀNG DEMO`; cột `ket_qua` toàn `ĐẠT`; bảng số liệu chốt có cột `file`, `sha256_file` |
| **Vì sao** | Kết thúc bằng mức độ tin cậy, giới hạn và cách đưa vào sử dụng |

### (+2 phút, tuỳ chọn) Đổi tham số ngay trước khán giả

Được: đổi một con số trong `tham_so.toml`, chạy lại (khoảng 1 phút) thì bảng, hình và màn hình tóm tắt đổi theo. Chọn **một** trong hai cách:

| | Cách 1 (nên dùng): Sở muốn 60 trạm | Cách 2: đổi ngưỡng 3 km thành 5 km |
|---|---|---|
| **Thao tác** | Mở `tham_so.toml`, sửa `tong_so_tram = 0` thành `60`, lưu, bấm **Cmd + Shift + B**. Chạy xong, chỉ vào dòng `Đang chọn: tổng số 60 trạm` của màn hình tóm tắt, rồi mở lại hình h7, h9 | Sửa `nguong_chinh_km = 3` thành `5`, lưu, bấm **Cmd + Shift + B**. Chạy xong, chỉ vào dòng `Cấu hình : ĐÃ ĐỔI` và các dòng "trong 5 km", rồi mở lại hình h1, h3, h9 |
| **Máy trả lời** | Thêm 4 điểm (56 → 60 trạm), dân trong 3 km 98,69% → 99,45%; vị trí 4 điểm ở `5_khuyen_nghi/greedy_sites.csv` (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 3) | Với 5 km, 99,78% dân đã ở trong ngưỡng; điểm đề xuất chuyển sang nơi khác (`logs/kiem_chung_tham_so_khao_sat_20261219.log`) |
| **Nói** | "Sở cho chỉ tiêu số trạm, máy trả lời thêm mấy điểm và đặt ở đâu, không phải sửa code. 48 phép đối soát vẫn được so và vẫn đạt." | "Ngưỡng là giả định của nghiên cứu nên không viết cứng trong code. 34 phép so với bộ số cũ được bỏ qua có ghi lý do; 14 phép kiểm tra nội bộ vẫn phải đạt." |
| **Vì sao chọn** | Chỉ h7, h9 đổi; kết luận vẫn `SẴN SÀNG DEMO`; trả lời đúng câu Sở hay hỏi | Nhiều thứ đổi hơn nên dễ thấy hơn (lần thử 3,5 km: 5 hình, 33/58 bảng, đổi cả tên file h3), nhưng mọi số khác trong kịch bản không còn đúng |

**Đổi gì thì cái gì đổi** (đo ngày 20/12/2026: so từng file của các bản chạy thử với cấu hình mặc định, `logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 13):

| Đổi trong `tham_so.toml` | Hình đổi | Không đổi |
|---|---|---|
| `nguong_chinh_km` | h1, h2, h3 (tên file đổi theo km), h7, h9; ngưỡng 1 km có thêm h6 | h4, h5, h8 |
| `so_diem_de_xuat`, `muc_tieu_phu_pct`, `tong_so_tram` | h7, h9 | 6 hình còn lại |
| 5 tham số `gop_tram_…` | không hình nào. Ba điều kiện gộp (A22) chỉ đổi `5_khuyen_nghi/phuong_an_gop_tram.csv`, `so_sanh_gop_tram_nq1251.csv`; `gop_tram_so_cskcb`, `gop_tram_ban_kinh_km` (A15) đổi thêm danh sách ứng viên `ung_vien_gop_tram.csv`, bảng CSKCB và bảng so với NQ 1251. Màn hình tóm tắt đổi các dòng gộp trạm | mọi hình |

**Báo cáo Word không đổi.** Pipeline chỉ ghi `outputs/` (bảng CSV, hình PNG, KML), `data/lake/` và file khảo sát; nó không mở, không sửa file nào trong `docs/`.
Báo cáo Word `docs/BaoCao_MIS5007_TramYTe_DaNang.docx` và các file `.md` do nhóm viết cho cấu hình mặc định 3 km. Vì vậy khi demo
**không** mở báo cáo Word để "xem số đổi", và không nói "báo cáo tự cập nhật"; chỉ cho xem màn hình tóm tắt, bảng CSV và hình.
Muốn đưa cấu hình mới vào báo cáo thì nhóm tự sửa báo cáo và ghi lý do chọn mức đó (A1, A21, A22).

**Xong phần này phải trả lại giá trị cũ (`tong_so_tram = 0` hoặc `nguong_chinh_km = 3`) và chạy lại**, vì mọi con số khác trong kịch bản là của cấu hình mặc định.

### (+3 phút, tuỳ chọn) Cụm HDFS / YARN – chỉ khi đã chuẩn bị trước

| | |
|---|---|
| **Thao tác** | Trình duyệt: http://localhost:9871 → Utilities → Browse the file system → `/mis5007` (bronze, silver, gold). http://localhost:8088 → ứng dụng `mis5007_tram_y_te` `FINISHED` / `SUCCEEDED`. Hoặc mở ảnh chụp |
| **Nói** | "Cùng một code 5 bước chạy được trên HDFS và trên executor YARN của cụm Docker. Chỉ cần đổi hai biến môi trường. Lần chạy gần nhất (20/12/2026, code cuối): HDFS 81 giây, YARN 195 giây, 47/47 đối soát ĐẠT (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 8); trên máy không Docker cùng việc mất khoảng 1 phút. Cụm chỉ có một máy nên không dùng để đo tăng tốc." |
| **Vì sao** | Đáp ứng yêu cầu học phần về HDFS / YARN |

**Không chạy YARN trực tiếp trên sân khấu:** mất 3–5 phút và cần nhiều RAM. Không bật Docker nếu không demo cụm, vì phần demo chính không cần Docker.

---

## 4. Đi theo một ô dữ liệu từ Bronze tới kết quả

Dùng khi người nghe hỏi "dữ liệu đi qua từng bước thế nào". Ví dụ thật: ô `R0256C0338` ở xã Hòa Ninh.

| Bước | File | Giá trị của ô này |
|---|---|---|
| Thu thập (Bronze) | `data/lake/bronze/source_system=worldpop/…/pop_100m_raw.csv` (`row` 256, `col` 338) | 10 dòng, mỗi năm một dòng: 18,40 người (2015) … 19,97 người (2024) |
| Thu thập (tra cứu không gian) | `…/source_system=tra_cuu_khong_gian/…/o_luoi_100m.csv` | thuộc xã `TYT23` (Hòa Ninh), độ cao 26 m |
| Spark 1 · Đọc → 2 · Kiểm tra | schema khai báo, quy tắc chất lượng | đọc đúng kiểu, không vi phạm quy tắc nào → dòng sạch |
| Spark 3 · Biến đổi | `silver/o_luoi_tiep_can_2024` | trạm gần nhất `TYT23` cách 4.166 m (chim bay), 4.925 m theo đường (10,29 phút xe máy); CSKCB gần nhất cách 9.790 m |
| Spark 4 · Tổng hợp | `4_chan_doan/white_zones.csv` | ô nằm trong vùng xám 3–5 km, góp vào việc Hòa Ninh chỉ có 42,19% dân trong 3 km |
| Spark 5 · Ghi | `luoi_100m/tiep_can_luoi_100m.csv`, `luoi_100m/dan_cu_luoi_100m.csv` | đúng các số trên, mở được bằng Excel |

Cách tìm trong VS Code: mở `outputs/tables/luoi_100m/tiep_can_luoi_100m.csv`, Cmd + F gõ `R0256C0338`.

---

## 5. Dùng sản phẩm sau buổi demo

Phần này dành cho người **dùng** kết quả (Sở Y tế, nhóm phân tích), không cần đọc code.

### 5.1 Trả lời câu hỏi của Sở Y tế từ bảng kết quả

Mười câu hỏi hay gặp nhất. Danh sách đầy đủ "câu hỏi nào xem file nào": [HUONG_DAN_CHAY.md mục C.1](HUONG_DAN_CHAY.md#c1-câu-hỏi-nào-xem-file-nào).

| Câu hỏi | Mở file (trong `outputs/tables/`) | Đọc | Câu trả lời hiện tại |
|---|---|---|---|
| Bao nhiêu % dân sống trong 3 km tới trạm? | `3_mo_ta_kpi/kpi_tong_hop_spark.csv` | 3 dòng loại "KPI chính" | 98,69% (chim bay); 96,10% (theo đường); 99,71% trong 15 phút xe máy |
| Xã nào yếu nhất? | `3_mo_ta_kpi/kpi_theo_xa_spark.csv` | sắp tăng dần cột `ty_le_trong_3km_pct` | Hòa Ninh 42,19%; Hòa Bắc 56,52% |
| Ai ở xa, vì sao? | `4_chan_doan/white_zones.csv`, hình h1, h2 | `loai_vung`, `nguyen_nhan` | 2.624 người cách trạm trên 5 km (`kpi_tong_hop_spark.csv`); 91 trong 98 cụm mang cả địa hình và dân cư phân tán |
| Cần thêm bao nhiêu trạm để đạt x% dân? | `5_khuyen_nghi/so_diem_can_them.csv` | `so_diem_can_them` | Cấu hình mặc định 3 km, hiện 98,69%: 5 điểm thì 99,53%, 10 điểm thì 99,82%, 13 điểm thì 99,91%; 41 điểm thì 100% (làm tròn; còn khoảng 1 người ngoài ngưỡng) |
| Trạm nào không thể thiếu? | `5_khuyen_nghi/cham_diem_tram.csv` | `hang`, `dan_chi_tram_nay_phu` | Cấu hình mặc định 3 km: 19/56 trạm là trạm duy nhất trong 3 km của ít nhất một người (17 trạm của từ 144 người trở lên); nhiều nhất là Hòa Khương 11.685 người. Bảng để rà soát, không phải đề nghị đóng trạm nào (A16) |
| Nên đặt thêm trạm ở đâu? | `5_khuyen_nghi/greedy_sites.csv`, `5_khuyen_nghi/greedy_before_after.csv`, hình h9 | `thu_tu`, `xa`; `ty_le_3km` theo `K` | 5 điểm đầu ở Hòa Phong, Hòa Ninh, Hòa Nhơn, Hòa Bắc, Hòa Khương; tỷ lệ 3 km từ 98,69% lên 99,53% |
| Đi khảo sát các điểm đó ở đâu? | `5_khuyen_nghi/diem_khao_sat.csv`, bản đồ `5_khuyen_nghi/diem_khao_sat.kml` | `lat`, `lon`, `google_maps`; `ly_do_thay` | 5 toạ độ ở Hòa Vang kèm link Google Maps; điểm 2 và 4 đã có điểm thay thế vì dốc hoặc cách đường trên 50 m (A19, báo cáo mục 7.1) |
| Trạm nào cần rà soát gộp? | `5_khuyen_nghi/ung_vien_gop_tram.csv` | `trang_thai_nq1251` | 17 ứng viên; 14 đã gộp theo NQ 1251; 3 chưa gộp (Hòa Thuận Tây, Thạch Thang, Khuê Trung). Đây là danh sách **rà soát**, không phải đề nghị đóng (A15, A16) |
| Nếu gộp theo quy tắc thì gộp trạm nào, tỷ lệ còn bao nhiêu, so với NQ 1251? | `5_khuyen_nghi/phuong_an_gop_tram.csv`, `5_khuyen_nghi/so_sanh_gop_tram_nq1251.csv` | `ket_luan`, `ly_do`; `ty_le_trong_3km_pct`, `kc_trung_vi_m` theo `kich_ban` | Cấu hình mặc định: 12/17 nên gộp, cả 12 ở phường NQ 1251 đã gộp; còn 44 trạm vẫn 98,69% trong 3 km, trung vị 728 m (NQ 1251: 47 trạm, 647–699 m). Danh sách **rà soát** (A22) |
| Trạm nào phục vụ quá nhiều / quá ít dân? | `3_mo_ta_kpi/tram_vung_phuc_vu_spark.csv` | `dan_phuc_vu` | Ít nhất Hòa Bắc 3.479 người; nhiều nhất Hòa Khánh Bắc 76.954 người; trung vị 19.488 người |
| Đến 2030 thế nào? | `6_du_bao/forecast_total_2030.csv`, `6_du_bao/access_2030_total.csv` | `dan_2030` kèm khoảng 80% | **Dự báo** 1.214.516 người (80%: 1.205.428 – 1.223.605); giữ 56 trạm thì tỷ lệ 3 km vẫn 98,69% |

**Mở bằng Excel:** mọi file CSV ghi dạng utf-8-sig nên Excel hiện đúng tiếng Việt. Muốn lọc, tô màu, thêm cột thì **Save As** sang thư mục
khác ngoài `outputs/`, để file gốc giữ đúng mã SHA-256 trong sổ `outputs/run_manifest.csv`. Lưới 100 m cho GIS: `luoi_100m/*.csv`.

### 5.2 Cập nhật dữ liệu (vận hành định kỳ)

| Khi nào | Làm gì | Đọc gì sau khi chạy |
|---|---|---|
| Đặt mục tiêu % dân hoặc tổng số trạm | Trong `tham_so.toml`: `muc_tieu_phu_pct = 99.8` **hoặc** `tong_so_tram = 60` → Cmd + Shift + B | Dòng `Đang chọn: …` của màn hình tóm tắt; `5_khuyen_nghi/so_diem_can_them.csv`, `5_khuyen_nghi/greedy_sites.csv` |
| Đổi ngưỡng nghiên cứu | Sửa số trong `tham_so.toml` → Cmd + Shift + B | Dòng `Cấu hình` của màn hình tóm tắt; `7_kiem_chung/tham_so_da_dung.csv` |
| Dời, thêm, bỏ trạm | Trong `data/raw/location-tyt.xlsx`: sửa toạ độ để dời; thêm dòng tên `Trạm mới …` để thêm; ghi `BỎ` vào ô toạ độ để bỏ → Cmd + Shift + B | Dòng `Trạm y tế` của màn hình tóm tắt; `2_chat_luong/qa_stations.csv`; so `3_mo_ta_kpi/kpi_tong_hop_spark.csv` với bản trước |
| Đi khảo sát về | Nhập toạ độ, `Chọn` / `Loại` vào ô vàng của `data/khao_sat/diem_khao_sat.xlsx`, lưu, đóng file → Cmd + Shift + B | `5_khuyen_nghi/do_phu_khao_sat.csv`; hình h7, h9 (sao xanh lá là vị trí thực địa) |
| Danh sách CSKCB thay đổi | Sửa `data/raw/danh-sach-cskcb.xlsx` → Cmd + Shift + B | `2_chat_luong/cskcb_danang.csv`, `5_khuyen_nghi/tyt_cskcb.csv` |
| WorldPop phát hành năm mới | Làm theo [HUONG_DAN_CHAY.md mục A10](HUONG_DAN_CHAY.md#a10-sửa-đầu-vào-đổi-tham-số-rồi-chạy-lại) (đổi `YEARS` / `BASE_YEAR`, tải thêm bằng `1a`) | `3_mo_ta_kpi/kpi_theo_nam_spark.csv` |

Từng bước nhập cho bốn việc đầu: [HUONG_DAN_CHAY.md mục A10](HUONG_DAN_CHAY.md#a10-sửa-đầu-vào-đổi-tham-số-rồi-chạy-lại).
Trước khi sửa, chép file cũ ra chỗ khác để so sánh và quay lại khi cần. Mỗi lần chạy, Bronze thêm một thư mục ngày nạp mới
(chỉ thêm, không sửa), nên vẫn tra lại được dữ liệu cũ.

**Màn hình tóm tắt sau khi đổi:**
- **Đổi mục tiêu % dân, tổng số trạm, số điểm, điều kiện gộp trạm:** KPI hiện trạng không đổi nên cả 48 phép đối soát vẫn chạy, nếu các tham số còn lại giữ như bộ chốt (ví dụ ngưỡng 3 km). Ngưỡng đã khác 3 km thì chỉ còn 14 phép.
- **Đổi ngưỡng, file trạm hoặc file CSKCB:** 34 trong 48 phép đối soát là phép so với bộ số đã chốt ngày 19/11/2026 (`tests/tham_chieu_19_11_2026/`).
  Các phép này ghi `BỎ QUA` kèm lý do, vì số mới khác bộ cũ là đương nhiên. Kết luận vẫn có thể là `SẴN SÀNG DEMO`.
- **Đổi dữ liệu tải về** (năm WorldPop mới, mạng đường): 34 phép đó vẫn được so, sẽ `LỆCH`, và kết luận là `CHƯA SẴN SÀNG`. Đây là **thay đổi thật
  do dữ liệu**, không phải lỗi code; đọc cột `spark` và `pandas_hoac_nguon` trong `7_kiem_chung/doi_soat_spark.csv` để biết số nào đổi, đổi bao nhiêu.
- **14 phép còn lại luôn phải `ĐẠT`:** bảo toàn số dòng và tổng dân, `_SUCCESS`, và các cách tính độc lập (KDTree, Spark SQL, pyproj,
  đường đi ≥ chim bay). Phép nào trong nhóm này `LỆCH` thì đó mới là lỗi.
- Chốt bộ tham chiếu mới là quyết định của nhóm, chưa có quy trình (báo cáo mục 5.4, khuyến nghị 3; câu hỏi còn mở số 4 ở cuối báo cáo).

### 5.3 Đổi tham số: cái nào an toàn

| Tham số | Ở đâu | Đổi được không |
|---|---|---|
| Ngưỡng khoảng cách và thời gian, số điểm đề xuất, mục tiêu % dân, tổng số trạm mong muốn, số điểm khảo sát, điều kiện nơi khảo sát, quy tắc và điều kiện gộp trạm | `tham_so.toml`, phần 1 | Được: tên cột, nhãn, hình, điểm đề xuất và phương án gộp đổi theo. Ngưỡng mới là giả định mới, phải ghi lý do vào báo cáo (A1, A18, A19, A21, A22). Riêng `gop_tram_so_cskcb`, `gop_tram_ban_kinh_km` (A15): đổi để "khớp NQ 1251 hơn" làm p-value càng lạc quan |
| Số trạm và vị trí trạm | `data/raw/location-tyt.xlsx` | Được: thêm, bỏ, dời (A20) |
| Giả định khác: tốc độ đi lại, xã miền núi, địa hình khó, dân thưa, mức lệch tổng dân | `tham_so.toml`, phần 2 | Được, để thử độ nhạy |
| Năm phân tích, tốc độ của từng loại đường, hộp bao | `scripts/chung/common.py` | Cẩn thận: gắn với dữ liệu đã tải; đổi năm hoặc hộp bao phải tải thêm dữ liệu |

---

## 6. Đọc code cho người mới

Code được viết lại ngày 14/12/2026 để người mới đọc được (báo cáo mục 5.4): mỗi file chia thành hàm nhỏ, mỗi dòng có chú thích tiếng Việt,
và **mỗi file có một hàm mục lục ở cuối file**:

| File | Hàm mục lục |
|---|---|
| `2_spark_5_buoc/b1_doc.py` … `b5_ghi.py`, `b4_khuyen_nghi.py`, `b4_du_bao.py` | `chay(...)` |
| `2_spark_5_buoc/chay_spark.py`, `1_thu_thap/1b_…`, `1_thu_thap/1c_…`, `3_bao_cao/diem_khao_sat.py`, `3_bao_cao/bao_cao.py`, `3_bao_cao/tom_tat_ket_qua.py` | `main()` |

Ví dụ: mục lục của phần dự báo, cuối file `scripts/2_spark_5_buoc/b4_du_bao.py` (chép nguyên văn).

```python
def chay(nc, d3, g):  # chạy phần 4.4; d3 = kết quả Bước 3 (Silver), g = mọi ô có dân kèm khoảng cách (pandas, từ 4.3)
    goc, ds = chuoi_ha_cap(nc, d3)  # 1. dân hạ cấp từng ô x năm (A4)
    cs = chuoi_theo_xa(nc, d3, ds)  # chuỗi theo xã 2015–2024
    kiem_dinh_ha_cap(nc, cs)  # kiểm định A4
    o30 = so_chieu_worldpop(nc, ds)  # số chiếu WorldPop 2025–2030
    chuoi = nc.tao_df(cs[["ma_tram", "year", "pop_ds", "pop60_ds"]])  # chuỗi học lên Spark
    chon_d, bien_do = backtest(nc, chuoi)  # 2. backtest, chọn mô hình
    fc, tt = du_bao_2030(nc, chuoi, chon_d, bien_do, o30, d3["xa"])  # 3. dự báo 2030 theo xã
    tiep_can_2030(nc, g, o30, fc, tt)  # 4. tiếp cận 2030 (giữ 56 trạm)
    return dict(goc=goc)  # trả cho Bước 5 (xuất bảng lưới phục vụ)
```

Đọc 9 dòng này là biết phần dự báo làm gì, theo thứ tự nào. Muốn biết `backtest` làm gì thì mới mở hàm đó.

**Cách đọc trong VS Code:**
1. Mở file, bấm Cmd + ↓ để về cuối file, đọc hàm mục lục.
2. Cmd + click vào tên một hàm (hoặc đặt con trỏ vào tên rồi bấm F12) để nhảy tới hàm đó. Ctrl + `-` để quay lại chỗ cũ.
3. Mở mục **OUTLINE** ở cuối cột Explorer: danh sách mọi hàm trong file, bấm vào tên để nhảy tới.
4. Di chuột lên tên hàm để xem chú thích của hàm.

Thứ tự đọc cả dự án: [HUONG_DAN_CHAY.md mục A9](HUONG_DAN_CHAY.md#a9-chạy-từng-phần-debug-đọc-code). Bắt đầu từ `scripts/chung/common.py`:
file này đọc tham số bạn nhập trong `tham_so.toml` (bảng `THAM_SO`; 3 km thành `MAIN_KM`, đổi ra mét là `MAIN_M`) và giữ các hằng số khác (năm, hộp bao `BBOX`,
tên 3 nhóm địa bàn `NHOM_*`); các file khác chỉ dùng lại.

**Khi hội đồng hỏi "code có dễ bảo trì không":**

> "Mỗi file có mục lục ở cuối; hàm dài nhất 54 dòng, trước khi tối ưu là 260 dòng. Hàm lồng trong hàm giảm từ 27 xuống 3. Công cụ kiểm tra
> ruff không còn báo lỗi nào. Mỗi đợt sửa code đều chạy lại và so từng file: lần soát gần nhất (20/12/2026) có 61/68 file kết quả giống từng byte,
> gồm 8 hình và mọi bảng phân tích; 7 file còn lại chỉ khác ngày nạp, giờ ghi và thời gian chạy."

Nguồn: `logs/kiem_chung_toi_uu_code_20261214.log`, đo bằng module `ast` của Python trên mã nguồn trước (commit `36db677`) và sau. Số 54 dòng đo lại ngày
19/12/2026 (`logs/kiem_chung_muc_tieu_gop_tram_20261220.log`); cũng từ ngày đó Spark chạy 443 job, vì Bước 2 kiểm thêm trạm thêm và trạm bỏ.

---

## 7. Khi gặp sự cố

- Pipeline chạy hoàn toàn trên máy, mất mạng không ảnh hưởng.
- Nếu Terminal báo lỗi giữa chừng:
  - Nói "kết quả trong `outputs/tables/` là của lần chạy trước".
  - Mở log mới nhất `logs/spark_5_buoc_*.log` và ảnh chụp đã chuẩn bị.
  - Demo tiếp từ Bước 4.
- Máy chạy chậm hơn thường lệ (macOS đang chạy tác vụ nền): vẫn để chạy, trong lúc chờ thì nói trước nội dung Bước 4.
- Màn hình tóm tắt báo `CHƯA SẴN SÀNG`. VS Code ghi thêm "terminated with exit code: 1"; đó là chủ ý, để không ai bỏ sót.
  Đọc danh sách việc in ngay dưới kết luận:

| Dòng in ra | Nghĩa là | Làm gì |
|---|---|---|
| `THIẾU FILE …` | Chưa chạy đủ pipeline, hoặc chạy hỏng giữa chừng | Bấm Cmd + Shift + B |
| `Đã đổi nhưng CHƯA chạy lại toàn bộ (Cmd+Shift+B): …` | Đã sửa ngưỡng hoặc file Excel; bảng đang có là của cấu hình cũ | Bấm Cmd + Shift + B |
| `location-tyt.xlsx dòng … không dùng được: …` | Một dòng trạm nhập sai nên không được tính | Sửa dòng đó theo lý do in ra, rồi Cmd + Shift + B |
| `Ô khảo sát nhập sai, điểm …` | Một ô vàng trong file khảo sát không đọc được | Sửa ô đó theo lý do in ra, rồi Cmd + Shift + B |
| `Đã sửa file khảo sát nhưng CHƯA tính lại (Cmd+Shift+B)` | File khảo sát mới hơn kết quả | Bấm Cmd + Shift + B |
| `Đối soát LỆCH: So voi 19/11/2026 – …` | Dữ liệu tải về (WorldPop, mạng đường) đã đổi: số mới khác bộ số đã chốt | Bình thường khi cố ý tải dữ liệu mới (mục 5.2). Không đổi gì mà vẫn lệch thì dùng kết quả lần trước và ảnh chụp |
| `Đối soát LỆCH: …` (phép khác) | Lỗi tính toán thật | Không dùng số; mở `7_kiem_chung/doi_soat_spark.csv` xem phép nào |
| `Sổ kết quả CẦN XEM …` | Một file kết quả bị sửa sau khi ghi (ví dụ lưu đè từ Excel) | Bấm Cmd + Shift + B để ghi lại |
| `Đối chiếu NQ 1251 không KHỚP` | Danh sách xã gộp trong code khác file tham chiếu | Mở log Spark mới nhất, tìm dòng `LECH` |

---

## 8. Câu hỏi thường gặp

| Câu hỏi | Trả lời ngắn | Bằng chứng |
|---|---|---|
| Vì sao chia 7 giai đoạn và 5 bước? | 7 giai đoạn là vòng đời phân tích (từ vấn đề tới triển khai); 5 bước là cách pipeline Spark xử lý dữ liệu: Đọc → Kiểm tra & làm sạch → Biến đổi → Tổng hợp → Ghi | `docs/BAO_CAO_7_GIAI_DOAN.md`, `scripts/2_spark_5_buoc/` |
| Dữ liệu nhiều nguồn được tích hợp thế nào? | Mỗi loại nguồn một bộ chuyển đổi, đổ về cùng hợp đồng Bronze (nguồn / ngày nạp, SHA-256, không sửa giá trị); Spark đọc bằng schema khai báo | Báo cáo mục 2.3, `1_du_lieu_nguon/spark_bang_da_doc.csv` |
| Có đọc Database, dữ liệu luồng (Event) không? | Không, vì bài toán không có nguồn đó và không được tạo dữ liệu giả. Nếu có: JDBC chụp vào Bronze, Structured Streaming ghi nối tiếp vào Bronze | Báo cáo mục 2.3 |
| Vì sao không làm dashboard? | Quyết định ra theo năm, ít người dùng, dữ liệu đổi mỗi năm một lần; báo cáo + bản đồ + bảng là đủ. Bảng Gold sẵn sàng cho công cụ BI khi cần | Báo cáo mục 6.3 |
| Vì sao có cả `quarantine` và `excluded`? | NoData của WorldPop và pixel ngoài 56 xã không phải lỗi; trộn vào quarantine sẽ thành "3 triệu dòng lỗi" – sai sự thật | `2_chat_luong/spark_quarantine_tong_hop.csv` |
| Thiết kế nói lệch ±3% thì cách ly, sao không làm? | Chỉ 2/17 bản ghi mỗi năm đạt; WorldPop là ước tính mô hình nên lệch là cảnh báo, không phải lỗi; báo cáo song song ngưỡng ±20% (A11) | `2_chat_luong/qa_official_population.csv` |
| Broadcast Hash Join ở đâu? | Phép "trạm gần nhất" không có khoá bằng nhau nên Spark dùng `BroadcastNestedLoopJoin` – vẫn broadcast bảng nhỏ, không shuffle bảng lớn. Hash join có ở phép nối theo `ma_tram` | `logs/plan_khoang_cach_2024.txt`, `logs/plan_pruning_2024.txt` |
| Vì sao Dijkstra không chạy trong Spark? | Spark không có sẵn thuật toán đường đi ngắn nhất; đồ thị 236.981 nút đủ nhỏ cho scipy trên driver; kết quả nối lại vào Spark | `b3_bien_doi.py` (`DoThi`), `1_du_lieu_nguon/spark_bang_da_doc.csv` |
| Vì sao không dùng `percentile_approx`? | Nó tính theo **ô**, không theo **người**; câu hỏi là "50% dân sống trong bao xa" nên phải có trọng số dân | `b4_tong_hop.py` (`phan_vi`) |
| Vì sao UTM 49N? | 56 xã nằm từ 107,82°Đ tới 108,34°Đ, phần lớn thuộc múi 49 | `7_kiem_chung/pham_vi_da_nang_cu.csv` |
| Tối ưu được gì? | Đợt 27/11/2026: `excluded_records` chỉ lưu khoá tham chiếu (dữ liệu giảm 72%), số lần quét cửa sổ giảm từ 25 xuống 15; tổng thời gian không đổi đáng kể. Đợt 14/12/2026: code đơn giản cho người mới (mục 6) và màn hình tóm tắt tự kiểm tra; kết quả giống từng byte, số job Spark không đổi. Đợt 20/12/2026: bỏ dòng thừa, đọc/ghi file tự đóng; kết quả giống từng byte | Báo cáo mục 5.3, 5.4, 5.6; `logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 13; `7_kiem_chung/thoi_gian_5_buoc.csv`; `logs/kiem_chung_toi_uu_code_20261214.log` |
| Làm sao biết kết quả đúng trước khi trình bày? | Sau mỗi lần chạy, `tom_tat_ket_qua.py` đọc lại cấu hình, danh sách trạm, đối soát, kiểm tra chất lượng, sổ SHA-256, dòng NQ 1251 và phần khảo sát đã nhập, rồi kết luận `SẴN SÀNG DEMO` hoặc `CHƯA SẴN SÀNG` kèm việc cần xem | Mục 1 của tài liệu này, `scripts/3_bao_cao/tom_tat_ket_qua.py` |
| Chạy qua Docker khác gì không Docker? | Cùng code, cùng kết quả. Không Docker: Spark chạy trên máy, hồ dữ liệu ở `data/lake/`, khoảng 1 phút, dùng cho demo chính. Có Docker: Bronze / Silver / Gold nằm trên HDFS, việc tính có thể giao cho executor trên YARN; chậm hơn (HDFS 81 giây, YARN 195 giây) vì cụm chỉ có một máy. KPI, khuyến nghị, gộp trạm trùng nhau; dự báo 2030 (ETS) lệch tối đa 289 người do sai số số thực | `logs/kiem_chung_muc_tieu_gop_tram_20261220.log` mục 8; `docs/HUONG_DAN_CHAY.md` Phần A, Phần B |
| Đổi tham số thì báo cáo Word có đổi không? | Không. Pipeline chỉ ghi bảng, hình, KML, hồ dữ liệu và file khảo sát; báo cáo Word và các file `.md` viết cho cấu hình 3 km. Số mới đọc ở màn hình tóm tắt và bảng CSV | Mục 3, phần "Đổi tham số ngay trước khán giả" |
| Chạy trên YARN có nhanh hơn không? | Không: cụm chỉ có một máy, NodeManager chạy qua giả lập. Mục đích là chứng minh cùng code chạy phân tán được | `docs/KIEN_TRUC.md` mục 8 |
| Executor bị giết giữa chừng thì sao? | Lần chạy YARN đầu tiên, 2 executor bị giết vì máy ảo Docker hết RAM; Spark tự chạy lại, kết quả vẫn ĐẠT. Sau đó giảm bộ nhớ executor xuống 1 GB | `docs/KIEN_TRUC.md` mục 8 |
| Dự báo tin được không? | Backtest chỉ đo khả năng tái tạo chuỗi WorldPop, không đo sai số với dân số thật; luôn kèm khoảng 80% | `6_du_bao/forecast_backtest.csv`, `6_du_bao/forecast_model_choice.csv` |
| Điểm đề xuất đã xét địa hình, đất đai chưa? | Mô hình chỉ tối ưu độ phủ. Bước điểm khảo sát loại ô dốc trên 8°, cao trên 150 m hoặc cách nút đường trên 50 m, nên 2 trong 5 điểm khảo sát được thay; tỷ lệ dân trong 3 km vẫn là 99,53%. Quỹ đất, quy hoạch, ngập lụt chưa có dữ liệu, phải khảo sát | `5_khuyen_nghi/diem_khao_sat.csv`, báo cáo mục 7.1 |
| Ngưỡng 3 km lấy từ đâu? | Giả định của nhóm (A1), không phải quy định; luôn kèm 2 km, 5 km, đường đi, 15 phút | `3_mo_ta_kpi/kpi_tong_hop_spark.csv` |
| Đổi sang 5 km thì sao? | Sửa một số trong `tham_so.toml` rồi chạy lại: bảng, nhãn, hình và điểm đề xuất đổi theo. Với 5 km thì 99,78% dân đã ở trong ngưỡng | `tham_so.toml`, `logs/kiem_chung_tham_so_khao_sat_20261219.log` |
| Sở muốn 99,8% dân, hoặc muốn 60 trạm, thì cần làm gì? | Ghi con số đó vào `tham_so.toml`, máy trả lời cần thêm mấy điểm và đặt ở đâu. Số điểm theo thuật toán tham lam, gần tối ưu (A10, A21) | `5_khuyen_nghi/so_diem_can_them.csv`, `5_khuyen_nghi/greedy_sites.csv` |
| Có thử được với nhiều hoặc ít trạm hơn 56 không? | Được: thêm dòng `Trạm mới …` hoặc ghi `BỎ` trong file toạ độ. Mọi trạm được coi có năng lực như nhau (A20) | `data/raw/location-tyt.xlsx`, dòng `Trạm y tế` của màn hình tóm tắt |
| Khảo sát thực địa xong thì cập nhật thế nào? | Nhập toạ độ vào ô vàng của file khảo sát rồi chạy lại; hình và bảng độ phủ dùng vị trí thực địa. KPI hiện trạng chỉ đổi khi trạm thật được thêm vào file trạm | `data/khao_sat/diem_khao_sat.xlsx`, `5_khuyen_nghi/do_phu_khao_sat.csv` |
| Vì sao 17 trạm rà soát mà không đề nghị đóng? | Ngưỡng chọn sau khi biết NQ 1251 (lạc quan, A15); CSKCB không thay được chức năng dự phòng theo địa bàn của TYT (A16). Phương án gộp theo quy tắc (12 trạm) cũng chỉ xét khoảng cách và số dân, chưa xét năng lực trạm (A22) | `5_khuyen_nghi/ung_vien_gop_tram.csv`, `5_khuyen_nghi/phuong_an_gop_tram.csv` |
| Làm sao biết kết quả đúng? | 48 phép đối soát; mỗi con số có file nguồn và SHA-256 | `7_kiem_chung/doi_soat_spark.csv`, `7_kiem_chung/so_lieu_chot.csv` |

---

## 9. Gắn với chuẩn đầu ra học phần

| Chuẩn đầu ra | Bằng chứng để show |
|---|---|
| CLO2 – kiến trúc lưu trữ có quản trị | Cây `data/lake/` (`source_system` / `ingestion_date`, `year` / `ma_quan`); `1_du_lieu_nguon/bronze_danh_muc.csv`; `data/manifest_raw.csv`; `outputs/run_manifest.csv` |
| CLO3 – pipeline Spark có kiểm soát chất lượng / quarantine | `scripts/2_spark_5_buoc/` (5 bước), `2_chat_luong/spark_quarantine_tong_hop.csv`, `7_kiem_chung/doi_soat_spark.csv`, `7_kiem_chung/thoi_gian_5_buoc.csv`, kế hoạch thực thi trong `logs/`, màn hình tóm tắt tự kiểm tra; chạy được trên HDFS và YARN |
| CLO4 – giá trị hỗ trợ quyết định | `3_mo_ta_kpi/kpi_tong_hop_spark.csv`, hình h1, h3, h9, `5_khuyen_nghi/ung_vien_gop_tram.csv`, `5_khuyen_nghi/so_sanh_gop_tram_nq1251.csv`, `5_khuyen_nghi/greedy_before_after.csv`, `7_kiem_chung/so_lieu_chot.csv` |

---

## 10. Những câu không nên nói

| Không nói | Nói đúng |
|---|---|
| "Cách ly 3 triệu dòng lỗi" | "9 dòng lỗi thật; 3.030.871 dòng ngoài phạm vi (NoData, ngoài 56 xã) – không phải lỗi" |
| "Dân số Đà Nẵng năm 2024 là 1.177.774 người" | "Ước tính mô hình WorldPop cho 56 xã/phường cũ là 1.177.774 người" |
| "Năm 2030 có 1.214.516 người" | "Dự báo 2030 là 1.214.516 người, khoảng 80%: 1.205.428–1.223.605" |
| "Spark nhanh hơn 10–15 lần, tiết kiệm 70% I/O" | "Parquet quét ít hơn 38,79 lần so với CSV phẳng trên cùng truy vấn" |
| "Tối ưu làm pipeline nhanh hơn x%" | "Tối ưu giảm 72% dung lượng vùng excluded; tổng thời gian không đổi đáng kể" |
| "Viết lại code nên chạy nhanh hơn" | "Viết lại code để người mới đọc được; với cấu hình mặc định kết quả giống từng byte, thời gian chạy không đổi đáng kể" |
| "Đổi tham số là báo cáo tự cập nhật" | "Đổi tham số thì bảng, hình và màn hình tóm tắt tính lại; báo cáo Word viết cho cấu hình 3 km, không tự đổi" |
| "Màn hình tóm tắt chứng minh số liệu đúng" | "Màn hình tóm tắt cho thấy lần chạy khớp các phép đối soát và bộ số đã chốt; WorldPop vẫn là ước tính mô hình" |
| "Đề nghị đóng 3 trạm" | "3 trạm vào danh sách rà soát; quyết định cần xét chức năng dự phòng theo địa bàn" |
| "Theo quy định, trạm phải cách dân dưới 3 km" | "Ngưỡng 3 km là giả định của nhóm" |
| "Chạy phân tán trên cụm nhiều máy" | "Đã chạy executor trên YARN của cụm Docker một máy, 47/47 đối soát ĐẠT; không dùng để đo tăng tốc" |

Ghi giấy phép trên slide nguồn dữ liệu: WorldPop CC BY 4.0; "© OpenStreetMap contributors" (ODbL 1.0); GADM chỉ dùng học thuật; AWS Terrain Tiles.
