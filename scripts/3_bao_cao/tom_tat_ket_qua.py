# -*- coding: utf-8 -*-
"""TÓM TẮT KẾT QUẢ – một màn hình để KIỂM TRA TRƯỚC KHI DEMO / TRƯỚC KHI DÙNG SỐ (chạy sau bao_cao.py).

Chỉ ĐỌC các bảng đã có trong outputs/tables/ và log Spark mới nhất: không tính số mới, không ghi bảng CSV nào
(chỉ ghi nhật ký logs/tom_tat_ket_qua_<giờ>.log như mọi bước khác).
In ra 4 phần:
  1. Kiểm tra: đối soát, kiểm tra chất lượng (QA), sổ kết quả (SHA-256), đối chiếu NQ 1251.
  2. Con số chính, MỖI SỐ KÈM TÊN FILE NGUỒN (quy tắc "không bịa số").
  3. Thời gian và số job của 5 bước Spark.
  4. Kết luận: SẴN SÀNG DEMO hoặc CHƯA SẴN SÀNG (kèm danh sách việc cần xem).
Mã thoát khác 0 (chay_toan_bo.sh báo lỗi) khi: có phép đối soát LỆCH, có file kết quả CẦN XEM trong sổ, không thấy
dòng NQ 1251 KHOP trong log, hoặc thiếu bảng cần đọc. Dòng QA "CẦN XEM" chỉ là CẢNH BÁO đã biết (ví dụ WorldPop lệch số
liệu NQ 1251 quá ±3% – #Truthmode: cảnh báo, không phải lỗi) nên được in ra nhưng không làm hỏng kết luận.
Chạy:  .venv/bin/python scripts/3_bao_cao/tom_tat_ket_qua.py   (chay_toan_bo.sh tự chạy ở cuối; VS Code: task "4 – Tóm tắt kết quả")
"""
import logging  # đổi cách in ra màn hình
import sys  # mã thoát, danh sách thư mục Python tìm module
from pathlib import Path  # làm việc với đường dẫn

import pandas as pd  # bảng dữ liệu

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chung"))  # thêm scripts/chung/ để import được common.py
from common import bang, LOGS, ROOT, TAB, FORECAST_YEAR, get_logger  # tham số và hàm dùng chung

S = "tom_tat_ket_qua"  # tên bước (tên file log)
log = get_logger(S)  # in ra màn hình VÀ ghi logs/tom_tat_ket_qua_<giờ>.log
for h in log.handlers:  # hai nơi nhận log: màn hình và file
    if type(h) is logging.StreamHandler:  # chỉ handler màn hình (handler file vẫn ghi kèm giờ)
        h.setFormatter(logging.Formatter("%(message)s"))  # màn hình in gọn, không kèm giờ
FY = FORECAST_YEAR  # năm dự báo


# ======================= CÁC HÀM NHỎ =======================
def doc(ten):  # đọc một bảng CSV trong outputs/tables (chỉ cần tên file, hàm bang() tìm đúng thư mục nội dung)
    return pd.read_csv(bang(ten), encoding="utf-8-sig")  # đọc (mã utf-8-sig để Excel đọc được tiếng Việt)


def nguon(ten):  # đường dẫn ngắn của file nguồn để in kèm con số, ví dụ 3_mo_ta_kpi/kpi_tong_hop_spark.csv
    return str(bang(ten).relative_to(TAB))  # bỏ phần outputs/tables/ ở đầu


def so_vn(v):  # định dạng số kiểu Việt Nam, giữ số chữ số thập phân vốn có: 1177774.0 -> 1.177.774 ; 98.69 -> 98,69
    nd = len(f"{float(v):.6f}".rstrip("0").split(".")[1])  # số chữ số thập phân thật sự có (tối đa 6)
    return f"{float(v):,.{nd}f}".replace(",", "_").replace(".", ",").replace("_", ".")  # đổi dấu phẩy / dấu chấm


# ======================= 1. KIỂM TRA (trả về danh sách vấn đề) =======================
def kiem_doi_soat():  # đối soát Spark với bộ số chốt 19/11/2026, bảo toàn số dòng và tổng dân
    ds = doc("doi_soat_spark.csv")  # bảng đối soát
    n_dat = int((ds.ket_qua == "ĐẠT").sum())  # số phép đạt
    log.info("  Đối soát             : %d/%d phép ĐẠT  (%s)", n_dat, len(ds), nguon("doi_soat_spark.csv"))  # in
    van_de = []  # vấn đề tìm được
    for r in ds[ds.ket_qua != "ĐẠT"].itertuples():  # từng phép không đạt
        log.info("      LỆCH: %s | mới = %s | đối chiếu = %s", r.phep_doi_soat, r.spark, r.pandas_hoac_nguon)  # in
        van_de.append(f"Đối soát LỆCH: {r.phep_doi_soat}")  # ghi nhận
    return van_de  # trả danh sách


def kiem_qa():  # kiểm tra chất lượng dữ liệu: dòng CẦN XEM là cảnh báo đã biết, KHÔNG làm hỏng kết luận
    qa = doc("qa_summary.csv")  # bảng QA
    can_xem = qa[qa.dat != "ĐẠT"]  # các dòng cần xem
    log.info("  Kiểm tra chất lượng  : %d kiểm tra, %d ĐẠT, %d CẦN XEM (cảnh báo, không phải lỗi)  (%s)",  # in
             len(qa), len(qa) - len(can_xem), len(can_xem), nguon("qa_summary.csv"))  # (tiếp)
    for r in can_xem.itertuples():  # từng cảnh báo
        log.info("      CẦN XEM [%s] %s: %s", r.nhom, r.kiem_tra, r.ket_qua)  # in
    return []  # không có vấn đề làm hỏng kết luận


def kiem_so_ket_qua():  # sổ run_manifest: mọi bảng / hình còn đúng mã SHA-256 lúc ghi (do bao_cao.py kiểm)
    kt = doc("kiem_tra_run_manifest.csv")  # bảng kiểm tra sổ
    loi = kt[kt.trang_thai != "ĐẠT"]  # file không đạt
    log.info("  Sổ kết quả (SHA-256) : %d file, %d ĐẠT  (%s)", len(kt), len(kt) - len(loi), nguon("kiem_tra_run_manifest.csv"))  # in
    van_de = []  # vấn đề tìm được
    for r in loi.itertuples():  # từng file không đạt
        log.info("      %s: %s", r.trang_thai, r.file)  # in
        van_de.append(f"Sổ kết quả {r.trang_thai}: {r.file}")  # ghi nhận
    return van_de  # trả danh sách


def kiem_nq1251():  # đối chiếu danh sách xã gộp theo NQ 1251 trong code với file tham chiếu (đọc log Spark mới nhất)
    cac_log = sorted(LOGS.glob("spark_5_buoc_*.log"))  # tên log có giờ chạy nên sắp theo tên = sắp theo thời gian
    if not cac_log:  # chưa chạy Spark lần nào
        log.info("  Đối chiếu NQ 1251    : chưa có log Spark (logs/spark_5_buoc_*.log)")  # in
        return ["Chưa có log Spark"]  # vấn đề
    moi_nhat = cac_log[-1]  # log mới nhất
    dong = [d for d in moi_nhat.read_text(encoding="utf-8").splitlines() if "Doi chieu NQ 1251" in d and "KHOP" in d]  # dòng khớp
    noi_dung = dong[-1].split("Doi chieu NQ 1251: ", 1)[-1] if dong else "KHÔNG thấy dòng 'Doi chieu NQ 1251 ... KHOP'"  # phần sau dấu ":"
    log.info("  Đối chiếu NQ 1251    : %s  (%s)", noi_dung, moi_nhat.relative_to(ROOT))  # in
    return [] if dong else ["Đối chiếu NQ 1251 không KHỚP (xem dòng LECH trong log Spark)"]  # vấn đề nếu không khớp


# ======================= 2. CON SỐ CHÍNH (mỗi số kèm file nguồn) =======================
def so_lieu_chinh():  # các con số hay dùng khi trình bày
    k = doc("kpi_tong_hop_spark.csv")  # bảng KPI tổng hợp
    for r in k[k.loai.str.startswith(("nền", "KPI chính"))].itertuples():  # dòng nền và 3 KPI chính
        log.info("  %-58s %12s %s", r.chi_so, so_vn(r.gia_tri), r.don_vi)  # in
    log.info("      (nguồn: %s)", nguon("kpi_tong_hop_spark.csv"))  # file nguồn
    g = doc("greedy_before_after.csv").set_index("K")  # trước / sau khi thêm điểm đề xuất
    log.info("  %-58s %12s %%", "Tỷ lệ dân trong 3 km nếu thêm 5 điểm đề xuất", so_vn(g.loc[5, "ty_le_3km"]))  # in
    log.info("      (nguồn: %s, dòng K = 5; K = 0 là hiện trạng)", nguon("greedy_before_after.csv"))  # file nguồn
    f30 = doc("forecast_total_2030.csv").set_index("chi_so").gia_tri  # tổng dự báo
    log.info("  %-58s %12s người (khoảng 80%%: %s – %s)", f"Tổng dân 56 xã năm {FY} – DỰ BÁO, không phải số đo",  # in
             so_vn(f30["dan_2030"]), so_vn(f30["dan_2030_lo80"]), so_vn(f30["dan_2030_hi80"]))  # (tiếp)
    log.info("      (nguồn: %s)", nguon("forecast_total_2030.csv"))  # file nguồn
    a30 = doc("access_2030_total.csv").iloc[0]  # tiếp cận 2030
    log.info("  %-58s %12s %%", f"Tỷ lệ dân trong 3 km năm {FY} – DỰ BÁO, giữ 56 trạm", so_vn(a30.ty_le_3km_2030))  # in
    log.info("      (nguồn: %s)", nguon("access_2030_total.csv"))  # file nguồn
    p = doc("so_sanh_parquet_csv.csv").set_index("phuong_an")  # đo Parquet so với CSV
    log.info("  %-58s %12s lần", "Byte phải quét: CSV phẳng (P2) so với Parquet phân vùng (P1)",  # in
             so_vn(p.loc["P2", "byte_quet_gap_bao_nhieu_lan_P1"]))  # (tiếp)
    log.info("      (nguồn: %s, cột byte_quet_gap_bao_nhieu_lan_P1)", nguon("so_sanh_parquet_csv.csv"))  # file nguồn
    return []  # không có vấn đề làm hỏng kết luận


# ======================= 3. THỜI GIAN 5 BƯỚC SPARK =======================
def thoi_gian_spark():  # thời gian và số job Spark của từng bước (lần chạy mới nhất)
    tg = doc("thoi_gian_5_buoc.csv")  # bảng thời gian
    for r in tg.itertuples():  # từng bước
        log.info("  Bước %d  %-22s %6.1f giây  %4d job Spark", r.buoc, r.ten_buoc, r.thoi_gian_giay, r.so_job_spark)  # in
    log.info("  Tổng 5 bước: %.1f giây, %d job Spark  (nguồn: %s)", tg.thoi_gian_giay.sum(), tg.so_job_spark.sum(),  # in
             nguon("thoi_gian_5_buoc.csv"))  # (tiếp)
    return []  # không có vấn đề làm hỏng kết luận


def chay_phan(ham):  # chạy một phần; thiếu bảng thì ghi nhận vấn đề thay vì dừng cả chương trình
    try:  # thử chạy
        return ham()  # danh sách vấn đề của phần đó
    except FileNotFoundError as e:  # chưa có bảng (chưa chạy pipeline, hoặc chạy dở)
        log.info("      THIẾU FILE: %s – chưa có số", e.filename)  # in
        return [f"Thiếu file {e.filename}"]  # vấn đề


# ======================= MỤC LỤC =======================
def main():  # in 4 phần, trả mã thoát 0 (sẵn sàng) hoặc 1 (chưa sẵn sàng)
    log.info("=" * 100)  # đường kẻ
    log.info("TÓM TẮT KẾT QUẢ – kiểm tra trước khi demo (chỉ đọc bảng trong outputs/tables/, không tính số mới)")  # tiêu đề
    log.info("=" * 100)  # đường kẻ
    van_de = []  # mọi vấn đề làm hỏng kết luận
    log.info("1. KIỂM TRA")  # tiêu đề phần 1
    for ham in (kiem_doi_soat, kiem_qa, kiem_so_ket_qua, kiem_nq1251):  # 4 phép kiểm tra
        van_de += chay_phan(ham)  # chạy và gom vấn đề
    log.info("2. CON SỐ CHÍNH (năm hiện trạng là ước tính WorldPop; sau 2024 là dự báo)")  # tiêu đề phần 2
    van_de += chay_phan(so_lieu_chinh)  # con số chính
    log.info("3. THỜI GIAN 5 BƯỚC SPARK (lần chạy mới nhất)")  # tiêu đề phần 3
    van_de += chay_phan(thoi_gian_spark)  # thời gian
    log.info("=" * 100)  # đường kẻ
    if van_de:  # có vấn đề
        log.info("4. KẾT LUẬN: CHƯA SẴN SÀNG – xem %d việc dưới đây trước khi dùng số:", len(van_de))  # kết luận
        for v in van_de:  # từng vấn đề
            log.info("   - %s", v)  # in
        return 1  # mã thoát lỗi
    log.info("4. KẾT LUẬN: SẴN SÀNG DEMO – hình ở outputs/figures/, bảng ở outputs/tables/, kịch bản ở docs/HUONG_DAN_DEMO.md")  # kết luận
    return 0  # mã thoát thành công


if __name__ == "__main__":  # chạy trực tiếp
    sys.exit(main())  # thoát với mã 0 hoặc 1
