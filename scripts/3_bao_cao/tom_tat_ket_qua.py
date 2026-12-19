# -*- coding: utf-8 -*-
"""TÓM TẮT KẾT QUẢ – một màn hình để KIỂM TRA TRƯỚC KHI DEMO / TRƯỚC KHI DÙNG SỐ (chạy sau bao_cao.py).

Chỉ ĐỌC các bảng đã có trong outputs/tables/ và log Spark mới nhất: không tính số mới, không ghi bảng CSV nào
(chỉ ghi nhật ký logs/tom_tat_ket_qua_<giờ>.log như mọi bước khác).
In ra 4 phần:
  1. Kiểm tra: cấu hình và danh sách trạm đang dùng, đối soát, kiểm tra chất lượng (QA), sổ kết quả (SHA-256), đối chiếu NQ 1251,
     khảo sát thực địa.
  2. Con số chính, MỖI SỐ KÈM TÊN FILE NGUỒN (quy tắc "không bịa số").
  3. Thời gian và số job của 5 bước Spark.
  4. Kết luận: SẴN SÀNG DEMO hoặc CHƯA SẴN SÀNG (kèm danh sách việc cần xem).
Mã thoát khác 0 (chay_toan_bo.sh báo lỗi) khi: có phép đối soát LỆCH, có file kết quả CẦN XEM trong sổ, không thấy
dòng NQ 1251 KHOP trong log, có dòng trạm hoặc ô khảo sát nhập sai, đổi ngưỡng mà chưa chạy lại, hoặc thiếu bảng cần đọc. Khi người
dùng đổi ngưỡng (tham_so.toml) hoặc file trạm, 34 phép so với bộ số 19/11/2026 được BỎ QUA vì số mới khác là đương nhiên. Dòng QA
"CẦN XEM" chỉ là CẢNH BÁO đã biết (ví dụ WorldPop lệch số liệu NQ 1251 quá ±3% – #Truthmode: cảnh báo, không phải lỗi) nên được in ra nhưng không làm
hỏng kết luận.
Chạy:  .venv/bin/python scripts/3_bao_cao/tom_tat_ket_qua.py   (chay_toan_bo.sh tự chạy ở cuối; VS Code: task "4 – Tóm tắt kết quả")
"""
import json  # đọc nguyên văn dòng bị loại của file trạm
import logging  # đổi cách in ra màn hình
import sys  # mã thoát, danh sách thư mục Python tìm module
from pathlib import Path  # làm việc với đường dẫn

import pandas as pd  # bảng dữ liệu

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chung"))  # thêm scripts/chung/ để import được common.py
from common import (bang, LOGS, REF, ROOT, TAB, FILE_KHAO_SAT, FORECAST_YEAR, KS_SO_DIEM, CO_MUC_TIEU, MUC_TIEU_PCT,  # tham số dùng chung
                    TONG_SO_TRAM, MK, CK, COT_TRONG, COT_DUONG,  # (tiếp)
                    cau_hinh, doc, doi_chua_chay_lai, get_logger, khao_sat_da_sua, so_vn)  # (tiếp) hàm dùng chung

S = "tom_tat_ket_qua"  # tên bước (tên file log)
log = get_logger(S)  # in ra màn hình VÀ ghi logs/tom_tat_ket_qua_<giờ>.log
for h in log.handlers:  # hai nơi nhận log: màn hình và file
    if type(h) is logging.StreamHandler:  # chỉ handler màn hình (handler file vẫn ghi kèm giờ)
        h.setFormatter(logging.Formatter("%(message)s"))  # màn hình in gọn, không kèm giờ
FY = FORECAST_YEAR  # năm dự báo
LOI_TRAM = {  # mã lý do loại dòng trạm (Bước 2 của Spark) -> câu giải thích
    "TEN_KHONG_KHOP_DANH_MUC": "tên không có trong danh mục 56 xã; trạm thêm mới phải đặt tên bắt đầu bằng 'Trạm mới'",  # tên lạ
    "SAI_DINH_DANG_TOA_DO": "ô toạ độ không đúng dạng 16.02000, 108.21000", "NGOAI_HOP_BAO": "toạ độ nằm ngoài Đà Nẵng cũ",  # toạ độ sai
    "TRAM_MOI_NGOAI_56_XA": "toạ độ nằm ngoài 56 xã", "TRUNG_TRAM": "trạm ghi hai lần, chỉ dùng dòng phía trên",  # ngoài phạm vi, trùng
}  # hết bảng


# ======================= CÁC HÀM NHỎ =======================
def nguon(ten):  # đường dẫn ngắn của file nguồn để in kèm con số, ví dụ 3_mo_ta_kpi/kpi_tong_hop_spark.csv
    return str(bang(ten).relative_to(TAB))  # bỏ phần outputs/tables/ ở đầu


# ======================= 1. KIỂM TRA (trả về danh sách vấn đề) =======================
def kiem_cau_hinh():  # ngưỡng và file đầu vào đang dùng: mặc định hay đã đổi; đã chạy lại sau khi đổi chưa
    doi = [f"{r['mo_ta']}: {r['mac_dinh']} → {r['gia_tri']}" for r in cau_hinh() if r["da_doi"]]  # các mục khác mặc định
    log.info("  Cấu hình             : %s", "mặc định (tham_so.toml)" if not doi else "ĐÃ ĐỔI so với bộ chốt 19/11/2026")  # in
    for d in doi:  # từng mục đã đổi
        log.info("      %s", d)  # in
    return [f"Đã đổi nhưng CHƯA chạy lại toàn bộ (Cmd+Shift+B): {m}" for m in doi_chua_chay_lai()]  # bảng kết quả còn là của cấu hình cũ


def kiem_tram():  # danh sách trạm đang dùng: bao nhiêu trạm, thêm / bỏ / ước lượng trạm nào, dòng nào trong file trạm nhập sai
    t = doc("tram_y_te_56.csv")  # các trạm đang dùng
    dm = pd.read_csv(REF / "danh_sach_56_tram.csv", encoding="utf-8-sig").set_index("ma_tram").ten_day_du  # danh mục 56 trạm gốc
    nhom = {"thêm": t[~t.ma_tram.isin(dm.index)].ten_tram, "bỏ": dm[~dm.index.isin(t.ma_tram)],  # trạm ngoài danh mục, trạm bị bỏ
            "không có toạ độ nên dùng vị trí ước lượng (A5)": t[t.uoc_luong].ten_day_du}  # (tiếp) muốn bỏ hẳn thì ghi BỎ vào ô toạ độ
    log.info("  Trạm y tế            : %d trạm đang dùng; %s", len(t), "; ".join(f"{len(ds)} {ten}" for ten, ds in nhom.items()))  # in
    for ten, ds in nhom.items():  # từng nhóm
        if len(ds):  # có trạm
            log.info("      %s: %s", ten, ", ".join(ds))  # in tên
    q = doc("spark_quarantine_mau.csv")  # dòng bị loại (tối đa 10 dòng mẫu mỗi lý do)
    q = q[(q.nguon == "tyt_raw") & q.ly_do.str.contains("|".join(LOI_TRAM)) & (q.khoa.astype(str) != "1")]  # dòng trạm lỗi (dòng 1 là tiêu đề)
    return [f"location-tyt.xlsx dòng {r.khoa} ({json.loads(r.ban_ghi).get('cot2')}) không dùng được: "  # dòng nào, tên gì
            + "; ".join(LOI_TRAM[m] for m in r.ly_do.split(";") if m in LOI_TRAM) for r in q.itertuples()]  # (tiếp) vì sao


def kiem_doi_soat():  # đối soát Spark với bộ số chốt 19/11/2026, bảo toàn số dòng và tổng dân
    ds = doc("doi_soat_spark.csv")  # bảng đối soát
    for r in ds[ds.ket_qua == "BỎ QUA"].itertuples():  # phép bỏ qua có chủ ý
        log.info("  Đối soát với bộ chốt : BỎ QUA vì %s", r.ghi_chu)  # in lý do
    ds = ds[ds.ket_qua != "BỎ QUA"]  # các phép thật sự được kiểm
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


def kiem_khao_sat():  # phần người khảo sát đã nhập: bao nhiêu điểm, có ô nào nhập sai không
    k = doc("diem_khao_sat.csv")  # bảng điểm khảo sát
    n = k.trang_thai.value_counts()  # đếm theo tình trạng
    log.info("  Khảo sát thực địa    : %d thực địa, %d đã loại, %d chưa khảo sát  (nhập ở %s)", n.get("thực địa", 0), n.get("đã loại", 0),  # in
             n.get("chưa khảo sát", 0), FILE_KHAO_SAT.relative_to(ROOT))  # (tiếp)
    k["cau"] = [f"điểm {r.thu_tu} ({r.xa}): {r.luu_y}" for r in k.itertuples()]  # câu mô tả từng điểm
    for c in k[k.luu_y.notna() & (k.trang_thai != "LỖI NHẬP")].cau:  # điều cần để ý, không phải lỗi
        log.info("      %s", c)  # in
    van_de = [f"Ô khảo sát nhập sai, {c}" for c in k[k.trang_thai == "LỖI NHẬP"].cau]  # lỗi cần sửa
    sites = doc("greedy_sites.csv").head(KS_SO_DIEM)  # các điểm mô hình đưa đi khảo sát, theo lần chạy Spark mới nhất
    cu = not set(sites.cell_id) <= set(k.ma_o_mo_hinh.dropna()) or int(doc("do_phu_khao_sat.csv").so_diem_them[1]) != len(sites)  # file khảo sát của lần chạy trước
    van_de += ["Chưa chạy diem_khao_sat.py sau lần chạy Spark gần nhất (task 3a, hoặc Cmd+Shift+B)"] * cu  # thêm nếu hai bên lệch nhau
    return van_de + ["Đã sửa file khảo sát nhưng CHƯA tính lại (Cmd+Shift+B)"] * khao_sat_da_sua()  # thêm nếu file mới hơn kết quả


# ======================= 2. CON SỐ CHÍNH (mỗi số kèm file nguồn) =======================
def so_diem_can_them():  # trả lời "cần thêm bao nhiêu điểm": theo mục tiêu người dùng nhập và theo các mức % dân tham khảo
    c = doc("so_diem_can_them.csv")  # dòng đầu: cách đang chọn; các dòng sau: từng mức % dân
    chon, muc = c.iloc[0], c.iloc[1:].tail(4)  # cách đang chọn; 4 mức cao nhất
    n_tram = int(chon.tong_so_tram - chon.so_diem_can_them)  # số trạm đang có
    if CO_MUC_TIEU or not chon.dat_duoc:  # người dùng nhập mục tiêu, hoặc máy không làm đúng như yêu cầu
        log.info("  %-58s %12s điểm (tổng %s trạm, đạt %s%%)", chon.truong_hop, so_vn(chon.so_diem_can_them), so_vn(chon.tong_so_tram),  # in
                 so_vn(chon[f"ty_le_{MK}km_pct"]))  # (tiếp)
    phu = doc("do_phu_khao_sat.csv")[COT_TRONG]  # % dân của từng phương án: 0 hiện tại, 1 điểm mô hình, 2 điểm gợi ý tới được, 3 điểm đang dùng sau khảo sát
    dat = phu[3] if len(phu) > 3 else phu[2]  # vị trí sát thực tế nhất hiện có
    if MUC_TIEU_PCT and not chon.dat_duoc:  # đặt hết các điểm còn có ích mà mô hình vẫn không đạt mục tiêu
        log.info("      CẦN XEM: mô hình KHÔNG ĐẠT mục tiêu %s%%; tối đa %s%% (một phần dân ở ngoài tầm mọi ứng viên)", so_vn(MUC_TIEU_PCT),  # in
                 so_vn(chon[f"ty_le_{MK}km_pct"]))  # (tiếp)
    elif dat < MUC_TIEU_PCT:  # mô hình đạt mục tiêu, nhưng vị trí thực tế thì chưa
        log.info("      CẦN XEM: mô hình đạt mục tiêu, nhưng đặt ở nơi tới được thì chỉ đạt %s%%; xem %s", so_vn(dat), nguon("do_phu_khao_sat.csv"))  # in
    if not MUC_TIEU_PCT and not chon.dat_duoc:  # cách A, C: số điểm muốn thêm nhiều hơn số điểm cần để phủ hết
        log.info("      Chỉ cần %d điểm (tổng %d trạm) là phủ mọi người trong %s; thêm nữa không phủ thêm ai", chon.so_diem_can_them,  # in
                 chon.tong_so_tram, CK)  # (tiếp)
    if TONG_SO_TRAM and TONG_SO_TRAM < n_tram:  # muốn ít trạm hơn số đang có
        log.info("      Muốn %d trạm, ít hơn số đang có: dự án không đề nghị đóng trạm nào. Để rà soát, đọc cột hang trong %s và cột ket_luan trong %s",  # in
                 TONG_SO_TRAM,  # (tiếp)
                 nguon("cham_diem_tram.csv"), nguon("phuong_an_gop_tram.csv"))  # (tiếp) hai bảng để rà soát
    if len(muc):  # còn mức chưa đạt
        ten = " / ".join(so_vn(m) for m in muc.muc_pct)  # các mức % dân, ví dụ "99,5 / 99,8 / 99,9 / 100"
        so = " / ".join(f"{k}" if d else f"{k} (không đạt)" for k, d in zip(muc.so_diem_can_them, muc.dat_duoc))  # số điểm từng mức
        log.info("  %-58s %12s điểm", f"Cần thêm để đạt {ten}% dân trong {CK}", so)  # in
    log.info("      (nguồn: %s; vị trí %d điểm đang chọn: %s; mức khác: ghi muc_tieu_phu_pct rồi chạy lại)", nguon("so_diem_can_them.csv"),  # file nguồn
             chon.so_diem_can_them, nguon("greedy_sites.csv"))  # (tiếp)


def gop_tram():  # gộp trạm theo quy tắc (A22) so với NQ 1251: bao nhiêu trạm nên gộp, tỷ lệ tính lại của từng mạng lưới
    p, s = doc("phuong_an_gop_tram.csv"), doc("so_sanh_gop_tram_nq1251.csv")  # từng ứng viên; 4 mạng lưới đem so
    nen = p[p.ket_luan == "Nên gộp"]  # các trạm nên gộp
    log.info("  %-58s %12s trạm (%d ở xã NQ 1251 cũng gộp)", "Ứng viên gộp trạm (A15) nên gộp theo 3 điều kiện (A22)", f"{len(nen)}/{len(p)}",  # in
             int(nen.xa_bi_gop_nq1251.sum()))  # (tiếp)
    for r in s.itertuples():  # từng mạng lưới: hiện trạng, theo quy tắc, NQ 1251 tốt nhất, kém nhất
        log.info("  %-58s %12s %%  (đường đi %s%%, trung vị %s m)", f"Trong {CK}: {r.kich_ban}", so_vn(getattr(r, COT_TRONG)),  # in
                 so_vn(getattr(r, COT_DUONG)), so_vn(r.kc_trung_vi_m))  # (tiếp)
    log.info("      (nguồn: %s, %s)", nguon("phuong_an_gop_tram.csv"), nguon("so_sanh_gop_tram_nq1251.csv"))  # file nguồn


def so_lieu_chinh():  # các con số hay dùng khi trình bày
    k = doc("kpi_tong_hop_spark.csv")  # bảng KPI tổng hợp
    for r in k[k.loai.str.startswith(("nền", "KPI chính"))].itertuples():  # dòng nền và 3 KPI chính
        log.info("  %-58s %12s %s", r.chi_so, so_vn(r.gia_tri), r.don_vi)  # in
    log.info("      (nguồn: %s)", nguon("kpi_tong_hop_spark.csv"))  # file nguồn
    g = doc("greedy_before_after.csv").set_index("K")  # trước / sau khi thêm điểm đề xuất
    k5 = min(KS_SO_DIEM, g.index.max())  # số điểm đưa đi khảo sát (mặc định 5)
    if k5:  # có điểm đề xuất
        log.info("  %-58s %12s %%", f"Tỷ lệ dân trong {CK} nếu thêm {k5} điểm đề xuất", so_vn(g.loc[k5, f"ty_le_{MK}km"]))  # in
        log.info("      (nguồn: %s, dòng K = %d; K = 0 là hiện trạng)", nguon("greedy_before_after.csv"), k5)  # file nguồn
    so_diem_can_them()  # cần thêm bao nhiêu điểm
    gop_tram()  # gộp trạm theo quy tắc, so với NQ 1251
    dp = doc("do_phu_khao_sat.csv")  # độ phủ các phương án
    for r in dp[dp.phuong_an.str.contains("đang dùng|đã khảo sát")].itertuples():  # chỉ có khi đã nhập kết quả khảo sát
        log.info("  %-58s %12s %%", f"Tỷ lệ dân trong {CK}: {r.phuong_an.lower()}", so_vn(getattr(r, COT_TRONG)))  # in
        log.info("      (nguồn: %s)", nguon("do_phu_khao_sat.csv"))  # file nguồn
    f30 = doc("forecast_total_2030.csv").set_index("chi_so").gia_tri  # tổng dự báo
    log.info("  %-58s %12s người (khoảng 80%%: %s – %s)", f"Tổng dân 56 xã năm {FY} – DỰ BÁO, không phải số đo",  # in
             so_vn(f30["dan_2030"]), so_vn(f30["dan_2030_lo80"]), so_vn(f30["dan_2030_hi80"]))  # (tiếp)
    log.info("      (nguồn: %s)", nguon("forecast_total_2030.csv"))  # file nguồn
    a30 = doc("access_2030_total.csv").iloc[0]  # tiếp cận 2030
    n_tram = int(k[k.chi_so == "Số trạm y tế"].gia_tri.iloc[0])  # số trạm đang dùng (mặc định 56)
    log.info("  %-58s %12s %%", f"Tỷ lệ dân trong {CK} năm {FY} – DỰ BÁO, giữ {n_tram} trạm", so_vn(a30[f"ty_le_{MK}km_2030"]))  # in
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
    for ham in (kiem_cau_hinh, kiem_tram, kiem_doi_soat, kiem_qa, kiem_so_ket_qua, kiem_nq1251, kiem_khao_sat):  # 7 phép kiểm tra
        van_de += chay_phan(ham)  # chạy và gom vấn đề
    log.info("2. CON SỐ CHÍNH (năm hiện trạng là ước tính WorldPop; sau 2024 là dự báo)")  # tiêu đề phần 2
    if doi_chua_chay_lai():  # đã đổi ngưỡng hoặc file đầu vào mà chưa chạy lại toàn bộ
        log.info("  Không in số, vì bảng đang có là của cấu hình cũ")  # tránh đọc nhầm số cũ dưới ngưỡng mới
    else:  # bảng đúng với cấu hình đang dùng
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
