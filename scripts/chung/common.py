# -*- coding: utf-8 -*-
"""Tham số và hàm dùng chung cho toàn bộ pipeline (MIS5007 – trạm y tế Đà Nẵng cũ).

Mọi script đều `from common import ...` để dùng chung một bộ tham số. Các tham số nghiên cứu (3 km, 15 phút, số điểm đề xuất, mục tiêu...)
đọc từ file tham_so.toml ở thư mục gốc; ở đây chỉ khai báo tên, giá trị mặc định và kiểu (bảng THAM_SO, mục 2a). Người dùng đổi số trong file đó
thì phép tính, tên cột, nhãn bảng và hình đều đổi theo. Mỗi tham số phân tích là một GIẢ ĐỊNH, có mã A1–A22 ghi trong CLAUDE.md.

Mỗi file kết quả được ghi kèm một dòng vào outputs/run_manifest.csv (tên file, số dòng, SHA-256,
script tạo ra, giờ ghi) để mọi con số trong báo cáo truy ngược được về một file cụ thể.
"""
from __future__ import annotations  # cho phép viết kiểu dữ liệu như "int | None" trên Python cũ hơn

import csv  # đọc/ghi file CSV dạng từng dòng (dùng cho sổ run_manifest.csv)
import datetime as dt  # lấy ngày giờ hiện tại
import difflib  # tìm tên gần giống khi người dùng viết sai tên tham số
import hashlib  # tính mã băm SHA-256 để biết file có bị đổi hay không
import json  # viết nội dung bảng thành một chuỗi trước khi băm
import logging  # ghi nhật ký (log) ra màn hình và ra file
import os  # đọc biến môi trường, ví dụ JAVA_HOME
import re  # biểu thức chính quy (regex) để chuẩn hoá tên địa danh
import sys  # dùng sys.stdout để in log ra màn hình
import unicodedata  # chuẩn hoá chữ tiếng Việt có dấu về cùng một dạng mã
from pathlib import Path  # làm việc với đường dẫn file theo kiểu hướng đối tượng

# ============================== 1. ĐƯỜNG DẪN ==============================
ROOT = Path(__file__).resolve().parents[2]  # thư mục gốc dự án (file này nằm ở scripts/chung/ -> lùi 2 cấp)
RAW = ROOT / "data" / "raw"  # vùng nguồn: file tải về / người dùng cung cấp, KHÔNG sửa, KHÔNG xoá
REF = ROOT / "data" / "reference"  # danh mục tham chiếu do nhóm chuẩn bị (56 trạm, NQ 1251...), KHÔNG sửa
LAKE = ROOT / "data" / "lake"  # "hồ dữ liệu" kiến trúc Medallion trên máy (khi không dùng HDFS)
BRONZE = LAKE / "bronze"  # tầng Bronze: bản ghi thô, giữ nguyên giá trị, chia thư mục theo nguồn và ngày nạp
SILVER = LAKE / "silver"  # tầng Silver: dữ liệu đã kiểm tra, làm sạch, chuẩn hoá (Parquet)
GOLD = LAKE / "gold"  # tầng Gold: bảng chỉ số phục vụ ra quyết định (Parquet)
OUT = ROOT / "outputs"  # thư mục kết quả cho báo cáo
TAB = OUT / "tables"  # bảng kết quả dạng CSV, chia thư mục con theo bước (xem THU_MUC_BANG)
FIG = OUT / "figures"  # hình PNG
LOGS = ROOT / "logs"  # nhật ký từng lần chạy
RUN_MANIFEST = OUT / "run_manifest.csv"  # sổ ghi mọi file kết quả: số dòng, SHA-256, script tạo ra
FILE_THAM_SO = ROOT / "tham_so.toml"  # ngưỡng nghiên cứu do người dùng nhập (xem mục 2a)
FILE_KHAO_SAT = ROOT / "data" / "khao_sat" / "diem_khao_sat.xlsx"  # file Excel có ô nhập toạ độ thực địa (do diem_khao_sat.py tạo)
for _p in (TAB, FIG, LOGS, BRONZE, SILVER, GOLD):  # duyệt từng thư mục cần có
    _p.mkdir(parents=True, exist_ok=True)  # tạo nếu chưa có (không báo lỗi nếu đã có)

# Mỗi bảng kết quả CSV nằm trong thư mục của bước tạo ra nó: outputs/tables/<thư mục bước>/<tên file>
THU_MUC_BANG = {  # thư mục kết quả (theo nhóm nội dung của báo cáo) -> danh sách bảng
    "1_du_lieu_nguon": ["bronze_danh_muc.csv", "qa_boundaries.csv", "qa_network.csv", "spark_bang_da_doc.csv", "xa_phuong_56_toa_do.csv"],  # dữ liệu nguồn đã thu thập, bảng Bronze đã đọc, ranh giới, mạng đường, toạ độ 56 xã
    "2_chat_luong": ["spark_so_dong_theo_nguon.csv", "spark_quarantine_tong_hop.csv", "spark_quarantine_mau.csv", "qa_official_population.csv", "qa_grid.csv", "qa_stations.csv", "tram_y_te_56.csv", "cskcb_danang.csv"],  # kiểm tra & làm sạch: số dòng, quarantine / excluded, lệch tổng dân, kiểm tra trạm và lưới, danh sách đã làm sạch
    "3_mo_ta_kpi": ["kpi_tong_hop_spark.csv", "kpi_theo_nam_spark.csv", "kpi_theo_xa_nam_spark.csv", "kpi_theo_xa_spark.csv", "kpi_theo_nhom_spark.csv", "kpi_theo_nhom_spark_sql.csv", "kpi_theo_quan_spark.csv", "tram_vung_phuc_vu_spark.csv"],  # phân tích mô tả: KPI tiếp cận theo năm, xã, nhóm, quận
    "4_chan_doan": ["white_zones.csv"],  # phân tích chẩn đoán: vùng lõm và nguyên nhân
    "5_khuyen_nghi": ["scenario_nq1251.csv", "greedy_curve.csv", "greedy_sites.csv", "greedy_before_after.csv", "tyt_cskcb.csv", "tyt_cskcb_theo_nhom.csv", "ung_vien_gop_tram.csv", "doi_soat_nq1251_quy_tac.csv", "doi_soat_nq1251_theo_xa.csv", "ban_do_truoc_sau_de_xuat.csv", "diem_khao_sat.csv", "do_phu_khao_sat.csv", "so_diem_can_them.csv", "cham_diem_tram.csv", "phuong_an_gop_tram.csv", "so_sanh_gop_tram_nq1251.csv"],  # phân tích khuyến nghị: cần thêm bao nhiêu điểm, ở đâu; chấm điểm từng trạm; điểm khảo sát và độ phủ; kịch bản NQ 1251; gộp trạm theo quy tắc so với NQ 1251; TYT – CSKCB
    "6_du_bao": ["commune_series.csv", "validation_downscale_A4.csv", "forecast_worldpop_chieu.csv", "forecast_backtest.csv", "forecast_model_choice.csv", "forecast_commune_2030.csv", "forecast_total_2030.csv", "access_2030_change.csv", "access_2030_total.csv"],  # phân tích dự báo 2030 (file riêng)
    "7_kiem_chung": ["qa_summary.csv", "doi_soat_spark.csv", "so_sanh_parquet_csv.csv", "thoi_gian_5_buoc.csv", "pham_vi_da_nang_cu.csv", "tu_dien_du_lieu.csv", "kiem_tra_run_manifest.csv", "so_lieu_chot.csv", "tham_so_da_dung.csv"],  # kiểm chứng và truy vết: đối soát, QA, đo Parquet/CSV, thời gian 5 bước, từ điển, sổ, số liệu chốt
    "luoi_100m": ["dan_cu_luoi_100m.csv", "tiep_can_luoi_100m.csv"],  # bảng lưới 100 m phục vụ Excel / GIS
}  # hết bảng
_THU_MUC_CUA = {ten: tm for tm, ds in THU_MUC_BANG.items() for ten in ds}  # tra ngược: tên file -> thư mục bước


def bang(ten: str) -> Path:  # đường dẫn đầy đủ của một bảng kết quả, ví dụ bang("kpi_tong_hop_spark.csv")
    if ten not in _THU_MUC_CUA:  # bảng chưa được xếp vào bước nào
        raise KeyError(f"Bang {ten} chua co trong THU_MUC_BANG (common.py) - them vao thu muc cua buoc tao ra no")  # báo lỗi rõ ràng
    return TAB / _THU_MUC_CUA[ten] / ten  # outputs/tables/<thư mục bước>/<tên file>


# ============================== 2a. THAM SỐ NGƯỜI DÙNG NHẬP: ĐỌC TỪ FILE tham_so.toml ==============================
# Mỗi tham số một dòng: tên -> (giá trị mặc định, kiểu, có làm đổi số đem so với bộ chốt 19/11/2026 không, mô tả).
# Thêm tham số mới: thêm một dòng ở đây, một dòng trong tham_so.toml, rồi đặt tên hằng số ở mục 2b. Dòng nào thiếu trong tham_so.toml thì dùng mặc định.
SO, NGUYEN, DANH_SACH = "số", "số nguyên", "danh sách số"  # ba kiểu giá trị, số nào cũng phải lớn hơn 0
NGUYEN_TAT, PCT_TAT = "số nguyên, 0 = không dùng", "phần trăm, 0 = không dùng"  # hai kiểu được ghi 0 để không dùng
KHONG_AM = "số, được ghi 0"  # kiểu số từ 0 trở lên (ví dụ số người được phép ra ngoài ngưỡng: 0 = không ai)
DUOC_GHI_0 = {NGUYEN_TAT: "phai la so lon hon 0, hoac 0 neu khong dung", PCT_TAT: "phai la so lon hon 0, hoac 0 neu khong dung",  # kiểu được ghi 0 -> câu báo khi nhập số âm
              KHONG_AM: "phai la so tu 0 tro len"}  # (tiếp)
THAM_SO = {  # giá trị mặc định = bộ số đã chốt 19/11/2026
    "nguong_chinh_km": (3, SO, True, "Ngưỡng chính (km)"),  # A1
    "nguong_so_sanh_km": ([2, 3, 5], DANH_SACH, True, "Các mốc so sánh (km)"),  # A1
    "nguong_vung_trang_km": (5, SO, True, "Ngưỡng vùng trắng (km)"),  # A1
    "thoi_gian_dat_phut": (15, SO, True, "Thời gian đạt (phút)"),  # A6
    "thoi_gian_vung_lom_phut": (20, SO, False, "Thời gian vùng lõm (phút)"),  # A18: chỉ đổi bảng vùng lõm, không đổi số đem so
    "so_diem_de_xuat": (10, NGUYEN, False, "Số điểm đề xuất tối đa"),  # A10: cách A, người dùng tự định số điểm thêm
    "muc_tieu_phu_pct": (0, PCT_TAT, False, "Mục tiêu % dân trong ngưỡng chính (0 = không dùng)"),  # A21: cách B, máy tìm số điểm cần thêm
    "tong_so_tram": (0, NGUYEN_TAT, False, "Tổng số trạm mong muốn (0 = không dùng)"),  # A21: cách C, máy thêm cho đủ số trạm
    "so_diem_khao_sat": (5, NGUYEN, False, "Số điểm đưa đi khảo sát"),  # A19
    "doc_toi_da_do": (8, SO, False, "Dốc tối đa nơi khảo sát (độ)"),  # A19
    "cao_toi_da_m": (150, SO, False, "Độ cao tối đa nơi khảo sát (m)"),  # A19
    "cach_duong_toi_da_m": (50, SO, False, "Cách đường tối đa nơi khảo sát (m)"),  # A19
    "doi_diem_trong_m": (300, SO, False, "Bán kính tìm đất quanh điểm khảo sát (m)"),  # A19
    "gom_khu_dan_m": (500, SO, False, "Bán kính gom khu dân cần hỏi (m)"),  # A19
    "khoi_ung_vien_o": (3, NGUYEN, True, "Cạnh khối chọn ứng viên (số ô 100 m)"),  # A10
    "toc_do_di_bo_kmh": (5, SO, True, "Tốc độ đi bộ ra đường (km/h)"),  # A6
    "he_so_toc_do_xe_may": (1, SO, True, "Hệ số tốc độ xe máy (1 = bảng tốc độ gốc)"),  # A6
    "mien_nui_doc_do": (5, SO, True, "Xã miền núi: dốc trung bình trên (độ)"),  # A7
    "mien_nui_cao_m": (50, SO, True, "Xã miền núi: cao trung bình trên (m)"),  # A7
    "dia_hinh_kho_doc_do": (8, SO, True, "Địa hình khó: dốc trên (độ)"),  # A8
    "dia_hinh_kho_cao_m": (150, SO, True, "Địa hình khó: cao trên (m)"),  # A8
    "dia_hinh_kho_he_so_vong": (1.5, SO, True, "Địa hình khó: hệ số vòng đường trên"),  # A8
    "dan_thua_moi_o": (10, SO, False, "Dân cư phân tán: dưới số người mỗi ô"),  # A8: chỉ đổi nhãn nguyên nhân, không đổi số đem so
    "dan_thua_moi_cum": (300, SO, False, "Dân cư phân tán: dưới số người mỗi cụm"),  # A8: (như dòng trên)
    "gop_tram_so_cskcb": (6, NGUYEN, True, "Gộp trạm: ứng viên khi có từ số CSKCB này"),  # A15: trạm có từ 6 CSKCB trong bán kính dưới
    "gop_tram_ban_kinh_km": (2, SO, True, "Gộp trạm: bán kính đếm CSKCB (km)"),  # A15
    "gop_tram_mat_phu_toi_da": (0, KHONG_AM, False, "Gộp trạm: số người tối đa bị đẩy ra ngoài ngưỡng chính"),  # A22
    "gop_tram_kc_nhan_toi_da_km": (2, SO, False, "Gộp trạm: trạm nhận cách tối đa (km)"),  # A22
    "gop_tram_tai_toi_da_pct": (100, SO, False, "Gộp trạm: trạm nhận phục vụ tối đa (% trạm đông nhất hiện nay)"),  # A22
    "lech_dan_canh_bao_pct": (3, SO, False, "Lệch tổng dân thì cảnh báo (±%)"),  # A11
    "lech_dan_chap_nhan_pct": (20, SO, False, "Lệch tổng dân còn chấp nhận (±%)"),  # A11
}  # hết bảng tham số


def loi_gia_tri(kieu: str, v) -> str:  # giá trị v có đúng kiểu đã khai báo không: trả lý do sai bằng tiếng Việt, chuỗi rỗng nếu đúng
    if kieu == DANH_SACH:  # danh sách số
        dung = isinstance(v, list) and all(not loi_gia_tri(SO, x) for x in v)  # mọi phần tử đều là số lớn hơn 0
        return "" if dung else "phai la danh sach so, vi du [2, 3, 5]"  # kết quả
    if isinstance(v, bool) or not isinstance(v, (int, float)):  # chữ trong dấu nháy, true / false
        return "phai la so, khong dat trong dau nhay"  # lý do
    if v == 0 and kieu in DUOC_GHI_0:  # người dùng không dùng tham số này, hoặc số 0 có nghĩa (ví dụ không ai)
        return ""  # hợp lệ
    if not 0 < v < float("inf"):  # số âm, số 0, vô cùng
        return DUOC_GHI_0.get(kieu, "phai la so lon hon 0")  # lý do, tuỳ kiểu có được ghi 0 hay không
    if kieu in (NGUYEN, NGUYEN_TAT) and v != int(v):  # số điểm, số trạm không được lẻ
        return "phai la so nguyen"  # lý do
    if kieu == PCT_TAT and not 1 <= v <= 100:  # hay gặp: viết 0.998 thay cho 99.8
        return "phai tu 1 den 100 (phan tram), vi du 99.8; ghi 0 neu khong dung"  # lý do
    return ""  # hợp lệ


def loi_tham_so(p: dict) -> list:  # kiểm tra cả bộ tham số, trả danh sách lỗi viết bằng tiếng Việt (rỗng = hợp lệ)
    gan_giong = {k: difflib.get_close_matches(k, THAM_SO, 1) for k in p if k not in THAM_SO}  # tên lạ -> tên đúng giống nhất (nếu có)
    loi = [f"{k}: khong co tham so ten nay" + (f", co phai {g[0]}?" if g else "") for k, g in gan_giong.items()]  # tên viết sai
    loi += [f"{k} = {p[k]}: {ly_do}" for k, (_, kieu, _, _) in THAM_SO.items() if (ly_do := loi_gia_tri(kieu, p[k]))]  # giá trị sai kiểu
    if loi:  # đã có lỗi
        return loi  # dừng ở đây vì chưa so sánh được các giá trị với nhau
    co_muc_tieu = p["muc_tieu_phu_pct"] or p["tong_so_tram"]  # đang dùng cách B hoặc C: máy tự tính số điểm
    quan_he = [  # (điều kiện phải đúng, câu báo khi sai)
        (p["nguong_vung_trang_km"] >= p["nguong_chinh_km"], "nguong_vung_trang_km khong duoc nho hon nguong_chinh_km"),  # vùng trắng nằm ngoài ngưỡng chính
        (p["thoi_gian_vung_lom_phut"] >= p["thoi_gian_dat_phut"], "thoi_gian_vung_lom_phut khong duoc nho hon thoi_gian_dat_phut"),  # vùng lõm lâu hơn mức đạt
        (p["lech_dan_chap_nhan_pct"] >= p["lech_dan_canh_bao_pct"], "lech_dan_chap_nhan_pct khong duoc nho hon lech_dan_canh_bao_pct"),  # chấp nhận rộng hơn cảnh báo
        (not (p["muc_tieu_phu_pct"] and p["tong_so_tram"]), "chi dung mot trong hai: muc_tieu_phu_pct hoac tong_so_tram; dong con lai ghi 0"),  # hai cách tính khác nhau
        (co_muc_tieu or p["so_diem_khao_sat"] <= p["so_diem_de_xuat"], "so_diem_khao_sat khong duoc lon hon so_diem_de_xuat"),  # không khảo sát nhiều hơn số tìm được
    ]  # hết các quan hệ
    return [cau for dung, cau in quan_he if not dung]  # câu báo của các quan hệ bị sai


def doc_tham_so() -> dict:  # đọc tham_so.toml; dừng với thông báo dễ hiểu nếu người dùng nhập sai
    p = {k: v[0] for k, v in THAM_SO.items()}  # bắt đầu từ giá trị mặc định
    if not FILE_THAM_SO.exists():  # không có file (người dùng xoá, hoặc đang ở máy con của cụm YARN)
        return p  # dùng toàn bộ giá trị mặc định
    import tomllib  # thư viện chuẩn của Python 3.11 để đọc file TOML
    try:  # thử đọc
        p.update(tomllib.loads(FILE_THAM_SO.read_text(encoding="utf-8")))  # số người dùng nhập đè lên mặc định
        loi = loi_tham_so(p)  # kiểm tra giá trị
    except tomllib.TOMLDecodeError as e:  # sai cú pháp, hay gặp nhất là viết 2,5 thay cho 2.5 hoặc ghi thêm dấu %
        loi = [f"viet sai cu phap ({e}); so le phai dung dau cham, vi du 2.5; khong ghi don vi hay dau %"]  # thông báo
    if loi:  # có lỗi
        raise SystemExit("tham_so.toml CAN SUA:\n  - " + "\n  - ".join(loi))  # dừng, in danh sách việc cần sửa
    return p  # bộ tham số hợp lệ


def ma_so(v) -> str:  # số viết trong TÊN CỘT: 3.0 -> "3", 2.5 -> "2_5" (tên cột không được chứa dấu chấm)
    return f"{v:g}".replace(".", "_")  # bỏ số 0 thừa, đổi dấu chấm


def chu_so(v) -> str:  # số viết trong NHÃN tiếng Việt: 3.0 -> "3", 2.5 -> "2,5"
    return f"{v:g}".replace(".", ",")  # bỏ số 0 thừa, dùng dấu phẩy thập phân


TS = doc_tham_so()  # bộ tham số đang dùng trong lần chạy này


# ============================== 2b. THAM SỐ PHÂN TÍCH (GIẢ ĐỊNH) ==============================
BBOX = (107.78, 15.88, 108.36, 16.24)  # hộp bao Đà Nẵng cũ (Tây, Nam, Đông, Bắc), có vùng đệm; ranh giới thật 107,82–108,34°Đ, 15,92–16,23°B
BBOX1K = (BBOX[0] - .02, BBOX[1] - .02, BBOX[2] + .02, BBOX[3] + .02)  # hộp bao nới rộng 0,02° cho lưới 1 km (ô ở rìa không bị cắt), dùng ở 1b và 1c
CRS_M = "EPSG:32649"  # hệ toạ độ phẳng UTM múi 49 Bắc (đơn vị mét) để đo khoảng cách; Đà Nẵng nằm chủ yếu ở múi 49 (từ 108°Đ)
XY = ["x_m", "y_m"]  # hai cột toạ độ mét (UTM 49N) của ô lưới, trạm, điểm đề xuất
BASE_YEAR = 2024  # năm hiện trạng = năm cuối trước khi sắp xếp đơn vị hành chính 01/01/2025
YEARS = list(range(2015, 2025))  # 10 mốc năm phân tích 2015, 2016, ..., 2024
PROJ_YEARS = list(range(2025, 2031))  # các năm SỐ CHIẾU của WorldPop (2025–2030), chỉ dùng cho bước dự báo
FORECAST_YEAR = 2030  # năm đích của dự báo (bước 08); KHÔNG thuộc các năm phân tích
MAIN_KM = float(TS["nguong_chinh_km"])  # ngưỡng KPI chính, mặc định 3 km (giả định A1 do nhóm chốt)
WHITE_KM = float(TS["nguong_vung_trang_km"])  # "vùng trắng": cách trạm gần nhất xa hơn mức này, mặc định 5 km
THRESH_KM = sorted({*map(float, TS["nguong_so_sanh_km"]), MAIN_KM})  # các mốc để xem độ nhạy (A1), luôn gồm ngưỡng chính
MAIN_M = MAIN_KM * 1000  # ngưỡng chính đổi ra mét (khoảng cách trong pipeline tính bằng mét)
WHITE_M = WHITE_KM * 1000  # ngưỡng vùng trắng đổi ra mét
NHOM_PHUONG = "Phường"  # nhóm địa bàn 1: phường (A7)
NHOM_DONG_BANG = "Xã đồng bằng/ven đô"  # nhóm địa bàn 2: xã không thuộc miền núi (A7)
NHOM_MIEN_NUI = "Xã miền núi (địa hình)"  # nhóm địa bàn 3: xã miền núi theo địa hình (A7)
TIME_MIN = float(TS["thoi_gian_dat_phut"])  # ngưỡng thời gian xe máy, mặc định 15 phút (A6)
TIME_LOM_MIN = float(TS["thoi_gian_vung_lom_phut"])  # ngưỡng "vùng lõm", mặc định 20 phút xe máy theo thiết kế (A18)
KMAX = int(TS["so_diem_de_xuat"])  # cách A: số điểm đặt mới tối đa mô hình tìm, mặc định 10 (A10)
MUC_TIEU_PCT = float(TS["muc_tieu_phu_pct"])  # cách B: % dân cần đạt trong ngưỡng chính, máy tìm số điểm cần thêm (A21); 0 = không dùng
TONG_SO_TRAM = int(TS["tong_so_tram"])  # cách C: tổng số trạm mong muốn, máy thêm cho đủ (A21); 0 = không dùng
CO_MUC_TIEU = MUC_TIEU_PCT > 0 or TONG_SO_TRAM > 0  # đang dùng cách B hoặc C: số điểm do máy tính ra
KS_SO_DIEM = 10 ** 6 if CO_MUC_TIEU else int(TS["so_diem_khao_sat"])  # số điểm đầu đưa đi khảo sát và vẽ lên h7, h9, mặc định 5 (A19); cách B, C lấy mọi điểm (10 ** 6 = không giới hạn)
KHOI_UV = int(TS["khoi_ung_vien_o"])  # cứ mỗi khối KHOI_UV x KHOI_UV ô chọn 1 ứng viên đông dân nhất, mặc định 3 ô = 300 m (A10)
NUI_DOC_DO, NUI_CAO_M = float(TS["mien_nui_doc_do"]), float(TS["mien_nui_cao_m"])  # xã miền núi: dốc TB trên 5° hoặc cao TB trên 50 m (A7)
DOC_MAX_DO, CAO_MAX_M = float(TS["dia_hinh_kho_doc_do"]), float(TS["dia_hinh_kho_cao_m"])  # địa hình khó: dốc trên 8° hoặc cao trên 150 m (A8)
VONG_MAX = float(TS["dia_hinh_kho_he_so_vong"])  # địa hình khó: đường đi dài hơn đường chim bay trên 1,5 lần (A8)
THUA_O, THUA_CUM = float(TS["dan_thua_moi_o"]), float(TS["dan_thua_moi_cum"])  # dân cư phân tán: dưới 10 người mỗi ô hoặc dưới 300 người mỗi cụm (A8)
A15_NGUONG = int(TS["gop_tram_so_cskcb"])  # ứng viên gộp trạm: TYT có từ 6 CSKCB trong bán kính dưới (A15)
GOP_BAN_KINH_KM = float(TS["gop_tram_ban_kinh_km"])  # bán kính đếm CSKCB quanh mỗi TYT, mặc định 2 km (A15)
GOP_MAT_PHU = float(TS["gop_tram_mat_phu_toi_da"])  # gộp mà đẩy quá số người này ra ngoài ngưỡng chính thì giữ trạm, mặc định 0 (A22)
GOP_KC_NHAN_KM = float(TS["gop_tram_kc_nhan_toi_da_km"])  # trạm nhận phần lớn dân của trạm bị gộp cách không quá mức này, mặc định 2 km (A22)
GOP_TAI_PCT = float(TS["gop_tram_tai_toi_da_pct"])  # trạm nhận không phục vụ quá mức này (% trạm đông nhất hiện nay), mặc định 100 (A22)
KS_DOC_DO = float(TS["doc_toi_da_do"])  # nơi tới khảo sát được: dốc không quá mức này, mặc định 8° (A19)
KS_CAO_M = float(TS["cao_toi_da_m"])  # nơi tới khảo sát được: cao không quá mức này, mặc định 150 m (A19)
KS_DUONG_M = float(TS["cach_duong_toi_da_m"])  # nơi tới khảo sát được: cách nút đường không quá mức này, mặc định 50 m (A19)
KS_DOI_M = float(TS["doi_diem_trong_m"])  # bán kính tìm đất quanh điểm khảo sát, mặc định 300 m: tính phần lợi ích còn giữ được nếu phải dời điểm
KS_KHU_DAN_M = float(TS["gom_khu_dan_m"])  # bán kính gom dân, mặc định 500 m, để tìm khu dân chưa được phủ đông nhất gần mỗi điểm khảo sát
AGE60_BANDS = [60, 65, 70, 75, 80, 85, 90]  # 7 nhóm tuổi của WorldPop cộng lại thành dân 60+ (A3)
POP_TOL_CANH_BAO_PCT = float(TS["lech_dan_canh_bao_pct"])  # quy tắc thiết kế, mặc định ±3%: tổng dân lệch số liệu chính thức quá mức này thì CẢNH BÁO (không cách ly)
POP_TOL_A11_PCT = float(TS["lech_dan_chap_nhan_pct"])  # ngưỡng chấp nhận, mặc định ±20% (A11), báo cáo song song
SPEED_KMH = {  # tốc độ xe máy giả định (km/h) theo loại đường OSM (A6)
    "motorway": 50, "trunk": 40, "primary": 35, "secondary": 30, "tertiary": 30,  # đường lớn
    "unclassified": 25, "residential": 20, "living_street": 15, "service": 15,  # đường nhỏ, khu dân cư
    "track": 12, "road": 20,  # đường mòn và đường chưa phân loại
}  # hết bảng tốc độ
HE_SO_XE_MAY = float(TS["he_so_toc_do_xe_may"])  # nhân với mọi tốc độ trong bảng trên, mặc định 1; ví dụ 0,8 = đi chậm hơn 20% (A6)
WALK_KMH = float(TS["toc_do_di_bo_kmh"])  # đoạn đi bộ từ tâm ô lưới (hoặc từ trạm) ra nút đường gần nhất, mặc định 5 km/h (A6)
DISTRICTS = ["Quận Hải Châu", "Quận Thanh Khê", "Quận Sơn Trà", "Quận Ngũ Hành Sơn",  # 7 quận/huyện trước 2025
             "Quận Liên Chiểu", "Quận Cẩm Lệ", "Huyện Hòa Vang"]  # (tiếp danh sách)
MA_QUAN = {  # mã quận không dấu, dùng làm tên thư mục phân vùng (district_id) trong Parquet
    "Quận Hải Châu": "hai_chau", "Quận Thanh Khê": "thanh_khe", "Quận Sơn Trà": "son_tra",  # 3 quận lõi và ven biển
    "Quận Ngũ Hành Sơn": "ngu_hanh_son", "Quận Liên Chiểu": "lien_chieu",  # 2 quận
    "Quận Cẩm Lệ": "cam_le", "Huyện Hòa Vang": "hoa_vang",  # quận Cẩm Lệ và huyện Hòa Vang
}  # hết bảng mã quận
NQ1251_GROUPS = [  # 8 nhóm phường gộp thành 1 đơn vị theo NQ 1251/NQ-UBTVQH15 (hiệu lực 01/01/2025)
    ["Thanh Khê Đông", "Hòa Khê"], ["Xuân Hà", "Tam Thuận"], ["Thạc Gián", "Vĩnh Trung"],  # nhóm 1–3
    ["Chính Gián", "Tân Chính"], ["An Hải Đông", "An Hải Tây"],  # nhóm 4–5
    ["Phước Ninh", "Nam Dương", "Bình Hiên"], ["Bình Thuận", "Hòa Thuận Đông"],  # nhóm 6–7
    ["Hải Châu I", "Hải Châu II"],  # nhóm 8
]  # hết danh sách; được đối chiếu với data/reference/nq1251_sap_xep.csv ở Bước 4 (b4_khuyen_nghi.py)


# ============================== 2c. TÊN CỘT VÀ NHÃN ĐI THEO NGƯỠNG ==============================
# Ví dụ với ngưỡng chính 3 km: COT_TRONG = "ty_le_trong_3km_pct"; đổi thành 5 km thì tự thành "ty_le_trong_5km_pct".
MK, WK = ma_so(MAIN_KM), ma_so(WHITE_KM)  # ngưỡng chính, ngưỡng vùng trắng viết trong tên cột
MP, MLOM = ma_so(TIME_MIN), ma_so(TIME_LOM_MIN)  # ngưỡng thời gian viết trong tên cột
CK, CW = f"{chu_so(MAIN_KM)} km", f"{chu_so(WHITE_KM)} km"  # nhãn "3 km", "5 km" trong bảng và hình
CP, CLOM = f"{chu_so(TIME_MIN)} phút", f"{chu_so(TIME_LOM_MIN)} phút"  # nhãn "15 phút", "20 phút"
CACH_CHON = (f"mục tiêu {chu_so(MUC_TIEU_PCT)}% dân" if MUC_TIEU_PCT else f"tổng số {TONG_SO_TRAM} trạm" if TONG_SO_TRAM  # cách người dùng chọn số điểm thêm
             else f"thêm tối đa {KMAX} điểm")  # (tiếp) cách A khi không nhập mục tiêu
COT_MOC = [f"ty_le_trong_{ma_so(km)}km_pct" for km in THRESH_KM]  # % dân trong từng mốc khoảng cách
COT_TRONG = f"ty_le_trong_{MK}km_pct"  # % dân trong ngưỡng chính (KPI chính)
COT_TRONG_60 = f"ty_le_60_trong_{MK}km_pct"  # % dân 60+ trong ngưỡng chính
COT_DUONG = f"ty_le_trong_{MK}km_mang_duong_pct"  # % dân trong ngưỡng chính tính theo mạng đường
COT_DUONG_W = f"ty_le_trong_{WK}km_mang_duong_pct"  # % dân trong ngưỡng vùng trắng tính theo mạng đường
COT_PHUT = f"ty_le_toi_tram_{MP}_phut_pct"  # % dân tới trạm trong thời gian đạt
COT_LOM, COT_DAN_LOM = f"ty_le_tren_{MLOM}_phut_pct", f"dan_tren_{MLOM}_phut"  # %, số dân cần lâu hơn ngưỡng vùng lõm
COT_XA, COT_XA_60 = f"dan_tren_{WK}km", f"dan_60_tren_{WK}km"  # dân, dân 60+ ở vùng trắng
COT_CSKCB, COT_CSKCB_DUONG = f"ty_le_trong_{MK}km_cskcb_pct", f"ty_le_trong_{MK}km_cskcb_duong_pct"  # % dân trong ngưỡng chính tới CSKCB
COT_CSKCB_GOP, CG = f"cskcb_{ma_so(GOP_BAN_KINH_KM)}km", f"{chu_so(GOP_BAN_KINH_KM)} km"  # số CSKCB trong bán kính gộp trạm: tên cột, nhãn (mặc định 2 km)
COT_LECH_HEP = f"trong_{ma_so(POP_TOL_CANH_BAO_PCT)}pct"  # lệch tổng dân trong mức cảnh báo (mặc định trong_3pct)
COT_LECH_A11 = f"trong_{ma_so(POP_TOL_A11_PCT)}pct_A11"  # lệch tổng dân trong mức chấp nhận A11 (mặc định trong_20pct_A11)
COT_DOI = f"giu_lai_khi_doi_{ma_so(KS_DOI_M)}m_pct"  # khảo sát: phần lợi ích còn giữ khi dời điểm (mặc định 300 m)
COT_KHU = f"dan_trong_{ma_so(KS_KHU_DAN_M)}m"  # khảo sát: dân chưa được phủ quanh tâm khu dân (mặc định 500 m)


def khong_trung(ds) -> list:  # bỏ tên lặp, giữ thứ tự (hai ngưỡng bằng nhau thì hai cột trùng tên, chỉ cần một)
    return list(dict.fromkeys(ds))  # khoá của từ điển không lặp


# ============================== 3. HÀM TIỆN ÍCH ==============================
def now_utc() -> str:  # trả về giờ hiện tại theo giờ quốc tế (UTC) dạng chuỗi
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # ví dụ "2026-11-26T14:03:28Z"


NGAY = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")  # hôm nay (UTC) dạng YYYY-MM-DD, dùng làm "ingestion_date" của Bronze


def get_logger(name: str) -> logging.Logger:  # tạo bộ ghi log: in ra màn hình VÀ ghi vào logs/<tên>_<giờ>.log
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")  # dấu thời gian để mỗi lần chạy có file log riêng
    lg = logging.getLogger(name)  # lấy (hoặc tạo) logger theo tên
    lg.setLevel(logging.INFO)  # ghi từ mức INFO trở lên (INFO, WARNING, ERROR)
    lg.handlers.clear()  # xoá handler cũ để không in trùng khi gọi lại
    lg.propagate = False  # không chuyển log lên logger gốc (tránh in hai lần)
    fmt = logging.Formatter("[%(asctime)s] %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S")  # mẫu mỗi dòng log
    fh = logging.FileHandler(LOGS / f"{name}_{ts}.log", encoding="utf-8")  # handler ghi ra file
    fh.setFormatter(fmt)  # áp mẫu cho handler file
    sh = logging.StreamHandler(sys.stdout)  # handler in ra màn hình
    sh.setFormatter(fmt)  # áp mẫu cho handler màn hình
    lg.addHandler(fh)  # gắn handler file
    lg.addHandler(sh)  # gắn handler màn hình
    return lg  # trả logger cho script dùng


def sha256(path: Path) -> str:  # tính mã băm SHA-256 của một file (đổi 1 byte thì mã đổi hoàn toàn)
    h = hashlib.sha256()  # tạo bộ băm rỗng
    with open(path, "rb") as f:  # mở file ở chế độ nhị phân
        for chunk in iter(lambda: f.read(1 << 20), b""):  # đọc từng khúc 1 MB cho tới hết file
            h.update(chunk)  # đưa khúc vào bộ băm
    return h.hexdigest()  # trả mã băm dạng chuỗi hex 64 ký tự


def register(path: Path, script: str, rows: int | None = None, note: str = "") -> None:  # ghi/cập nhật một dòng trong run_manifest.csv
    path = Path(path)  # bảo đảm là đối tượng Path
    rel = str(path.relative_to(ROOT))  # đường dẫn tương đối so với gốc dự án (dễ đọc, không lộ tên máy)
    rec = {"file": rel, "rows": "" if rows is None else rows, "bytes": path.stat().st_size,  # thông tin file
           "sha256": sha256(path), "script": script, "created_utc": now_utc(), "note": note}  # (tiếp) băm, nguồn, giờ, ghi chú
    recs = []  # danh sách các dòng cũ của sổ
    if RUN_MANIFEST.exists():  # nếu sổ đã có
        with open(RUN_MANIFEST, newline="", encoding="utf-8") as f:  # mở sổ để đọc
            recs = [r for r in csv.DictReader(f) if r["file"] != rel]  # giữ mọi dòng trừ dòng của chính file này (sẽ thay)
    recs.append(rec)  # thêm dòng mới
    with open(RUN_MANIFEST, "w", newline="", encoding="utf-8") as f:  # mở sổ để ghi đè
        w = csv.DictWriter(f, fieldnames=list(rec.keys()))  # bộ ghi CSV theo tên cột
        w.writeheader()  # ghi dòng tiêu đề
        w.writerows(recs)  # ghi mọi dòng


def doc(ten: str):  # đọc một bảng kết quả CSV trong outputs/tables, chỉ cần tên file
    import pandas as pd  # nhập tại chỗ để file này nhẹ khi chỉ cần đường dẫn
    return pd.read_csv(bang(ten), encoding="utf-8-sig")  # hàm bang() tìm đúng thư mục nội dung; utf-8-sig là mã mà Excel đọc được tiếng Việt


def so_vn(v, so_le: int | None = None) -> str:  # viết số kiểu Việt Nam: 1177774.0 -> "1.177.774"; 98.69 -> "98,69"
    if so_le is None:  # không chỉ định số chữ số thập phân
        so_le = len(f"{float(v):.6f}".rstrip("0").split(".")[1])  # giữ số chữ số thập phân thật sự có (tối đa 6)
    return f"{float(v):,.{so_le}f}".replace(",", "_").replace(".", ",").replace("_", ".")  # đổi chỗ dấu phẩy và dấu chấm


def save_csv(df, path: Path, script: str, note: str = "") -> None:  # ghi một bảng pandas ra CSV và đăng ký vào sổ
    path = Path(path)  # bảo đảm là Path
    path.parent.mkdir(parents=True, exist_ok=True)  # tạo thư mục cha nếu chưa có
    df.to_csv(path, index=False, encoding="utf-8-sig")  # ghi CSV; "utf-8-sig" để Excel đọc đúng tiếng Việt
    register(path, script, rows=len(df), note=note)  # đăng ký vào run_manifest.csv


# ============================== 3b. CẤU HÌNH ĐANG DÙNG SO VỚI CẤU HÌNH GỐC ==============================
EXCEL_DAU_VAO = {  # file Excel người dùng có thể sửa: (bảng Bronze, dòng tiêu đề, số cột dự án đọc, mã nội dung lúc chốt 19/11/2026, mô tả)
    "location-tyt.xlsx": ("tyt_raw", None, 3, "8504f8328bec", "File toạ độ trạm y tế (mã nội dung)"),  # toạ độ trạm y tế, không có dòng tiêu đề
    "danh-sach-cskcb.xlsx": ("cskcb_raw", 0, 9, "7a81bf1b906c", "File danh sách CSKCB (mã nội dung)"),  # danh sách cơ sở khám chữa bệnh
}  # hết bảng file Excel


def ma_noi_dung(f: str, trong_bronze: bool = False) -> str:  # mã 12 ký tự của nội dung một file Excel: chỉ đổi khi có ô đổi giá trị, không đổi nếu chỉ mở ra lưu lại
    import pandas as pd  # nhập tại chỗ để file này nhẹ khi chỉ cần đường dẫn
    bang_bronze, dong_tieu_de, so_cot, _, _ = EXCEL_DAU_VAO[f]  # cách đọc file này
    if trong_bronze:  # bản sao mà bước 1b đã nạp (Spark đọc bản này)
        x = pd.read_csv(bronze_moi_nhat("co_so_y_te") / f"{bang_bronze}.csv", dtype=str).iloc[:, 1:]  # bỏ cột dong_excel do 1b thêm
    else:  # file người dùng sửa trong data/raw
        x = pd.read_excel(RAW / f, header=dong_tieu_de, dtype=str)  # mọi ô là chuỗi, giống bước 1b
        x = x.loc[:, [not str(c).startswith("Unnamed") for c in x.columns]].iloc[:, :so_cot]  # bỏ cột không tên, chỉ giữ các cột dự án đọc
    o = x.dropna(how="all").fillna("").values.tolist()  # bỏ dòng trống; ô trống -> chuỗi rỗng
    return hashlib.sha256(json.dumps(o).encode()).hexdigest()[:12]  # băm nội dung, lấy 12 ký tự đầu


def chu_gia_tri(v) -> str:  # viết một giá trị tham số thành chữ: [2, 3, 5] -> "2; 3; 5", 3.0 -> "3", mã file giữ nguyên
    return v if isinstance(v, str) else "; ".join(f"{x:g}" for x in (v if isinstance(v, list) else [v]))  # số bỏ phần thập phân thừa


def cau_hinh() -> list:  # mỗi tham số và file đầu vào một dòng: giá trị đang dùng, giá trị gốc, có đổi không
    muc = [(k, mo_ta, chu_gia_tri(TS[k]), chu_gia_tri(goc)) for k, (goc, _, _, mo_ta) in THAM_SO.items()]  # các tham số: tên, mô tả, đang dùng, gốc
    muc += [(f, mo_ta, ma_noi_dung(f), goc) for f, (_, _, _, goc, mo_ta) in EXCEL_DAU_VAO.items()]  # các file Excel đầu vào
    return [dict(tham_so=ten, mo_ta=mo_ta, gia_tri=dang, mac_dinh=goc, da_doi=dang != goc) for ten, mo_ta, dang, goc in muc]  # mỗi mục một dòng


def khac_goc() -> list:  # những thay đổi làm kết quả Spark khác bộ số 19/11/2026 (rỗng = đang dùng đúng cấu hình gốc)
    khac = [r for r in cau_hinh() if r["da_doi"] and (r["tham_so"] in EXCEL_DAU_VAO or THAM_SO[r["tham_so"]][2])]  # chỉ mục làm đổi các số đem so
    return [f"đã sửa file {r['tham_so']}" if r["tham_so"] in EXCEL_DAU_VAO else f"{r['mo_ta']}: {r['mac_dinh']} → {r['gia_tri']}" for r in khac]  # câu mô tả


def doi_chua_chay_lai() -> list:  # mọi tham số, file Excel đầu vào đã đổi sau lần chạy Spark gần nhất (bảng đang có là của cấu hình cũ)
    p = bang("tham_so_da_dung.csv")  # cấu hình của lần chạy Spark gần nhất (do b5_ghi.py ghi)
    cu = {}  # giá trị lúc chạy Spark
    if p.exists():  # đã có bảng
        with open(p, newline="", encoding="utf-8-sig") as f:  # mở bảng
            cu = {r["tham_so"]: r["gia_tri"] for r in csv.DictReader(f)}  # tên tham số -> giá trị
    hien = cau_hinh()  # cấu hình đang dùng (đọc file Excel một lần)
    mac_dinh = {r["tham_so"]: r["mac_dinh"] for r in hien if r["tham_so"] in THAM_SO}  # tham số mới chưa có trong bảng của bản code cũ = lúc đó dùng mặc định
    return [r["mo_ta"] for r in hien if cu.get(r["tham_so"], mac_dinh.get(r["tham_so"])) != r["gia_tri"]]  # khác nhau


def dung_neu_chua_chay_lai() -> None:  # các bước báo cáo gọi đầu tiên: dừng nếu bảng đang có là của cấu hình cũ
    if doi := doi_chua_chay_lai():  # có thay đổi chưa được tính lại
        raise SystemExit("CAN CHAY LAI TOAN BO (Cmd+Shift+B), vi da doi sau lan chay Spark gan nhat: " + "; ".join(doi))  # dừng, nêu lý do


def dung_neu_bronze_cu() -> None:  # Spark gọi đầu tiên: Spark chỉ đọc Bronze, nên sửa file Excel mà chưa chạy lại bước 1b thì số vẫn là của bản cũ
    if cu := [f for f in EXCEL_DAU_VAO if ma_noi_dung(f) != ma_noi_dung(f, trong_bronze=True)]:  # file đã sửa nhưng chưa nạp lại
        raise SystemExit("CAN CHAY LAI TOAN BO (Cmd+Shift+B): da sua " + ", ".join(cu) + " trong data/raw nhung chua nap lai vao Bronze")  # dừng


def khao_sat_da_sua() -> bool:  # file Excel khảo sát đã được sửa sau lần diem_khao_sat.py tính gần nhất (mã SHA-256 khác mã trong sổ)
    if not (FILE_KHAO_SAT.exists() and RUN_MANIFEST.exists()):  # chưa có file hoặc chưa có sổ
        return False  # chưa có gì để so
    with open(RUN_MANIFEST, newline="", encoding="utf-8") as f:  # mở sổ
        ma = {r["file"]: r["sha256"] for r in csv.DictReader(f)}  # file -> mã lúc tính
    return ma.get(str(FILE_KHAO_SAT.relative_to(ROOT))) != sha256(FILE_KHAO_SAT)  # khác nhau = chưa tính lại


# ============================== 4. CHUẨN HOÁ TÊN ĐỊA DANH ==============================
_TONE_FIX = {  # đưa dấu thanh về cùng một kiểu đặt dấu (ví dụ "hoà" và "hòa" là cùng một chữ)
    "oà": "òa", "oá": "óa", "oả": "ỏa", "oã": "õa", "oạ": "ọa",  # nhóm "oa"
    "oè": "òe", "oé": "óe", "oẻ": "ỏe", "oẽ": "õe", "oẹ": "ọe",  # nhóm "oe"
    "uỳ": "ùy", "uý": "úy", "uỷ": "ủy", "uỹ": "ũy", "uỵ": "ụy",  # nhóm "uy"
}  # hết bảng
_PREFIX = re.compile(r"^(phường|phuong|xã|xa|thị trấn|thi tran|p\.|x\.)\s+")  # tiền tố cần bỏ ở đầu tên
_ROMAN = {"1": "i", "2": "ii", "3": "iii"}  # số Ả Rập cuối tên đổi sang số La Mã ("Hải Châu 1" = "Hải Châu I")


def norm_name(s) -> str:  # chuẩn hoá tên xã/phường để so khớp: chữ thường, bỏ tiền tố, thống nhất dấu
    if s is None:  # giá trị rỗng
        return ""  # trả chuỗi rỗng
    s = unicodedata.normalize("NFC", str(s)).lower().strip()  # chuẩn mã Unicode dạng dựng sẵn, chữ thường, bỏ khoảng trắng đầu cuối
    for a, b in _TONE_FIX.items():  # duyệt từng cặp kiểu đặt dấu
        s = s.replace(a, b)  # thay về kiểu thống nhất
    s = re.sub(r"\s+", " ", s)  # gộp nhiều khoảng trắng liên tiếp thành một
    s = _PREFIX.sub("", s)  # bỏ tiền tố "phường", "xã"...
    s = re.sub(r"\b([123])$", lambda m: _ROMAN[m.group(1)], s)  # "hải châu 1" -> "hải châu i"
    return s.strip()  # bỏ khoảng trắng thừa và trả kết quả


def ty_le_pct(trong_so, dieu_kien) -> float:  # % trọng số (thường là số dân) thoả điều kiện, ví dụ ty_le_pct(dan, kc <= 3000)
    return 100 * trong_so[dieu_kien].sum() / trong_so.sum()  # tổng trọng số thoả điều kiện / tổng trọng số x 100


def wquantile(values, weights, q: float) -> float:  # phân vị có trọng số: giá trị nhỏ nhất mà luỹ kế trọng số >= q
    import numpy as np  # nhập numpy tại chỗ (để file này nhẹ khi chỉ cần đường dẫn)
    v = np.asarray(values, float)  # mảng giá trị (ví dụ khoảng cách)
    w = np.asarray(weights, float)  # mảng trọng số (ví dụ số dân của ô)
    m = np.isfinite(v) & (w > 0)  # chỉ giữ giá trị hữu hạn có trọng số dương
    v, w = v[m], w[m]  # lọc theo mặt nạ
    if len(v) == 0:  # không còn gì để tính
        return float("nan")  # trả "không phải số"
    o = np.argsort(v, kind="stable")  # thứ tự sắp xếp giá trị tăng dần
    v, w = v[o], w[o]  # sắp xếp cả giá trị và trọng số
    cw = np.cumsum(w)  # trọng số cộng dồn
    return float(v[np.searchsorted(cw, q * cw[-1])])  # vị trí đầu tiên mà cộng dồn >= q * tổng


def bronze_moi_nhat(nguon: str) -> Path:  # thư mục Bronze của lần nạp MỚI NHẤT của một nguồn (Bronze chỉ thêm, không sửa)
    goc = BRONZE / f"source_system={nguon}"  # thư mục của nguồn
    ngay = sorted(p for p in goc.glob("ingestion_date=*") if p.is_dir())  # các lần nạp, sắp theo ngày tăng dần
    if not ngay:  # chưa nạp lần nào
        raise FileNotFoundError(f"Chua co Bronze cho nguon '{nguon}' - chay 1b_chuyen_doi_bronze.py / 1c_tra_cuu_khong_gian.py truoc")  # báo lỗi rõ ràng
    return ngay[-1]  # lần nạp mới nhất


def set_java_home() -> None:  # Spark cần Java; nếu chưa đặt JAVA_HOME thì tìm Java 17 do Homebrew cài
    if os.environ.get("JAVA_HOME"):  # đã có JAVA_HOME (ví dụ trong container Docker)
        return  # không làm gì
    for cand in ("/opt/homebrew/opt/openjdk@17", "/usr/local/opt/openjdk@17"):  # đường dẫn Homebrew trên máy Apple Silicon và Intel
        if Path(cand, "bin", "java").exists():  # nếu có file java ở đó
            os.environ["JAVA_HOME"] = cand  # đặt JAVA_HOME cho tiến trình này
            os.environ["PATH"] = f"{cand}/bin" + os.pathsep + os.environ.get("PATH", "")  # đưa java lên đầu PATH
            return  # xong
