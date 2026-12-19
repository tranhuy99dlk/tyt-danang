# -*- coding: utf-8 -*-
"""ĐIỂM KHẢO SÁT THỰC ĐỊA – gợi ý nơi tới khảo sát, nhận toạ độ thực địa người dùng nhập, rồi tính lại độ phủ.

VÒNG LÀM VIỆC
  1. Chạy dự án: file này ghi data/khao_sat/diem_khao_sat.xlsx, gồm vị trí gợi ý và các Ô VÀNG để trống.
  2. Đi khảo sát rồi nhập vào ô vàng: toạ độ thực địa, kết quả Chọn / Loại, ghi chú. Lưu và ĐÓNG file Excel.
  3. Chạy lại dự án: vị trí thực địa thay cho vị trí gợi ý trong bảng độ phủ, hình h7, h9 và bản đồ KML.
  Phần đã nhập luôn được giữ lại, kể cả khi đổi ngưỡng làm danh sách gợi ý thay đổi; trước mỗi lần ghi lại, bản cũ được chép vào logs/.
  Ghi chú có thể chứa tên người, số điện thoại nên CHỈ nằm trong file Excel, không đưa vào bảng CSV hay bản đồ KML.

VỊ TRÍ GỢI Ý TÍNH THẾ NÀO
  Điểm trong greedy_sites.csv là TÂM MỘT Ô 100 m, được chọn vì phủ thêm nhiều dân nhất (A10). Mô hình không xét độ dốc, độ cao
  hay đường đi, nên có điểm khó tới. File này KHÔNG đổi kết quả mô hình, chỉ lấy KS_SO_DIEM điểm đầu (mặc định 5; nhập mục tiêu
  % dân hoặc tổng số trạm thì lấy mọi điểm đề xuất) rồi:
  1. Ô tới được (A19): có dân, không quá dốc, không quá cao, sát đường (ba ngưỡng trong tham_so.toml).
  2. Điểm mô hình nằm trên ô tới được thì giữ. Không thì thay bằng ô tới được gần đó giữ lại nhiều dân phủ thêm nhất.
  3. Kèm khu dân chưa được phủ đông nhất, đường có tên gần nhất, trạm hiện có gần nhất và link Google Maps.

Đầu vào : outputs/tables/ (greedy_sites, dan_cu_luoi_100m, tiep_can_luoi_100m, tram_y_te_56), data/raw/osm/roads_current.json,
          Bronze tra_cuu_khong_gian (đồ thị đường, ranh giới xã), data/khao_sat/diem_khao_sat.xlsx (phần người dùng nhập)
Đầu ra  : data/khao_sat/diem_khao_sat.xlsx; outputs/tables/5_khuyen_nghi/ diem_khao_sat.csv, diem_khao_sat.kml, do_phu_khao_sat.csv
#Truthmode: dân số là ước tính WorldPop; CHƯA xét quỹ đất, quy hoạch, ngập lụt, quyền ra vào -> phải xác nhận tại chỗ.
Chạy: python scripts/3_bao_cao/diem_khao_sat.py   (chay_toan_bo.sh tự chạy, sau Spark và trước bao_cao.py)

Đọc file này: hàm `main` ở CUỐI file là mục lục.
"""
import json  # đọc dữ liệu đường OSM, ranh giới xã
import re  # biểu thức chính quy để đọc ô toạ độ
import shutil  # chép bản cũ của file Excel trước khi ghi lại
import unicodedata  # đưa chữ tiếng Việt có dấu về cùng một dạng mã
from xml.sax.saxutils import escape  # đổi ký tự đặc biệt (&, <, >) cho đúng cú pháp KML

import numpy as np  # tính toán mảng
import openpyxl  # ghi file Excel có màu, danh sách chọn, đường link
import pandas as pd  # bảng dữ liệu
from openpyxl.styles import Alignment, Font, PatternFill, Protection  # canh chữ, kiểu chữ, màu nền, khoá ô Excel
from openpyxl.worksheet.datavalidation import DataValidation  # danh sách chọn "Chọn / Loại" trong ô Excel
from scipy.spatial import cKDTree  # tìm nhanh các ô nằm trong một bán kính

import sys  # danh sách thư mục Python tìm module
from pathlib import Path  # làm việc với đường dẫn
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "2_spark_5_buoc"))  # thêm thư mục Spark để dùng lại lớp DoThi (Dijkstra)
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chung"))  # thêm scripts/chung/ để import được common.py, hinh_hoc.py
from common import (bang, LOGS, RAW, ROOT, FILE_KHAO_SAT, BBOX, BASE_YEAR, THRESH_KM, MAIN_M, WHITE_M, TIME_MIN, CK, MK,  # tham số, ngưỡng
                    KS_SO_DIEM, KS_DOC_DO, KS_CAO_M, KS_DUONG_M, KS_DOI_M, KS_KHU_DAN_M,  # (tiếp) tham số khảo sát (A19)
                    XY, COT_MOC, COT_TRONG, COT_DUONG, COT_PHUT, COT_XA, COT_DOI, COT_KHU,  # (tiếp) tên cột (đi theo tham_so.toml)
                    bronze_moi_nhat, chu_so, doc, dung_neu_chua_chay_lai, get_logger, now_utc, register, save_csv, ty_le_pct, wquantile)  # (tiếp) hàm tiện ích
from hinh_hoc import cac_vong, trong_da_giac, utm49n  # vòng toạ độ của đa giác, điểm trong đa giác, đổi toạ độ sang mét
from b3_bien_doi import DI_BO, DoThi  # tốc độ đi bộ; đồ thị đường và thuật toán đường đi ngắn nhất (dùng chung với Bước 3)

S = "diem_khao_sat"  # tên bước, dùng cho log và sổ run_manifest
log = get_logger(S)  # bộ ghi log
P = f"pop_{BASE_YEAR}"  # tên cột dân năm hiện trạng trong bảng lưới 100 m
COT_LUY = f"ty_le_{MK}km_luy_ke_pct"  # tên cột đi theo ngưỡng chính: % dân được phủ khi thêm lần lượt từng điểm
COT_GOI_Y = ["thu_tu", "xa", "quan_huyen", "lat", "lon", "loai_diem", "ly_do_thay", "cach_diem_mo_hinh_m", "dan_phu_them",  # các cột phần gợi ý
             "giu_lai_pct", COT_DOI, COT_LUY, "do_cao_m", "do_doc_do", "duong_gan_nhat", "cach_duong_m", "tram_gan_nhat", "cach_tram_m",  # (tiếp)
             "phut_xe_may_toi_tram", "lat_khu_dan", "lon_khu_dan", COT_KHU, "cell_id", "google_maps", "google_maps_khu_dan", "ma_o_mo_hinh"]  # (tiếp)
COT_THUC_DIA = ["toa_do_thuc_dia", "ket_qua_khao_sat", "trang_thai", "luu_y", "lat_dung", "lon_dung", "xa_dung", "cach_goi_y_m",  # phần thực địa
                "dan_phu_them_dung", "google_maps_dung"]  # (tiếp) không có ghi chú: ghi chú chỉ nằm trong Excel
COT_NHAP = {"toa_do_thuc_dia": "TOẠ ĐỘ THỰC ĐỊA (nhập)", "ket_qua_khao_sat": "KẾT QUẢ (Chọn / Loại)", "ghi_chu_khao_sat": "GHI CHÚ"}  # 3 cột ô vàng
COT_EXCEL = {"thu_tu": "Điểm", "xa": "Xã / phường", "goi_y": "Vị trí gợi ý", "khu_dan": "Khu dân cần hỏi", **COT_NHAP,  # tên trong code -> tiêu đề Excel
             "trang_thai": "Tình trạng", "dan_phu_them_dung": "Dân phủ thêm", "cach_goi_y_m": "Cách gợi ý (m)", "ma_o_mo_hinh": "Mã ô (không sửa)"}  # (tiếp)
DONG_TIEU_DE, DONG_TRONG = 3, 10  # dòng tiêu đề của bảng trong Excel; số dòng trống để người dùng tự thêm điểm
MAU_TINH_TRANG = {"thực địa": "C6EFCE", "đã loại": "D9D9D9", "LỖI NHẬP": "FFC7CE"}  # màu ô tình trạng: xanh lá, xám, đỏ


# ======================= ĐỌC DỮ LIỆU =======================
def doc_luoi():  # lưới 100 m: dân, địa hình, khoảng cách tới trạm, nút đường, toạ độ mét; thêm cột toi_duoc (A19)
    g = doc("dan_cu_luoi_100m.csv")[["cell_id", "lon", "lat", "ten_day_du", "quan_huyen", P, "elev_m", "slope_deg"]]  # dân, địa hình
    t = doc("tiep_can_luoi_100m.csv")[["cell_id", "tram_gan_nhat", "net_time_min", "snap_cell_m"]]  # trạm gần nhất, thời gian, đường
    n = pd.read_csv(bronze_moi_nhat("tra_cuu_khong_gian") / "o_luoi_100m.csv", usecols=["cell_id", *XY, "nut_duong", "kc_ra_duong_m"])  # toạ độ mét, nút đường
    g = g.merge(t, on="cell_id").merge(n, on="cell_id")  # nối ba bảng theo mã ô
    g["dist_m"] = cKDTree(doc("tram_y_te_56.csv")[XY].values).query(g[XY].values)[0]  # tới trạm gần nhất, không làm tròn để khớp đúng số của Spark
    g["toi_duoc"] = (g.slope_deg <= KS_DOC_DO) & (g.elev_m <= KS_CAO_M) & (g.snap_cell_m <= KS_DUONG_M)  # quy tắc A19
    return g  # mỗi dòng một ô có dân


def doc_duong():  # các đoạn đường OSM có tên, trừ cao tốc (không dừng, không rẽ vào được): điểm đầu, điểm cuối, tên
    dau, cuoi, ten = [], [], []  # toạ độ hai đầu và tên của từng đoạn thẳng
    with open(RAW / "osm" / "roads_current.json", encoding="utf-8") as f:  # mở file đường OSM đã tải ở bước 1a
        cac_duong = json.load(f)["elements"]  # danh sách đường
    for w in cac_duong:  # từng đường
        ten_duong = w["tags"].get("name") or w["tags"].get("ref")  # tên đường, hoặc số hiệu nếu không có tên
        if not ten_duong or w["tags"]["highway"].startswith("motorway"):  # đường không tên hoặc cao tốc
            continue  # bỏ qua
        x, y = utm49n([d["lon"] for d in w["geometry"]], [d["lat"] for d in w["geometry"]])  # các đỉnh của đường, đổi sang mét
        dinh = np.column_stack([x, y])  # mỗi dòng một đỉnh
        dau.append(dinh[:-1])  # điểm đầu của từng đoạn
        cuoi.append(dinh[1:])  # điểm cuối của từng đoạn
        ten += [ten_duong] * (len(dinh) - 1)  # tên lặp lại cho mỗi đoạn
    return np.vstack(dau), np.vstack(cuoi), ten  # ba danh sách cùng thứ tự


# ======================= CÁC PHÉP TÍNH NHỎ =======================
def khoang_cach(g, o):  # khoảng cách chim bay (m) từ mọi ô tới ô o
    return np.hypot(g.x_m - o.x_m, g.y_m - o.y_m)  # cạnh huyền của tam giác vuông


def dan_phu_them(g, chua, tam):  # với mỗi tâm: số dân CHƯA được phủ nằm trong bán kính phủ quanh tâm đó
    dan = g.loc[chua, P].values  # dân của các ô chưa được phủ
    cay = cKDTree(g.loc[chua, XY].values)  # cây tìm láng giềng của các ô đó
    return np.array([dan[o].sum() for o in cay.query_ball_point(tam, MAIN_M)])  # cộng dân trong bán kính phủ quanh từng tâm


def duong_gan_nhat(o, duong):  # tên đường gần ô o nhất và khoảng cách từ ô tới đường (m)
    dau, cuoi, ten = duong  # hai đầu và tên các đoạn đường
    p = np.array([o.x_m, o.y_m])  # toạ độ ô
    v = cuoi - dau  # hướng của từng đoạn
    t = ((p - dau) * v).sum(axis=1) / np.maximum((v ** 2).sum(axis=1), 1e-9)  # hình chiếu của p lên đoạn (0 = đầu, 1 = cuối)
    kc = np.hypot(*(dau + np.clip(t, 0, 1)[:, None] * v - p).T)  # khoảng cách từ p tới từng đoạn
    j = kc.argmin()  # đoạn gần nhất
    return ten[j], round(kc[j])  # tên đường, khoảng cách


def ly_do_thay(o):  # vì sao phải thay điểm mô hình; rỗng nếu tới được
    kiem = [(o.slope_deg > KS_DOC_DO, f"dốc {o.slope_deg:.0f}°"), (o.elev_m > KS_CAO_M, f"cao {o.elev_m:.0f} m"),  # địa hình
            (o.snap_cell_m > KS_DUONG_M, f"cách đường {o.snap_cell_m:.0f} m")]  # đường đi
    return "; ".join(chu for vuot, chu in kiem if vuot)  # chỉ ghi các điều kiện bị vượt


def chon_diem(g, chua, mo_hinh):  # ô nên tới khảo sát: giữ điểm mô hình nếu tới được, không thì tìm ô thay thế (A19)
    if mo_hinh.toi_duoc:  # điểm mô hình tới được
        return mo_hinh  # giữ nguyên
    kc = khoang_cach(g, mo_hinh)  # khoảng cách từ mọi ô tới điểm mô hình
    uv = g[g.toi_duoc & (kc <= MAIN_M)]  # các ô tới được trong bán kính phủ
    uv = uv.assign(dan=dan_phu_them(g, chua, uv[XY].values).round(), kc=kc)  # dân phủ thêm nếu đặt ở ô đó; khoảng cách dời
    if not (uv.dan > 0).any():  # không có ô nào tới được mà phủ thêm được người
        return mo_hinh  # giữ điểm mô hình (cột ly_do_thay vẫn ghi vì sao khó tới)
    return g.loc[uv.sort_values(["dan", "kc"], ascending=[False, True]).index[0]]  # nhiều dân nhất; bằng nhau thì gần hơn


def khu_dan_dong_nhat(g, duoc_phu):  # trong các ô được phủ thêm: nơi có nhiều dân nhất trong bán kính 500 m
    o = g[duoc_phu]  # các ô được phủ thêm
    gan = cKDTree(o[XY].values).query_ball_point(o[XY].values, KS_KHU_DAN_M)  # các ô trong 500 m quanh từng ô
    dan = np.array([o[P].values[i].sum() for i in gan])  # dân quanh từng ô
    return o.iloc[dan.argmax()], round(dan.max())  # ô ở giữa khu đông nhất, số dân quanh nó


def chu_toa_do(lat, lon):  # viết toạ độ giống Google Maps: "15.98375, 108.10542" (vĩ độ trước, kinh độ sau)
    return f"{lat:.5f}, {lon:.5f}"  # 5 số lẻ, sai số khoảng 1 m


def link(lat, lon):  # link mở đúng vị trí trên Google Maps (điện thoại và máy tính)
    return f"https://www.google.com/maps/search/?api=1&query={lat:.5f},{lon:.5f}"  # cú pháp link chính thức của Google Maps


# ======================= 1. VỊ TRÍ GỢI Ý =======================
def bang_goi_y(g, sites, duong):  # một dòng cho mỗi điểm đề xuất: nơi nên tới khảo sát và thông tin đi kèm
    ten_tram = doc("tram_y_te_56.csv").set_index("ma_tram").ten_tram  # mã trạm -> tên trạm
    theo_ma = g.set_index("cell_id", drop=False)  # tra ô theo mã
    chua = g.dist_m > MAIN_M  # ô còn nằm ngoài ngưỡng chính của mọi trạm hiện có
    phu = ~chua  # ô đã được phủ, cộng dồn qua từng điểm khảo sát
    dong = []  # các dòng kết quả
    for r in sites.itertuples():  # từng điểm đề xuất, theo thứ tự của mô hình
        mh = theo_ma.loc[r.cell_id]  # ô của điểm mô hình
        dan_mh = dan_phu_them(g, chua, [mh[XY]])[0]  # dân phủ thêm tại điểm mô hình
        if abs(dan_mh - r.dan_moi_duoc_phu) > 1:  # tính lại không ra đúng số trong greedy_sites.csv
            raise ValueError(f"Diem {r.thu_tu}: {dan_mh:.0f} khac greedy_sites.csv ({r.dan_moi_duoc_phu}) - chay lai chay_spark.py")  # dừng
        ks = chon_diem(g, chua, mh)  # ô nên tới khảo sát
        kc = khoang_cach(g, ks)  # khoảng cách từ mọi ô tới điểm khảo sát
        duoc_phu = chua & (kc <= MAIN_M)  # các ô được phủ thêm nếu đặt trạm ở điểm khảo sát
        phu |= kc <= MAIN_M  # cộng dồn: mọi ô trong bán kính phủ của điểm khảo sát này
        dan_doi = dan_phu_them(g, chua, g.loc[kc <= KS_DOI_M, XY].values)  # dân phủ thêm nếu dời tới từng ô có dân trong 300 m
        khu, dan_khu = khu_dan_dong_nhat(g, duoc_phu)  # khu dân chưa được phủ đông nhất
        ten_duong, kc_duong = duong_gan_nhat(ks, duong)  # đường có tên gần điểm khảo sát
        dong.append(dict(thu_tu=r.thu_tu, xa=ks.ten_day_du, quan_huyen=ks.quan_huyen, lat=round(ks.lat, 5), lon=round(ks.lon, 5),  # vị trí
                         loai_diem="điểm mô hình" if ks.cell_id == mh.cell_id else "điểm thay thế", ly_do_thay=ly_do_thay(mh),  # loại
                         cach_diem_mo_hinh_m=round(np.hypot(ks.x_m - mh.x_m, ks.y_m - mh.y_m)), dan_phu_them=round(g.loc[duoc_phu, P].sum()),  # lợi ích
                         giu_lai_pct=round(100 * g.loc[duoc_phu, P].sum() / dan_mh, 1), **{COT_DOI: round(100 * dan_doi.min() / dan_mh, 1)},  # (tiếp)
                         **{COT_LUY: round(ty_le_pct(g[P], phu), 2)}, do_cao_m=round(ks.elev_m), do_doc_do=round(ks.slope_deg, 1),  # địa hình
                         duong_gan_nhat=ten_duong, cach_duong_m=kc_duong, tram_gan_nhat=ten_tram[ks.tram_gan_nhat],  # đường, trạm
                         cach_tram_m=round(ks.dist_m), phut_xe_may_toi_tram=round(ks.net_time_min, 1),  # (tiếp)
                         lat_khu_dan=round(khu.lat, 5), lon_khu_dan=round(khu.lon, 5), **{COT_KHU: dan_khu},  # khu dân cần hỏi
                         cell_id=ks.cell_id, google_maps=link(ks.lat, ks.lon), google_maps_khu_dan=link(khu.lat, khu.lon),  # mã ô, link
                         ma_o_mo_hinh=mh.cell_id))  # ô mô hình: khoá để ghép với phần người dùng đã nhập
        chua &= khoang_cach(g, mh) > MAIN_M  # như thuật toán tham lam: ô điểm này đã phủ thì không tính lại cho điểm sau
    return pd.DataFrame(dong, columns=COT_GOI_Y)  # bảng gợi ý (rỗng nếu mọi người đã được phủ)


# ======================= 2. PHẦN NGƯỜI KHẢO SÁT NHẬP =======================
def doc_o_vang():  # đọc phần đã nhập trong diem_khao_sat.xlsx; chưa có file hoặc chưa nhập gì thì trả bảng rỗng
    can = ["xa", "goi_y", *COT_NHAP, "ma_o_mo_hinh"]  # các cột cần đọc
    if not FILE_KHAO_SAT.exists():  # lần chạy đầu tiên
        return pd.DataFrame(columns=can)  # chưa có gì
    ten = FILE_KHAO_SAT.relative_to(ROOT)  # đường dẫn ngắn để in thông báo
    try:  # thử đọc file Excel
        x = pd.read_excel(FILE_KHAO_SAT, sheet_name=0, header=DONG_TIEU_DE - 1, dtype=str).fillna("")  # mọi ô là chữ, ô trống -> chuỗi rỗng
    except Exception as e:  # file hỏng hoặc đang bị khoá
        raise SystemExit(f"Khong doc duoc {ten} ({e}). Hay luu va dong file trong Excel roi chay lai.")  # dừng, không ghi đè
    x = x.rename(columns={tieu_de: cot for cot, tieu_de in COT_EXCEL.items()})  # tiêu đề Excel -> tên trong code
    if thieu := [COT_EXCEL.get(c, c) for c in can if c not in x]:  # cột bị xoá hoặc bị đổi tên
        raise SystemExit(f"{ten} thieu cot: {', '.join(thieu)}. Khoi phuc cot do (ban cu nam trong logs/) roi chay lai.")  # dừng, không ghi đè
    rieng = [c for c in x if c not in COT_EXCEL and (x[c] != "").any()]  # cột người dùng tự thêm: giữ lại trong Excel, không dùng để tính
    x = x[can + rieng].apply(lambda c: c.str.strip())  # bỏ khoảng trắng thừa
    dong_y = x.ket_qua_khao_sat.map(chu_thuong).isin(["chọn", "chon"]) & (x.toa_do_thuc_dia == "")  # ghi Chọn mà để trống toạ độ
    x.loc[dong_y, "toa_do_thuc_dia"] = x.loc[dong_y, "goi_y"]  # = đồng ý với vị trí gợi ý đang ghi trên cùng dòng
    x.loc[x.duplicated("ma_o_mo_hinh"), "ma_o_mo_hinh"] = ""  # chép một dòng gợi ý thành hai: dòng sau là điểm tự thêm
    da_nhap = (x[[*COT_NHAP, *rieng]] != "").any(axis=1) | ((x.ma_o_mo_hinh == "") & (x.xa != ""))  # dòng có nội dung người dùng gõ
    return x[da_nhap].reset_index(drop=True)  # chỉ các dòng đã nhập


def chu_thuong(chu):  # "Chọn " -> "chọn": chữ thường, dấu tiếng Việt về cùng một dạng mã, bỏ khoảng trắng hai đầu
    return unicodedata.normalize("NFC", chu).strip().lower()  # không dùng norm_name vì hàm đó đổi chỗ dấu ("loại" -> "lọai")


def doc_toa_do(chu):  # "15.98375, 108.10542" -> (vĩ độ, kinh độ, ""); đọc không được -> (None, None, lý do)
    so = re.fullmatch(r"\(?\s*(\d+\.\d{3,})\s*[,;]\s*(\d+\.\d{3,})\s*\)?", chu)  # hai số có ít nhất 3 số lẻ (sai số dưới khoảng 100 m)
    if not so:  # không đúng mẫu
        return None, None, "toạ độ không đọc được, cần dạng 15.98375, 108.10542 (dấu chấm thập phân, ít nhất 3 số lẻ)"  # lý do
    a, b = float(so[1]), float(so[2])  # hai số theo thứ tự người dùng viết
    if BBOX[1] <= a <= BBOX[3] and BBOX[0] <= b <= BBOX[2]:  # vĩ độ, kinh độ nằm trong hộp bao Đà Nẵng cũ
        return a, b, ""  # hợp lệ
    if BBOX[1] <= b <= BBOX[3] and BBOX[0] <= a <= BBOX[2]:  # đổi chỗ thì đúng
        return None, None, "viết ngược, cần vĩ độ (15–16) trước, kinh độ (107–108) sau"  # lý do
    return None, None, "toạ độ nằm ngoài Đà Nẵng cũ"  # lý do


def xet_dong(r):  # xét phần nhập của một điểm -> (tình trạng, vĩ độ đang dùng, kinh độ đang dùng, lưu ý)
    kq, co_goi_y = chu_thuong(r.ket_qua_khao_sat), pd.notna(r.lat)  # kết quả đã chọn; dòng này có vị trí gợi ý không
    goi_y = (r.lat, r.lon) if co_goi_y else (None, None)  # vị trí dùng tạm khi phần nhập có lỗi
    if kq in ("loại", "loai"):  # người khảo sát loại điểm này
        return "đã loại", None, None, ""  # không dùng vào phép tính
    if kq not in ("", "chọn", "chon"):  # gõ chữ khác
        return "LỖI NHẬP", *goi_y, f"kết quả '{r.ket_qua_khao_sat}' không hiểu được, chỉ dùng Chọn hoặc Loại"  # báo lỗi
    if r.toa_do_thuc_dia:  # có toạ độ thực địa
        lat, lon, loi = doc_toa_do(r.toa_do_thuc_dia)  # đọc toạ độ
        return ("LỖI NHẬP", *goi_y, loi) if loi else ("thực địa", lat, lon, "")  # đọc không được thì tạm dùng vị trí gợi ý
    if co_goi_y:  # chưa nhập gì
        return "chưa khảo sát", *goi_y, ""  # dùng vị trí gợi ý
    if r.ma_o_mo_hinh:  # gợi ý của lần chạy trước, mới có ghi chú, nay không còn trong danh sách
        return "không còn gợi ý", None, None, ""  # giữ dòng để không mất ghi chú, không dùng vào phép tính
    return "LỖI NHẬP", None, None, "điểm tự thêm phải có toạ độ thực địa"  # dòng tự thêm mà thiếu toạ độ


def ghep_khao_sat(goi_y, nhap):  # ghép phần đã nhập vào bảng gợi ý, xác định vị trí đang dùng của từng điểm
    co_goi_y = nhap.ma_o_mo_hinh.isin(goi_y.ma_o_mo_hinh)  # dòng nhập gắn với một điểm đang được gợi ý
    ks = goi_y.merge(nhap[co_goi_y].drop(columns=["xa", "goi_y"]), on="ma_o_mo_hinh", how="left")  # ghép theo MÃ Ô mô hình, không theo số thứ tự
    them = nhap[~co_goi_y].drop(columns="goi_y")  # điểm tự thêm, hoặc gợi ý cũ nay không còn trong danh sách
    if len(them):  # có dòng ngoài danh sách gợi ý
        loai = np.where(them.ma_o_mo_hinh == "", "điểm tự thêm", "gợi ý cũ")  # ghi rõ loại
        them = them.assign(loai_diem=loai, thu_tu=range(len(goi_y) + 1, len(goi_y) + len(them) + 1))  # đánh số tiếp theo
        ks = pd.concat([ks, them], ignore_index=True)  # giữ lại ở cuối bảng, không bao giờ làm mất phần đã nhập
    nhap_vao = [c for c in nhap if c not in ("xa", "goi_y")]  # các cột người dùng nhập
    ks[nhap_vao] = ks[nhap_vao].fillna("")  # điểm chưa nhập -> chuỗi rỗng
    xet = [xet_dong(r) for r in ks.itertuples()]  # xét từng điểm
    ks["trang_thai"], ks["luu_y"] = [x[0] for x in xet], [x[3] for x in xet]  # tình trạng, lưu ý
    ks["lat_dung"] = pd.array([x[1] for x in xet], dtype="Float64")  # vĩ độ đang dùng (trống = không dùng điểm này)
    ks["lon_dung"] = pd.array([x[2] for x in xet], dtype="Float64")  # kinh độ đang dùng
    return ks  # bảng đầy đủ


def xa_chua(lat, lon):  # tên xã và quận chứa một toạ độ, theo ranh giới 56 xã; không thuộc xã nào thì ghi "ngoài 56 xã"
    with open(bronze_moi_nhat("tra_cuu_khong_gian") / "ranh_gioi_56_xa.geojson", encoding="utf-8") as f:  # mở file ranh giới
        for x in json.load(f)["features"]:  # từng xã
            if trong_da_giac(lon, lat, cac_vong(x["geometry"])):  # toạ độ nằm trong xã này
                return x["properties"]["ten_day_du"], x["properties"]["quan_huyen"]  # tên xã, quận/huyện
    return "ngoài 56 xã", ""  # không thuộc xã nào


def xem_vi_tri_thuc_dia(ks):  # vị trí thực địa: thuộc xã nào, cách vị trí gợi ý bao xa; ghi lưu ý khi có dấu hiệu nhập nhầm
    ks["xa_dung"], ks["cach_goi_y_m"] = ks.xa, pd.array([pd.NA] * len(ks), dtype="Int64")  # mặc định: xã của vị trí gợi ý, chưa có khoảng cách
    for i, r in ks[ks.trang_thai == "thực địa"].iterrows():  # từng vị trí thực địa
        ten, quan = xa_chua(r.lat_dung, r.lon_dung)  # xã chứa vị trí này
        ks.loc[i, "xa_dung"] = ten  # xã của vị trí đang dùng
        if pd.isna(r.lat):  # điểm tự thêm hoặc gợi ý cũ: không có vị trí gợi ý để so
            ks.loc[i, ["xa", "quan_huyen"]] = [r.xa or ten, quan]  # giữ tên người dùng đã gõ; để trống thì điền tên xã
            continue  # sang điểm khác
        (x1, x2), (y1, y2) = utm49n([r.lon, r.lon_dung], [r.lat, r.lat_dung])  # vị trí gợi ý và vị trí thực địa, toạ độ mét
        cach = round(np.hypot(x2 - x1, y2 - y1))  # khoảng cách giữa hai vị trí
        ks.loc[i, "cach_goi_y_m"] = cach  # ghi vào bảng
        luu_y = [f"nằm ở {ten}"] * (ten != r.xa) + [f"cách gợi ý trên {CK}, xem lại toạ độ"] * (cach > MAIN_M)  # hai điều cần để ý
        ks.loc[i, "luu_y"] = "; ".join(luu_y)  # trống nếu không có gì
    return ks  # bảng thêm 2 cột


def dan_phu_vi_tri_dung(ks, g):  # dân phủ thêm của từng vị trí đang dùng: tính vị trí thực địa trước, rồi tới vị trí gợi ý chưa khảo sát
    vi_tri = np.full((len(ks), 2), np.nan)  # toạ độ mét của từng điểm (điểm không dùng để trống)
    co = ks.lat_dung.notna().values  # điểm đang dùng
    vi_tri[co] = np.column_stack(utm49n(ks.lon_dung[co].astype(float).values, ks.lat_dung[co].astype(float).values))  # đổi sang mét
    dan, chua = pd.Series(pd.NA, ks.index, dtype="Int64"), (g.dist_m > MAIN_M).values.copy()  # kết quả; ô chưa được trạm nào phủ
    for i in ks[co].sort_values("trang_thai", key=lambda t: t != "thực địa", kind="stable").index:  # thực địa trước, giữ thứ tự
        phu = chua & (np.hypot(g.x_m - vi_tri[i, 0], g.y_m - vi_tri[i, 1]).values <= MAIN_M)  # ô được điểm này phủ thêm
        dan[i] = round(g.loc[phu, P].sum())  # số dân phủ thêm, không tính lại phần điểm trước đã phủ
        chua &= ~phu  # các ô này đã được phủ
    ks["dan_phu_them_dung"] = dan  # thêm cột
    ks["google_maps_dung"] = ["" if pd.isna(a) else link(a, b) for a, b in zip(ks.lat_dung, ks.lon_dung)]  # link vị trí đang dùng
    for c in ("thu_tu", "cach_diem_mo_hinh_m", "dan_phu_them", "do_cao_m", "cach_duong_m", "cach_tram_m", COT_KHU):  # các cột số nguyên
        ks[c] = ks[c].astype("Int64")  # kiểu số nguyên cho phép ô trống (điểm tự thêm không có phần gợi ý)
    return ks, vi_tri  # bảng, toạ độ mét của vị trí đang dùng


# ======================= 3. FILE EXCEL CÓ Ô NHẬP =======================
def noi_dung_excel(ks, rieng):  # nội dung bảng trong Excel: dòng tiêu đề, các điểm, rồi các dòng trống để tự thêm điểm
    b = ks.assign(goi_y=[None if pd.isna(r.lat) else chu_toa_do(r.lat, r.lon) for r in ks.itertuples()],  # vị trí gợi ý
                  khu_dan=[None if pd.isna(r.lat) else chu_toa_do(r.lat_khu_dan, r.lon_khu_dan) for r in ks.itertuples()],  # khu dân cần hỏi
                  trang_thai=ks.trang_thai + ks.luu_y.map(lambda s: f": {s}" if s else ""))  # tình trạng kèm lưu ý
    dong = b[[*COT_EXCEL, *rieng]].astype(object).values.tolist()  # mỗi điểm một dòng, đúng thứ tự cột
    dong = [[None if pd.isna(v) or v == "" else v if isinstance(v, str) else int(v) for v in d] for d in dong]  # ô trống -> None, số -> số nguyên
    tieu_de = [*COT_EXCEL.values(), *[None if c.startswith("Unnamed") else c for c in rieng]]  # tiêu đề, kể cả cột người dùng tự thêm
    return [tieu_de, *dong, *[[None] * len(tieu_de)] * DONG_TRONG]  # cả bảng


def ghi_excel(ks, rieng):  # ghi diem_khao_sat.xlsx; chỉ ghi khi nội dung đổi, chép bản cũ vào logs/ trước, không ghi khi file đang mở
    bang_moi, ten = noi_dung_excel(ks, rieng), FILE_KHAO_SAT.relative_to(ROOT)  # nội dung cần có, đường dẫn ngắn
    wb = openpyxl.load_workbook(FILE_KHAO_SAT) if FILE_KHAO_SAT.exists() else openpyxl.Workbook()  # mở file cũ (giữ các trang khác) hoặc tạo mới
    cu = wb.worksheets[0]  # trang đầu
    if [[o.value for o in d] for d in cu.iter_rows(min_row=DONG_TIEU_DE, max_col=len(bang_moi[0]))] == bang_moi:  # nội dung không đổi
        return log.info("File nhap khao sat khong doi: %s", ten)  # giữ nguyên file
    if (FILE_KHAO_SAT.parent / f"~${FILE_KHAO_SAT.name}").exists():  # Excel tạo file ~$... khi đang mở
        return log.warning("CAN XEM: %s dang mo trong Excel. Da tinh theo ban luu gan nhat; dong file roi chay lai de cap nhat file nay.", ten)  # báo
    if FILE_KHAO_SAT.exists():  # sắp ghi đè
        shutil.copy2(FILE_KHAO_SAT, LOGS / f"diem_khao_sat_ban_cu_{now_utc().replace(':', '')}.xlsx")  # chép bản cũ vào logs/ (mỗi lần một bản)
    wb.remove(cu)  # bỏ trang cũ
    ws = wb.create_sheet("Khảo sát", 0)  # trang mới ở đầu
    viet_trang(ws, bang_moi)  # viết bảng và định dạng
    wb.active = 0  # mở file là thấy trang này
    FILE_KHAO_SAT.parent.mkdir(parents=True, exist_ok=True)  # tạo thư mục data/khao_sat nếu chưa có
    wb.save(FILE_KHAO_SAT)  # ghi file
    log.info("Da ghi file nhap khao sat: %s", ten)  # in


def viet_trang(ws, bang_moi):  # viết hướng dẫn, bảng, màu, danh sách chọn, đường link; khoá mọi ô trừ ô vàng
    ws["A1"] = "ĐIỂM KHẢO SÁT THỰC ĐỊA – chỉ nhập vào Ô VÀNG. Nhập xong: lưu, ĐÓNG file, rồi chạy lại dự án (Cmd+Shift+B trong VS Code)."  # dòng 1
    ws["A2"] = ("Toạ độ: trên Google Maps bấm giữ (điện thoại) hoặc bấm chuột phải (máy tính) đúng vị trí, chép dãy số dạng 15.98375, 108.10542 rồi dán.  "  # dòng 2
                "Kết quả: Chọn = dùng vị trí này; Loại = bỏ điểm này; Chọn mà để trống toạ độ = đồng ý vị trí gợi ý.  "  # (tiếp)
                "Tự tìm được điểm khác: nhập vào dòng trống bên dưới.  Ghi chú chỉ lưu trong file này, không đưa vào bảng kết quả hay bản đồ.")  # (tiếp)
    so_cot = len(bang_moi[0])  # số cột của bảng
    for dong, cao in ((1, 20), (2, 50)):  # hai dòng hướng dẫn
        ws.merge_cells(start_row=dong, end_row=dong, start_column=1, end_column=so_cot)  # gộp ngang cả bảng
        ws.cell(dong, 1).alignment = Alignment(wrap_text=True, vertical="center")  # tự xuống dòng
        ws.row_dimensions[dong].height = cao  # chiều cao dòng
    ws["A1"].font = Font(bold=True, size=13)  # chữ đậm, to
    cot = list(COT_EXCEL)  # tên trong code của từng cột
    for i, d in enumerate(bang_moi, DONG_TIEU_DE):  # từng dòng của bảng
        for j, v in enumerate(d):  # từng ô
            o = ws.cell(i, j + 1, v)  # ghi giá trị
            o.alignment = Alignment(wrap_text=True, vertical="top")  # chữ dài tự xuống dòng
            c = cot[j] if j < len(cot) else "rieng"  # cột nào ("rieng" = cột người dùng tự thêm)
            if i == DONG_TIEU_DE:  # dòng tiêu đề
                o.font, o.fill = Font(bold=True), PatternFill("solid", fgColor="D9E2F3")  # chữ đậm, nền lam nhạt
            elif c in COT_NHAP or (c == "xa" and d[0] is None):  # ô người dùng nhập; dòng trống thì nhập cả tên xã
                o.fill, o.protection = PatternFill("solid", fgColor="FFF2CC"), Protection(locked=False)  # nền vàng, cho phép gõ
                o.number_format = "@"  # kiểu chữ, để Excel không tự đổi toạ độ thành số
            elif c == "rieng":  # cột người dùng tự thêm
                o.protection = Protection(locked=False)  # cho phép gõ
            elif c in ("goi_y", "khu_dan") and v:  # vị trí gợi ý, khu dân
                o.hyperlink, o.font = link(*map(float, v.split(","))), Font(color="0563C1", underline="single")  # bấm vào là mở Google Maps
            elif c == "trang_thai" and v and v.split(":")[0] in MAU_TINH_TRANG:  # tình trạng cần tô màu
                o.fill = PatternFill("solid", fgColor=MAU_TINH_TRANG[v.split(":")[0]])  # xanh lá, xám hoặc đỏ
    chon = DataValidation(type="list", formula1='"Chọn,Loại"', allow_blank=True, showErrorMessage=True,  # danh sách chọn của cột kết quả
                          errorTitle="Kết quả khảo sát", error="Chỉ chọn: Chọn hoặc Loại")  # (tiếp)
    ws.add_data_validation(chon)  # gắn vào trang
    k = openpyxl.utils.get_column_letter(cot.index("ket_qua_khao_sat") + 1)  # chữ cái của cột kết quả
    chon.add(f"{k}{DONG_TIEU_DE + 1}:{k}{DONG_TIEU_DE + len(bang_moi) - 1}")  # áp cho mọi dòng dưới tiêu đề
    for j, rong in enumerate((7, 20, 20, 20, 25, 14, 36, 34, 11, 11, 14), 1):  # độ rộng từng cột
        ws.column_dimensions[openpyxl.utils.get_column_letter(j)].width = rong  # đặt độ rộng
    ws.freeze_panes = f"C{DONG_TIEU_DE + 1}"  # cố định tiêu đề và hai cột đầu khi cuộn
    ws.protection.sheet = True  # khoá trang (không mật khẩu) để không gõ nhầm ngoài ô vàng; mở khoá: Review > Unprotect Sheet
    ws.protection.formatColumns = ws.protection.formatRows = False  # vẫn cho kéo rộng cột, cao dòng


# ======================= 4. ĐỘ PHỦ TRƯỚC / SAU =======================
def mot_phuong_an(g, dt, tram, ten, them):  # độ phủ khi có các trạm hiện tại và các điểm thêm: chim bay, theo đường, theo thời gian
    diem, w = np.vstack([tram, them]) if len(them) else tram, g[P].values  # mọi điểm phục vụ; trọng số dân
    d = cKDTree(diem).query(g[XY].values)[0]  # khoảng cách chim bay tới điểm gần nhất
    dai, _, _ = dt.dijkstra(diem, "dai")  # độ dài đường đi từ từng nút đường
    phut, _, _ = dt.dijkstra(diem, "phut")  # thời gian xe máy từ từng nút đường
    d_duong = dai[g.nut_duong.values] + g.kc_ra_duong_m.values  # khoảng cách theo đường của từng ô
    t_duong = phut[g.nut_duong.values] + g.kc_ra_duong_m.values / DI_BO / 60  # thời gian của từng ô (đoạn ra đường đi bộ)
    return {"phuong_an": ten, "so_tram": len(diem), "so_diem_them": len(them),  # tên phương án, số điểm
            **{cot: round(ty_le_pct(w, d <= km * 1000), 2) for km, cot in zip(THRESH_KM, COT_MOC)},  # % dân trong từng mốc chim bay
            COT_DUONG: round(ty_le_pct(w, d_duong <= MAIN_M), 2), COT_PHUT: round(ty_le_pct(w, t_duong <= TIME_MIN), 2),  # theo đường, thời gian
            COT_XA: round(w[d > WHITE_M].sum()), "kc_trung_vi_m": round(wquantile(d, w, 0.5), 1)}  # dân vùng trắng, khoảng cách trung vị


def do_phu(g, ks, sites, vi_tri):  # so độ phủ các phương án -> do_phu_khao_sat.csv
    goc = bronze_moi_nhat("tra_cuu_khong_gian")  # thư mục đồ thị đường
    dt = DoThi(pd.read_csv(goc / "duong_nut.csv"), pd.read_csv(goc / "duong_canh.csv"))  # đồ thị đường OSM
    tram = doc("tram_y_te_56.csv")[XY].values  # các trạm hiện có
    gy = ks[ks.lat.notna()]  # các điểm có vị trí gợi ý
    xy_goi_y = np.column_stack(utm49n(gy.lon.astype(float).values, gy.lat.astype(float).values))  # vị trí gợi ý, toạ độ mét
    td = (ks.trang_thai == "thực địa").values  # điểm có vị trí thực địa
    dung = ~np.isnan(vi_tri[:, 0])  # điểm đang dùng
    pa = [(f"Hiện tại: {len(tram)} trạm", np.empty((0, 2))), (f"Thêm {len(sites)} điểm mô hình", sites[XY].values),  # các phương án cần so
          (f"Thêm {len(xy_goi_y)} điểm gợi ý khảo sát", xy_goi_y)]  # (tiếp)
    if td.any() or (ks.trang_thai == "đã loại").any():  # người khảo sát đã nhập kết quả
        pa.append((f"Thêm {dung.sum()} điểm đang dùng ({td.sum()} thực địa, {(dung & ~td).sum()} gợi ý)", vi_tri[dung]))  # vị trí thực địa + gợi ý chưa khảo sát
        if td.any() and (dung & ~td).any():  # còn điểm chưa khảo sát
            pa.append((f"Chỉ {td.sum()} điểm đã khảo sát và chọn", vi_tri[td]))  # chỉ các vị trí chắc chắn
    b = pd.DataFrame([mot_phuong_an(g, dt, tram, ten, them) for ten, them in pa])  # tính từng phương án
    kpi = doc("kpi_tong_hop_spark.csv").drop_duplicates("loai").set_index("loai").gia_tri  # KPI chính thức của Spark
    cap = {COT_TRONG: "KPI chính", COT_DUONG: "KPI chính (đường đi)", COT_PHUT: "KPI chính (thời gian)"}  # cột của bảng này -> dòng KPI tương ứng
    if lech := [c for c, loai in cap.items() if abs(b[c][0] - kpi[loai]) > 0.011]:  # dòng "hiện tại" phải khớp KPI chính thức
        raise ValueError(f"Do phu hien tai khac KPI o cot {', '.join(lech)} - chay lai toan bo")  # dừng
    save_csv(b, bang("do_phu_khao_sat.csv"), S, note="do phu truoc / sau khi them diem mo hinh, diem goi y, vi tri thuc dia (A19)")  # ghi CSV
    return b  # bảng so sánh


# ======================= 5. FILE BẢN ĐỒ KML =======================
def diem_kml(ten, lat, lon, mo_ta, mau):  # một điểm trên bản đồ; KML ghi kinh độ trước vĩ độ, màu theo thứ tự alpha-lam-lục-đỏ
    return (f"<Placemark><name>{escape(ten)}</name><description>{escape('<br>'.join(mo_ta))}</description>"  # tên, mô tả nhiều dòng
            f"<Style><IconStyle><color>{mau}</color></IconStyle></Style>"  # màu ghim
            f"<Point><coordinates>{lon:.5f},{lat:.5f},0</coordinates></Point></Placemark>")  # toạ độ


def ghi_kml(ks, sites):  # vị trí thực địa (xanh lá), điểm khảo sát (đỏ), khu dân (lam), điểm mô hình đã thay (xám) -> diem_khao_sat.kml
    mh = sites.set_index("cell_id")  # tra điểm mô hình theo mã ô
    diem = []  # các điểm trên bản đồ
    for r in ks.itertuples():  # từng điểm
        if r.trang_thai == "thực địa":  # đã có vị trí thực địa
            diem.append(diem_kml(f"{r.thu_tu}. Vị trí thực địa – {r.xa_dung}", r.lat_dung, r.lon_dung, [  # ghim xanh lá: vị trí đã chọn
                f"Đặt trạm ở đây phủ thêm khoảng {r.dan_phu_them_dung} người (ước tính WorldPop {BASE_YEAR})",  # lợi ích
                "Toạ độ do người khảo sát nhập trong diem_khao_sat.xlsx"], "ff3c7d0a"))  # nguồn toạ độ; màu xanh lá
        if pd.isna(r.lat):  # dòng tự thêm: không có phần gợi ý
            continue  # sang điểm khác
        loai = " (đã loại)" if r.trang_thai == "đã loại" else ""  # ghi rõ điểm đã loại
        diem.append(diem_kml(f"{r.thu_tu}. Điểm khảo sát{loai} – {r.xa}", r.lat, r.lon, [  # ghim đỏ: nơi nên tới
            f"Đặt trạm ở đây phủ thêm khoảng {r.dan_phu_them} người (ước tính WorldPop {BASE_YEAR})",  # lợi ích
            f"Tìm đất trong {chu_so(KS_DOI_M)} m quanh điểm: vẫn giữ ít nhất {getattr(r, COT_DOI):.0f}% lợi ích",  # dời được bao xa
            f"Đường có tên gần nhất: {r.duong_gan_nhat} (cách {r.cach_duong_m} m)",  # mốc để tìm đường
            f"Trạm hiện có gần nhất: {r.tram_gan_nhat} (cách {r.cach_tram_m} m)"], "ff0000ff"))  # trạm; màu đỏ
        diem.append(diem_kml(f"{r.thu_tu}. Khu dân chưa được phủ – {r.xa}", r.lat_khu_dan, r.lon_khu_dan, [  # ghim lam: nơi cần hỏi dân
            f"Khoảng {getattr(r, COT_KHU)} người trong {chu_so(KS_KHU_DAN_M)} m, cách mọi trạm trên {CK} (ước tính WorldPop {BASE_YEAR})",  # số dân
            "Cần xác nhận tại chỗ: có người ở thật không, đang khám bệnh ở đâu"], "ffff0000"))  # việc cần làm; màu lam
        if r.loai_diem == "điểm thay thế":  # điểm mô hình đã được thay
            s = mh.loc[r.ma_o_mo_hinh]  # điểm mô hình gốc
            diem.append(diem_kml(f"{r.thu_tu}. Điểm mô hình (đã thay) – {s.xa}", s.lat, s.lon, [  # ghim xám: chỉ để đối chiếu
                f"Lý do thay: {r.ly_do_thay}", f"Dùng điểm khảo sát {r.thu_tu}, cách đây {r.cach_diem_mo_hinh_m} m"], "ff808080"))  # lý do; màu xám
    mo_dau = ("Điểm gợi ý để khảo sát, không phải vị trí đất đã chọn. Chưa xét quỹ đất, quy hoạch, ngập lụt, quyền ra vào. "  # cảnh báo
              "Nguồn: WorldPop R2025A (CC BY 4.0); © OpenStreetMap contributors (ODbL 1.0); AWS Terrain Tiles.")  # giấy phép
    kml = ('<?xml version="1.0" encoding="UTF-8"?>\n<kml xmlns="http://www.opengis.net/kml/2.2"><Document>\n'  # mở đầu file KML
           f"<name>Điểm khảo sát trạm y tế Đà Nẵng cũ</name><description>{escape(mo_dau)}</description>\n"  # tên, mô tả chung
           + "\n".join(diem) + "\n</Document></kml>\n")  # các điểm, kết thúc file
    p = bang("diem_khao_sat.csv").with_suffix(".kml")  # cùng thư mục, cùng tên với bảng CSV
    p.write_text(kml, encoding="utf-8")  # ghi file
    register(p, S, rows=len(diem), note="ban do diem khao sat: mo bang Google My Maps / Google Earth (A19)")  # đăng ký vào sổ
    log.info("KML: %s (%d diem)", p.name, len(diem))  # in


# ======================= MỤC LỤC =======================
def main():  # gợi ý nơi khảo sát -> ghép phần người dùng nhập -> ghi Excel, CSV, KML -> so độ phủ
    dung_neu_chua_chay_lai()  # đổi ngưỡng hoặc file trạm mà chưa chạy lại Spark thì dừng
    g = doc_luoi()  # lưới 100 m
    sites = doc("greedy_sites.csv").head(KS_SO_DIEM)  # các điểm đề xuất đầu tiên, theo thứ tự ưu tiên của mô hình
    goi_y = bang_goi_y(g, sites, doc_duong())  # vị trí gợi ý
    nhap = doc_o_vang()  # phần người khảo sát đã nhập
    ks, vi_tri = dan_phu_vi_tri_dung(xem_vi_tri_thuc_dia(ghep_khao_sat(goi_y, nhap)), g)  # ghép hai phần, tính cho vị trí đang dùng
    ghi_excel(ks, [c for c in nhap if c not in COT_EXCEL and c != "goi_y"])  # file Excel có ô nhập, kèm cột người dùng tự thêm
    register(FILE_KHAO_SAT, S, rows=len(ks), note="file nhap toa do thuc dia; ma SHA-256 cua ban da dung de tinh")  # để biết file có bị sửa sau khi tính
    save_csv(ks[[*COT_GOI_Y, *COT_THUC_DIA]], bang("diem_khao_sat.csv"), S, note=f"{len(goi_y)} noi goi y khao sat va ket qua thuc dia (A19); link Google Maps")  # ghi CSV
    ghi_kml(ks, sites)  # file bản đồ
    b = do_phu(g, ks, sites, vi_tri)  # bảng so độ phủ
    for r in ks.itertuples():  # in từng điểm
        log.info("%2d. %-22s %-13s %s%s", r.thu_tu, r.xa, r.trang_thai, "" if pd.isna(r.lat_dung) else chu_toa_do(r.lat_dung, r.lon_dung),  # vị trí
                 f" | {r.luu_y}" if r.luu_y else "")  # (tiếp) lỗi nhập hoặc điều cần để ý
    for r in b.itertuples():  # in độ phủ từng phương án
        log.info("%-45s trong %s: %.2f%%", r.phuong_an, CK, getattr(r, COT_TRONG))  # % dân trong ngưỡng chính


if __name__ == "__main__":  # chỉ chạy khi gọi trực tiếp file này
    main()  # gọi hàm chính
