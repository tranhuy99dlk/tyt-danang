# -*- coding: utf-8 -*-
"""3 – BÁO CÁO (giai đoạn 6 của vòng đời: trực quan hoá và diễn giải): hình, bản đồ, từ điển dữ liệu, kiểm tra sổ kết quả, số liệu chốt.

KHÔNG tính số mới: chỉ ĐỌC các bảng mà pipeline Spark 5 bước (2_spark_5_buoc/chay_spark.py) đã ghi trong outputs/tables/.
Đầu ra:
  outputs/figures/h1 … h9 (PNG)                     h6 chỉ có khi có xã giảm tiếp cận đến 2030
  outputs/tables/7_kiem_chung/pham_vi_da_nang_cu.csv             phạm vi toạ độ, diện tích, số đơn vị của Đà Nẵng cũ
  outputs/tables/1_du_lieu_nguon/xa_phuong_56_toa_do.csv            1 dòng / xã: số trên bản đồ h8, tâm, khung toạ độ, toạ độ trạm
  outputs/tables/5_khuyen_nghi/ban_do_truoc_sau_de_xuat.csv       dân theo lớp khoảng cách trước / sau khi thêm K điểm đề xuất
  outputs/tables/7_kiem_chung/tu_dien_du_lieu.csv                ý nghĩa các bảng Bronze / Silver / Gold và cột chính
  outputs/tables/7_kiem_chung/kiem_tra_run_manifest.csv          mỗi file kết quả: có trong sổ không, SHA-256 còn khớp không
  outputs/tables/7_kiem_chung/so_lieu_chot.csv                   các con số dùng trong báo cáo kèm file nguồn và SHA-256
Chạy CUỐI CÙNG, sau diem_khao_sat.py:  python scripts/3_bao_cao/bao_cao.py
Nhãn, tiêu đề và tên cột đi theo ngưỡng trong tham_so.toml. Hình h7, h9 vẽ các điểm đề xuất của mô hình; khi đã nhập kết quả khảo sát
(data/khao_sat/diem_khao_sat.xlsx) thì vẽ vị trí thực địa, cùng vị trí gợi ý của những điểm chưa khảo sát.

Đọc file này: hàm `main` ở CUỐI file là mục lục. Mỗi hình là một hàm riêng (hinh_1 … hinh_9); các hàm vẽ nhỏ dùng chung
(ve_ranh_gioi, ve_tram, bo_khung, luu …) ở đầu file; cuối file là từ điển dữ liệu, kiểm tra sổ và bảng số liệu chốt.
"""
import json  # đọc GeoJSON
import warnings  # tắt cảnh báo của statsmodels

import matplotlib  # thư viện vẽ hình
matplotlib.use("Agg")  # vẽ ra file, không mở cửa sổ
import matplotlib.pyplot as plt  # giao diện vẽ
from matplotlib.collections import PolyCollection  # tô nhiều đa giác một lần
from matplotlib.lines import Line2D  # ký hiệu chú giải dạng đường/điểm
from matplotlib.patches import Ellipse, Patch, Rectangle  # hình elip, ô màu chú giải, hình chữ nhật
import numpy as np  # tính toán mảng
import pandas as pd  # bảng dữ liệu
from scipy.spatial import cKDTree  # cây láng giềng gần nhất
from shapely.geometry import shape  # đổi GeoJSON sang hình học
from shapely.ops import unary_union  # hợp nhiều vùng

import sys  # danh sách thư mục Python tìm module
from pathlib import Path  # làm việc với đường dẫn
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chung"))  # thêm scripts/chung/ để import được common.py, hinh_hoc.py
from common import (bang, ROOT, TAB, FIG, RUN_MANIFEST, BASE_YEAR, FORECAST_YEAR, MAIN_KM, WHITE_KM, MAIN_M, WHITE_M, THRESH_KM,  # tham số
                    KS_SO_DIEM, DISTRICTS, NHOM_PHUONG, NHOM_DONG_BANG, NHOM_MIEN_NUI,  # (tiếp) số điểm khảo sát, 7 quận/huyện, 3 nhóm địa bàn
                    A15_NGUONG, MUC_TIEU_PCT, TONG_SO_TRAM, MK, WK, CK, CW, CG, COT_TRONG, COT_DUONG, COT_XA, chu_so, ma_so,  # (tiếp) mục tiêu; tên cột, nhãn
                    COT_DOI, COT_KHU, COT_LECH_HEP, COT_LECH_A11, COT_CSKCB_GOP, COT_PHUT, POP_TOL_CANH_BAO_PCT, POP_TOL_A11_PCT,  # (tiếp) tên cột đi theo tham_so.toml
                    bronze_moi_nhat, doc, dung_neu_chua_chay_lai, get_logger, khao_sat_da_sua, register, save_csv, sha256, so_vn)  # hàm tiện ích
from hinh_hoc import utm49n  # đổi toạ độ sang mét

S = "bao_cao"  # tên bước, dùng cho log và sổ run_manifest
log = get_logger(S)  # bộ ghi log
B, FY = BASE_YEAR, FORECAST_YEAR  # năm hiện trạng, năm dự báo
P = f"pop_{B}"  # tên cột dân năm hiện trạng trong bảng lưới 100 m
MOC_KM = sorted({1.0, 2.0, MAIN_KM, WHITE_KM})  # mốc (km) chia lớp khoảng cách trên bản đồ; mặc định 1, 2, 3, 5 km
MOC_LOP = [km * 1000 for km in MOC_KM]  # các mốc đổi ra mét
NHAN_LOP = ([f"≤ {chu_so(MOC_KM[0])} km"] + [f"{chu_so(a)}–{chu_so(b)} km" for a, b in zip(MOC_KM, MOC_KM[1:])]  # nhãn từng lớp: "≤ 1 km", "1–2 km"...
            + [f"> {chu_so(MOC_KM[-1])} km"])  # (tiếp) lớp xa nhất
INK, INK2, GRID, SURF = "#0b0b0b", "#52514e", "#d9d8d3", "#fcfcfb"  # màu chữ, chữ phụ, lưới, nền
C_SEQ = ["#cde2fb", "#86b6ef", "#3987e5", "#1c5cab", "#0d366b"]  # 5 lớp khoảng cách: nhạt -> đậm
C_GRP = {NHOM_PHUONG: "#2a78d6", NHOM_DONG_BANG: "#eb6834", NHOM_MIEN_NUI: "#1baf7a"}  # màu 3 nhóm địa bàn
C_DIST = dict(zip(DISTRICTS, ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6"]))  # màu 7 quận/huyện
C1, C2 = "#2a78d6", "#eb6834"  # hai màu chính
C_THUC_DIA = "#0a7d3c"  # màu điểm đã khảo sát thực địa (xanh lá)
KLAT = np.cos(np.deg2rad(16.05))  # hệ số co kinh độ tại vĩ độ Đà Nẵng (để bản đồ không bị bẹt)
ZOOM = (108.168, 108.262, 16.022, 16.098)  # khung phóng to lõi đô thị trên h8: kinh độ tây, đông; vĩ độ nam, bắc
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": INK2,  # phông chữ có dấu tiếng Việt, cỡ chữ
                     "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2})  # màu trục


# ======================= CÁC HÀM NHỎ DÙNG CHUNG =======================
def cac_vong(g):  # các vòng ngoài của một đa giác (để vẽ viền)
    return [np.asarray(p.exterior.coords) for p in (g.geoms if g.geom_type == "MultiPolygon" else [g])]  # danh sách mảng toạ độ


def lam_dep(ax):  # bỏ trục và khung cho bản đồ
    ax.set_aspect(1 / KLAT)  # tỷ lệ kinh/vĩ đúng
    ax.set_xticks([])  # bỏ vạch chia trục ngang
    ax.set_yticks([])  # bỏ vạch chia trục dọc
    for s_ in ax.spines.values():  # bốn cạnh khung
        s_.set_visible(False)  # ẩn


def bo_khung(ax):  # bỏ cạnh khung trên và phải của biểu đồ
    for s_ in ("top", "right"):  # hai cạnh
        ax.spines[s_].set_visible(False)  # ẩn


def luu(fig, ten, ghi_chu=""):  # lưu hình, đóng hình, đăng ký vào sổ
    p = FIG / ten  # đường dẫn file
    fig.savefig(p, facecolor=fig.get_facecolor())  # ghi PNG
    plt.close(fig)  # giải phóng bộ nhớ
    register(p, S, note=ghi_chu)  # đăng ký


def thanh_ty_le(ax, x0, y0, km=10, dy=0.006):  # vẽ thước tỷ lệ km trên bản đồ
    dx = km * 1000 / (111320 * KLAT)  # đổi km ra độ kinh
    ax.plot([x0, x0 + dx], [y0, y0], color=INK, lw=2, solid_capstyle="butt")  # đoạn thẳng
    ax.text(x0 + dx / 2, y0 + dy, f"{km} km", ha="center", va="bottom", fontsize=7, color=INK)  # nhãn


def ve_ranh_gioi(ax, polys, lw=0.4):  # vẽ viền 56 xã
    for p in polys:  # từng xã
        for v in cac_vong(p):  # từng vòng
            ax.plot(v[:, 0], v[:, 1], color=INK2, lw=lw, alpha=.7)  # đường viền


def ve_tram(ax, st, s=22):  # vẽ các trạm hiện có
    ax.scatter(st.lon, st.lat, s=s, c=INK, edgecolor="white", linewidth=1, zorder=5)  # chấm đen viền trắng


def doc_du_lieu():  # đọc các bảng dùng chung cho nhiều hình
    with open(bronze_moi_nhat("tra_cuu_khong_gian") / "ranh_gioi_56_xa.geojson", encoding="utf-8") as f:  # ranh giới 56 xã
        feats = json.load(f)["features"]  # danh sách xã (hình học + thuộc tính)
    st = doc("tram_y_te_56.csv")  # các trạm đang dùng (mặc định 56)
    kx = doc("kpi_theo_xa_spark.csv")  # KPI theo xã
    dt = {f["properties"]["ma_tram"]: f["properties"]["dien_tich_km2"] for f in feats}  # diện tích từng xã
    kx["mat_do_nguoi_km2"] = kx.dan / kx.ma_tram.map(dt)  # mật độ dân (dùng ở h4)
    toa_do = doc("dan_cu_luoi_100m.csv")[["cell_id", "lon", "lat", "elev_m"]]  # toạ độ và độ cao từng ô
    o = doc("tiep_can_luoi_100m.csv").merge(toa_do, on="cell_id")  # ô có dân 2024 + toạ độ
    polys = [shape(f["geometry"]) for f in feats]  # đa giác các xã
    return feats, st, kx, o, polys  # trả 5 thứ


def doc_diem():  # các điểm đặt thêm để vẽ lên h7, h9; cột loai cho biết là điểm mô hình, vị trí gợi ý hay vị trí thực địa
    if khao_sat_da_sua():  # file Excel khảo sát vừa được sửa mà chưa tính lại
        raise SystemExit("CAN CHAY diem_khao_sat.py TRUOC (task 3a): da sua file khao sat sau lan tinh gan nhat")  # dừng, tránh vẽ vị trí cũ
    k = doc("diem_khao_sat.csv")  # bảng do diem_khao_sat.py ghi (đã ghép phần người khảo sát nhập)
    if not k.trang_thai.isin(["thực địa", "đã loại"]).any():  # chưa có kết quả khảo sát nào
        return doc("greedy_sites.csv").head(KS_SO_DIEM).assign(loai="Đề xuất")  # vẽ đúng các điểm của mô hình
    k = k[k.lat_dung.notna()].copy()  # điểm bị loại thì không có vị trí đang dùng
    k["lat"], k["lon"], k["xa"] = k.lat_dung, k.lon_dung, k.xa_dung  # vị trí đang dùng và xã chứa vị trí đó
    k["x_m"], k["y_m"] = utm49n(k.lon.values, k.lat.values)  # toạ độ mét để tính khoảng cách
    k["loai"] = np.where(k.trang_thai == "thực địa", "Thực địa", "Gợi ý")  # đã khảo sát và chọn, hay chưa khảo sát
    return k  # bảng điểm


def ve_sao(a, k, mau, **kieu):  # vẽ các điểm đặt thêm: vị trí thực địa màu xanh lá, điểm khác màu `mau`
    for loai, d in k.groupby("loai"):  # từng loại điểm
        a.scatter(d.lon, d.lat, marker="*", c=C_THUC_DIA if loai == "Thực địa" else mau, edgecolor="white",  # ngôi sao viền trắng
                  label=f"{loai} (K={len(d)})", **kieu)  # (tiếp) nhãn chú giải; cỡ, nét viền, lớp vẽ


# ======================= h1 – h7: HÌNH PHÂN TÍCH =======================
def hinh_1(o, polys, st):  # h1: bản đồ khoảng cách đường chim bay tới trạm gần nhất (5 lớp)
    lop = np.digitize(o.dist_m, MOC_LOP)  # lớp của từng ô
    fig, ax = plt.subplots(figsize=(7.2, 6.2), dpi=200)  # khung hình
    ax.scatter(o.lon, o.lat, c=[C_SEQ[c] for c in lop], s=0.6, marker="s", linewidths=0)  # tô ô theo lớp
    ve_ranh_gioi(ax, polys)  # viền xã
    ve_tram(ax, st)  # trạm
    hs = [Patch(color=C_SEQ[i], label=f"{NHAN_LOP[i]}: {100 * o.loc[lop == i, P].sum() / o[P].sum():.1f}% dân")  # chú giải lớp
          for i in range(len(NHAN_LOP))]  # (tiếp) từng lớp
    ax.legend(handles=hs + [Line2D([], [], marker="o", ls="", mfc=INK, mec="white", label="Trạm y tế (toạ độ nhập tay)")],  # chú giải
              loc="lower left", frameon=False, fontsize=7.5, title="Khoảng cách tới trạm gần nhất", title_fontsize=8)  # (tiếp)
    ax.set_title(f"Khoảng cách đường chim bay tới trạm y tế gần nhất, dân số {B}", loc="left", color=INK, fontsize=10)  # tiêu đề
    lam_dep(ax)  # bỏ trục
    fig.text(0.01, 0.01, "Nguồn: WorldPop R2025A (CC BY 4.0); © OpenStreetMap contributors (ODbL). File: tiep_can_luoi_100m.csv",  # ghi nguồn
             fontsize=6, color=INK2)  # (tiếp)
    fig.tight_layout()  # căn lề
    luu(fig, "h1_ban_do_khoang_cach.png")  # lưu


def hinh_2(o, polys, st):  # h2: vùng xám (giữa ngưỡng chính và ngưỡng vùng trắng) và vùng trắng trên nền độ cao
    vz = doc("white_zones.csv")  # các cụm vùng lõm
    xa_ = o.dist_m > MAIN_M  # ô ngoài ngưỡng chính
    fig, ax = plt.subplots(figsize=(7.2, 6.2), dpi=200)  # khung hình
    ax.scatter(o.lon[~xa_], o.lat[~xa_], c="#e9e8e4", s=0.5, marker="s", linewidths=0)  # ô gần: tô xám nhạt
    tran = max(300, np.nanpercentile(o.elev_m[xa_], 95)) if xa_.any() else 300  # đầu trên thang màu độ cao
    sc = ax.scatter(o.lon[xa_], o.lat[xa_], c=o.elev_m[xa_], cmap="Oranges", vmin=0, vmax=tran,  # ô xa: màu theo độ cao
                    s=1.2, marker="s", linewidths=0)  # (tiếp)
    ve_ranh_gioi(ax, polys)  # viền xã
    ve_tram(ax, st)  # trạm
    for _, z in vz[vz.loai_vung.str.startswith("trang")].head(6).iterrows():  # 6 cụm vùng trắng đông dân nhất
        ax.annotate(f"{z.ma_vung}: {so_vn(z.dan, 0)} người\n{z.nguyen_nhan}", (z.lon, z.lat), xytext=(8, 8), textcoords="offset points",  # nhãn cụm
                    fontsize=6.5, color=INK, arrowprops=dict(arrowstyle="-", color=INK2, lw=.5))  # (tiếp)
    fig.colorbar(sc, ax=ax, shrink=.5, pad=.01).set_label(f"Độ cao (m) – chỉ tô ô cách trạm > {CK}", fontsize=7)  # thang màu
    xam = f"Vùng xám ({chu_so(MAIN_KM)}–{CW}) và vùng" if MAIN_KM < WHITE_KM else "Vùng"  # hai ngưỡng bằng nhau thì không có vùng xám
    ax.set_title(f"{xam} trắng (> {CW}) trên nền độ cao", loc="left", color=INK, fontsize=10)  # tiêu đề
    lam_dep(ax)  # bỏ trục
    fig.text(0.01, 0.01, "Nguồn: WorldPop R2025A; OSM; AWS Terrain Tiles. File: white_zones.csv (giả định A8)",  # nguồn
             fontsize=6, color=INK2)  # (tiếp)
    fig.tight_layout()  # căn lề
    luu(fig, "h2_vung_trang_dia_hinh.png")  # lưu


def hinh_3(kx):  # h3: các xã chưa đạt 100% dân trong ngưỡng chính (chỉ vẽ khi có xã như vậy)
    for cu in FIG.glob("h3_ty_le_*km_theo_xa.png"):  # hình h3 của lần chạy trước (tên file có ghi ngưỡng)
        cu.unlink()  # xoá để không còn hình của ngưỡng cũ
    sub = kx[kx[COT_TRONG] < 99.95].sort_values(COT_TRONG)  # xã chưa đạt 100%
    if len(sub) == 0:  # không có xã nào
        return  # không vẽ
    fig, ax = plt.subplots(figsize=(7.2, 0.32 * len(sub) + 1.2), dpi=200)  # khung hình cao theo số xã
    y = np.arange(len(sub))  # vị trí thanh
    ax.barh(y, sub[COT_TRONG], color=[C_GRP[n] for n in sub.nhom], height=.62)  # thanh ngang màu theo nhóm
    for yy, v, dd in zip(y, sub[COT_TRONG], sub[COT_XA]):  # nhãn giá trị
        chu = f"{v:.1f}%" + (f"  ({so_vn(dd, 0)} người > {CW})" if dd >= 0.5 else "")  # tỷ lệ (+ số người ở vùng trắng nếu có)
        ax.text(v + 1, yy, chu, va="center", fontsize=7, color=INK)  # chữ
    ax.set_yticks(y, sub.ten_day_du, fontsize=7.5)  # nhãn trục y
    ax.set_xlim(0, 115)  # giới hạn trục x
    ax.set_xlabel(f"% dân trong {CK} tới trạm gần nhất")  # nhãn trục x
    ax.grid(axis="x", color=GRID, lw=.5)  # lưới dọc
    ax.set_axisbelow(True)  # lưới nằm dưới thanh
    bo_khung(ax)  # bỏ khung trên, phải
    ax.legend(handles=[Patch(color=c, label=k) for k, c in C_GRP.items()], frameon=False, fontsize=7, loc="lower right")  # chú giải nhóm
    ax.set_title(f"Các xã/phường chưa đạt 100% dân trong {CK} ({len(sub)}/{len(kx)})", loc="left", color=INK, fontsize=10)  # tiêu đề
    fig.text(0.01, 0.005, "File: kpi_theo_xa_spark.csv", fontsize=6, color=INK2)  # nguồn
    fig.tight_layout()  # căn lề
    luu(fig, f"h3_ty_le_{MK}km_theo_xa.png")  # lưu


def hinh_4(kx):  # h4: mật độ dân và khoảng cách trung vị tới trạm, mỗi chấm là một xã
    fig, ax = plt.subplots(figsize=(7.2, 4.2), dpi=200)  # khung hình
    for n_, c_ in C_GRP.items():  # từng nhóm
        d = kx[kx.nhom == n_]  # xã của nhóm
        ax.scatter(d.mat_do_nguoi_km2, d.kc_trung_vi_m, s=28, color=c_, edgecolor="white", linewidth=1, label=f"{n_} ({len(d)})")  # chấm
    for _, r in kx.nlargest(6, "kc_trung_vi_m").iterrows():  # 6 xã xa nhất
        ten = r.ten_day_du.replace("Phường ", "P. ").replace("Xã ", "X. ")  # tên viết tắt
        ax.annotate(ten, (r.mat_do_nguoi_km2, r.kc_trung_vi_m), xytext=(4, 3), textcoords="offset points", fontsize=6.5)  # nhãn
    ax.set_xscale("log")  # trục x thang log
    ax.set_xlabel("Mật độ dân (người/km², thang log)")  # nhãn trục x
    ax.set_ylabel("Khoảng cách trung vị tới trạm (m)")  # nhãn trục y
    ax.grid(color=GRID, lw=.5)  # lưới
    ax.legend(frameon=False, fontsize=7)  # chú giải
    bo_khung(ax)  # bỏ khung trên, phải
    ax.set_title("Xã càng thưa dân, người dân càng ở xa trạm", loc="left", color=INK, fontsize=10)  # tiêu đề
    fig.text(0.01, 0.01, "File: kpi_theo_xa_spark.csv", fontsize=6, color=INK2)  # nguồn
    fig.tight_layout()  # căn lề
    luu(fig, "h4_mat_do_vs_khoang_cach.png")  # lưu


def hinh_5():  # h5: dân số và dân 60+ – WorldPop 2015–2024, số chiếu, dự báo 2030 (sau 2024 KHÔNG phải số đo)
    from statsmodels.tsa.exponential_smoothing.ets import ETSModel  # mô hình ETS (vẽ khoảng 80% cho tổng thành phố)
    warnings.filterwarnings("ignore")  # bỏ cảnh báo hội tụ
    tt = doc("commune_series.csv").groupby("year")[["pop_ds", "pop60_ds"]].sum()  # tổng 56 xã theo năm
    ch = doc("forecast_worldpop_chieu.csv").set_index("year")  # số chiếu WorldPop 2025–2030
    fc = doc("forecast_commune_2030.csv")  # dự báo theo xã
    fig, axs = plt.subplots(1, 2, figsize=(7.2, 3.0), dpi=200)  # hai khung
    for ax, col, k, c, ttl in ((axs[0], "pop_ds", "dan", C1, "Dân số 56 xã/phường"), (axs[1], "pop60_ds", "dan60", C2, "Dân 60+")):  # 2 biến
        y = tt[col].values  # chuỗi 2015–2024
        ax.plot(tt.index, y / 1e3, color=c, lw=2, label=f"WorldPop 2015–{B} (ước tính)")  # đường lịch sử
        ax.plot([B] + list(ch.index), np.r_[y[-1], ch[k].values] / 1e3, color=c, lw=1.2, ls=":",  # số chiếu
                label=f"WorldPop chiếu {B + 1}–{FY}")  # (tiếp)
        mh = ETSModel(pd.Series(np.round(y, 6)), error="add", trend="add", damped_trend=True).fit(disp=False)  # khớp ETS cho tổng TP
        fr = mh.get_prediction(start=len(y), end=len(y) + FY - B - 1).summary_frame(alpha=0.2)  # dự báo kèm khoảng 80% (alpha = 0,2)
        nam = np.arange(B, FY + 1)  # trục năm dự báo
        ax.plot(nam, np.r_[y[-1], fr["mean"].values] / 1e3, color=INK, lw=1.5, ls="--",  # đường dự báo
                label="ETS(A,Ad,N) – tổng TP (khoảng 80%)")  # (tiếp)
        ax.fill_between(nam[1:], fr["pi_lower"] / 1e3, fr["pi_upper"] / 1e3, color=INK, alpha=.12, lw=0)  # dải 80%
        ax.scatter([FY], [fc[f"{k}_2030"].sum() / 1e3], s=24, color=c, edgecolor="white", zorder=5, label="Tổng dự báo theo xã")  # điểm tổng
        ax.set_title(ttl + " (nghìn người)", loc="left", fontsize=9, color=INK)  # tiêu đề khung
        ax.set_xticks(range(2015, FY + 1, 5))  # vạch năm
        ax.grid(color=GRID, lw=.5)  # lưới
        bo_khung(ax)  # bỏ khung trên, phải
    axs[0].legend(frameon=False, fontsize=6.5)  # chú giải
    fig.text(0.01, 0.005, "Sau 2024 là DỰ BÁO / SỐ CHIẾU, không phải số đo. File: commune_series.csv, forecast_total_2030.csv (A9)",  # nguồn
             fontsize=6, color=INK2)  # (tiếp)
    fig.tight_layout()  # căn lề
    luu(fig, "h5_du_bao_dan_so.png")  # lưu


def hinh_6():  # h6: xã giảm tiếp cận đến 2030 (chỉ vẽ khi có; không có thì xoá hình cũ)
    ac = doc("access_2030_change.csv")  # thay đổi tiếp cận 2030
    sub = ac[ac.giam_tiep_can].sort_values("thay_doi_pp")  # xã giảm
    (FIG / "h6_xa_giam_tiep_can_2030.png").unlink(missing_ok=True)  # xoá hình cũ (nếu lần này không có xã nào giảm)
    if len(sub) == 0:  # không có xã giảm
        return  # không vẽ
    fig, ax = plt.subplots(figsize=(7.2, 0.35 * len(sub) + 1.2), dpi=200)  # khung hình
    ax.barh(np.arange(len(sub)), sub.thay_doi_pp, color=C2, height=.6)  # thanh
    ax.set_yticks(np.arange(len(sub)), sub.ten_day_du, fontsize=7.5)  # nhãn trục y
    ax.axvline(0, color=INK2, lw=.6)  # trục 0
    ax.set_title(f"Xã/phường có tỷ lệ tiếp cận {CK} giảm đến 2030 ({len(sub)})", loc="left", fontsize=10, color=INK)  # tiêu đề
    fig.tight_layout()  # căn lề
    luu(fig, "h6_xa_giam_tiep_can_2030.png")  # lưu


def hinh_7(o, polys, st, diem):  # h7: các vị trí đặt thêm (doc_diem) và đường cong độ phủ của mô hình theo số vị trí K
    cur = doc("greedy_curve.csv")  # đường cong độ phủ
    xa_ = o.dist_m > MAIN_M  # ô ngoài ngưỡng chính
    fig, (ax, bx) = plt.subplots(1, 2, figsize=(7.2, 4.0), dpi=200, gridspec_kw={"width_ratios": [1.5, 1]})  # hai khung
    ax.scatter(o.lon[~xa_], o.lat[~xa_], c="#e9e8e4", s=.4, marker="s", linewidths=0)  # ô gần
    ax.scatter(o.lon[xa_], o.lat[xa_], c=C2, s=.8, marker="s", linewidths=0, label=f"Ô dân cách trạm > {CK}")  # ô xa
    ve_ranh_gioi(ax, polys, .3)  # viền xã
    ve_tram(ax, st, 12)  # trạm
    ve_sao(ax, diem, C1, s=60, linewidth=.8, zorder=6)  # sao
    for _, s_ in diem.iterrows():  # vòng phủ quanh từng điểm
        ax.add_patch(Ellipse((s_.lon, s_.lat), 2 * MAIN_M / (111320 * KLAT), 2 * MAIN_M / 111320,  # elip bán kính = ngưỡng chính
                             fill=False, color=C1, lw=.6, ls="--"))  # (tiếp)
        ax.annotate(str(int(s_.thu_tu)), (s_.lon, s_.lat), xytext=(4, 4), textcoords="offset points", zorder=8,  # số thứ tự, nằm trên ngôi sao bên cạnh
                    **(dict(fontsize=4.5) if len(diem) > 15 else dict(fontsize=7, weight="bold")))  # (tiếp) nhiều điểm (cách B, C) thì chữ nhỏ cho khỏi chồng
    lam_dep(ax)  # bỏ trục
    che_diem = ((diem.lon < 108.03) & (diem.lat < 16.0)).any()  # có điểm nằm ở góc dưới trái, đúng chỗ đặt chú giải
    cho_dat = dict(loc="upper left", bbox_to_anchor=(0, 0.02)) if che_diem else dict(loc="lower left")  # có thì dời chú giải xuống dưới bản đồ
    ax.legend(frameon=False, fontsize=6.5, markerscale=1.5, **cho_dat)  # chú giải
    ax.set_title(f"Vị trí đề xuất (tham lam, R = {CK})", loc="left", fontsize=9, color=INK)  # tiêu đề
    for mt, c_ in ((f"Dân {B}", C1), (f"Dân 60+ {B}", C2)):  # hai mục tiêu
        d = cur[cur.muc_tieu == mt]  # điểm của mục tiêu
        bx.plot(d.K, d[f"ty_le_{MK}km_pct"], marker="o", ms=3.5, lw=2, color=c_, label=mt)  # đường
    if MUC_TIEU_PCT:  # người dùng nhập mục tiêu % dân (cách B)
        bx.axhline(MUC_TIEU_PCT, color=INK2, lw=.9, ls="--", label=f"Mục tiêu {chu_so(MUC_TIEU_PCT)}%")  # kẻ ngang ở mức cần đạt
    if TONG_SO_TRAM > len(st):  # người dùng nhập tổng số trạm, nhiều hơn số đang có (cách C)
        k_chon = int(doc("so_diem_can_them.csv").so_diem_can_them.iloc[0])  # số điểm thật sự thêm (ít hơn số muốn nếu đã phủ hết)
        muon = "" if len(st) + k_chon == TONG_SO_TRAM else f" (muốn {TONG_SO_TRAM})"  # ghi thêm khi chỉ cần ít trạm hơn
        bx.axvline(k_chon, color=INK2, lw=.9, ls="--", label=f"Tổng {len(st) + k_chon} trạm{muon}")  # kẻ dọc ở số điểm thêm
    bx.set_xlabel("Số vị trí mới K")  # nhãn trục x
    bx.set_ylabel(f"% đối tượng trong {CK}")  # nhãn trục y
    bx.grid(color=GRID, lw=.5)  # lưới
    bx.legend(frameon=False, fontsize=6.5)  # chú giải
    bo_khung(bx)  # bỏ khung trên, phải
    bx.set_title("Độ phủ tăng thêm theo K", loc="left", fontsize=9, color=INK)  # tiêu đề
    chu = "greedy_sites.csv, greedy_curve.csv (giả định A10)" if set(diem.loai) <= {"Đề xuất"} else "diem_khao_sat.csv (A19), greedy_curve.csv (A10)"  # file nguồn
    fig.text(0.01, 0.005, f"File: {chu}", fontsize=6, color=INK2)  # ghi nguồn
    fig.tight_layout()  # căn lề
    luu(fig, "h7_de_xuat_vi_tri.png")  # lưu


# ======================= h8: BẢN ĐỒ HÀNH CHÍNH TRƯỚC 01/01/2025 (kèm 2 bảng phạm vi) =======================
def bang_xa_phuong(feats, st):  # 1 dòng / xã: số trên bản đồ h8, tâm, khung toạ độ, toạ độ trạm -> xa_phuong_56_toa_do.csv
    stx = st.set_index("ma_tram")  # trạm theo mã
    cm = []  # danh sách xã
    for f in feats:  # từng xã
        g, pr = shape(f["geometry"]), f["properties"]  # hình học, thuộc tính
        ma = pr["ma_tram"]  # mã trạm của xã
        c = g.centroid if g.contains(g.centroid) else g.representative_point()  # điểm đặt nhãn (tâm, hoặc điểm trong nếu tâm rơi ra ngoài)
        w_, s_, e_, n_ = g.bounds  # khung toạ độ
        cm.append(dict(so_tren_ban_do=int(ma[3:]), ma_tram=ma, ten_day_du=pr["ten_day_du"], quan_huyen=pr["quan_huyen"],  # dòng xã
                       loai_dv=pr["loai_dv"], dien_tich_km2=pr["dien_tich_km2"], lon_tam=round(c.x, 5), lat_tam=round(c.y, 5),  # (tiếp)
                       lon_min=round(w_, 5), lon_max=round(e_, 5), lat_min=round(s_, 5), lat_max=round(n_, 5),  # (tiếp)
                       nguon_ranh_gioi=pr["nguon_ranh_gioi"], lat_tram=stx.lat.get(ma), lon_tram=stx.lon.get(ma),  # (tiếp)
                       tram_trong_ranh_gioi_xa=stx.trong_ranh_gioi_xa.get(ma),  # (tiếp)
                       tram_cach_ranh_gioi_m=stx.kc_ngoai_ranh_gioi_m.get(ma), geom=g))  # (tiếp)
    cm = pd.DataFrame(cm).sort_values("so_tren_ban_do").reset_index(drop=True)  # bảng xã theo số thứ tự
    save_csv(cm.drop(columns="geom"), bang("xa_phuong_56_toa_do.csv"), S,  # ghi CSV
             note="56 xa/phuong truoc 01/01/2025: so tren ban do h8, tam, khung toa do")  # (tiếp)
    return cm  # bảng xã (còn cột hình học để vẽ)


def bang_pham_vi(cm, st):  # phạm vi toạ độ, diện tích, số đơn vị của Đà Nẵng cũ -> pham_vi_da_nang_cu.csv
    U = unary_union(list(cm.geom))  # hợp 56 xã
    W, S_, E, N = U.bounds  # khung toạ độ Đà Nẵng cũ
    n_p, n_x = int((cm.loai_dv == "Phường").sum()), int((cm.loai_dv == "Xã").sum())  # số phường, số xã
    nguon = "; ".join(sorted(cm.nguon_ranh_gioi.unique()))  # nguồn ranh giới
    pv = [("Kinh độ cực tây", round(W, 4), "độ Đông", cm.loc[cm.lon_min.idxmin(), "ten_day_du"]),  # bảng phạm vi
          ("Kinh độ cực đông", round(E, 4), "độ Đông", cm.loc[cm.lon_max.idxmax(), "ten_day_du"]),  # (tiếp)
          ("Vĩ độ cực nam", round(S_, 4), "độ Bắc", cm.loc[cm.lat_min.idxmin(), "ten_day_du"]),  # (tiếp)
          ("Vĩ độ cực bắc", round(N, 4), "độ Bắc", cm.loc[cm.lat_max.idxmax(), "ten_day_du"]),  # (tiếp)
          ("Kinh độ tâm hình học", round(U.centroid.x, 4), "độ Đông", ""),  # (tiếp)
          ("Vĩ độ tâm hình học", round(U.centroid.y, 4), "độ Bắc", ""),  # (tiếp)
          ("Bề ngang đông–tây", round((E - W) * 111.32 * KLAT, 1), "km", "xấp xỉ, tại vĩ độ 16,05"),  # (tiếp)
          ("Bề dọc bắc–nam", round((N - S_) * 110.6, 1), "km", "xấp xỉ"),  # (tiếp)
          ("Tổng diện tích 56 xã/phường", round(cm.dien_tich_km2.sum(), 1), "km²", "tính trên UTM 49N từ " + nguon),  # (tiếp)
          ("Số quận/huyện", cm.quan_huyen.nunique(), "đơn vị", "; ".join(f"{d} ({(cm.quan_huyen == d).sum()})" for d in DISTRICTS)),  # (tiếp)
          ("Số xã/phường", len(cm), "đơn vị", f"{n_p} phường, {n_x} xã – bản đồ hành chính trước 01/01/2025"),  # (tiếp)
          ("Số trạm y tế", len(st), "trạm", "mỗi xã/phường một trạm (A13)" if set(st.ma_tram) == set(cm.ma_tram) else "đã thêm hoặc bớt trạm (A20)")]  # (tiếp)
    save_csv(pd.DataFrame(pv, columns=["chi_so", "gia_tri", "don_vi", "ghi_chu"]), bang("pham_vi_da_nang_cu.csv"), S,  # ghi CSV
             note=f"pham vi 56 xa/phuong theo {nguon}")  # (tiếp)
    return (W, S_, E, N), n_p, n_x, nguon  # khung toạ độ, số phường, số xã, nguồn ranh giới


def ve_hanh_chinh(a, cm, quan_g, st, lw, chinh, fs, ms):  # vẽ bản đồ hành chính lên khung a (h8 dùng 2 lần: chính và phóng to)
    for _, r in cm.iterrows():  # tô từng xã theo màu quận
        a.add_collection(PolyCollection(cac_vong(r.geom), facecolors=C_DIST[r.quan_huyen], edgecolors="white", linewidths=lw))  # đa giác
    for gq in quan_g.values():  # viền quận
        for v in cac_vong(gq):  # từng vòng
            a.plot(v[:, 0], v[:, 1], color=INK, lw=0.9, alpha=.75)  # đường viền đậm
    a.scatter(st.lon, st.lat, s=ms, c=INK, edgecolor="white", linewidth=0.8, zorder=6)  # trạm
    for _, r in cm.iterrows():  # số thứ tự xã
        trong = ZOOM[0] <= r.lon_tam <= ZOOM[1] and ZOOM[2] <= r.lat_tam <= ZOOM[3]  # xã nằm trong khung phóng to
        if not (chinh and trong):  # bản đồ chính: xã trong khung phóng to chỉ đánh số ở hình phóng to
            a.text(r.lon_tam, r.lat_tam, str(r.so_tren_ban_do), ha="center", va="center", fontsize=fs, weight="bold",  # số
                   color=INK if r.quan_huyen == DISTRICTS[3] else "white", zorder=7, clip_on=True)  # (tiếp) màu chữ tương phản
    a.set_aspect(1 / KLAT)  # tỷ lệ kinh/vĩ đúng
    a.set_facecolor(SURF)  # nền


def nhan_kinh_do(v, _):  # nhãn trục kinh độ kiểu Việt Nam, ví dụ "108,20°Đ"
    return so_vn(v, 2) + "°Đ"  # chuỗi nhãn


def nhan_vi_do(v, _):  # nhãn trục vĩ độ kiểu Việt Nam, ví dụ "16,05°B"
    return so_vn(v, 2) + "°B"  # chuỗi nhãn


def chu_giai_quan(ky, cm):  # khung chú giải dạng chữ: màu từng quận và danh sách xã theo số trên bản đồ
    ky.axis("off")  # không vẽ trục
    ky.set_xlim(0, 1)  # toạ độ ngang 0–1
    ky.set_ylim(0, 1)  # toạ độ dọc 0–1
    ky.text(0, 1.0, "Quận/huyện (màu) và số trên bản đồ → xã/phường", fontsize=8.2, color=INK, va="top", weight="bold")  # tiêu đề
    yy, xx = 0.925, 0.0  # vị trí chữ
    for d in DISTRICTS:  # từng quận
        sub = cm[cm.quan_huyen == d]  # xã của quận
        if yy - (0.05 + 0.034 * int(np.ceil(len(sub) / 2))) < -0.03:  # hết chỗ cột trái
            yy, xx = 0.925, 0.5  # sang cột phải
        ky.add_patch(Rectangle((xx, yy - 0.026), 0.022, 0.026, fc=C_DIST[d], ec="none", transform=ky.transAxes, clip_on=False))  # ô màu
        ky.text(xx + 0.03, yy - 0.013, f"{d} ({len(sub)})", fontsize=6.9, color=INK, va="center", weight="bold")  # tên quận
        yy -= 0.045  # xuống dòng
        ten = [f"{r.so_tren_ban_do} {r.ten_day_du.replace('Phường ', '').replace('Xã ', '')}" for _, r in sub.iterrows()]  # danh sách xã
        for i in range(0, len(ten), 2):  # hai xã mỗi dòng
            ky.text(xx, yy, "  ·  ".join(ten[i:i + 2]), fontsize=6.0, color=INK2, va="center")  # chữ
            yy -= 0.034  # xuống dòng
        yy -= 0.012  # khoảng cách giữa các quận


def hinh_8(cm, st, khung, n_p, n_x, nguon):  # h8: bản đồ hành chính 56 xã/phường, 7 quận/huyện, 56 trạm (trước 01/01/2025)
    W, S_, E, N = khung  # khung toạ độ Đà Nẵng cũ
    fig = plt.figure(figsize=(12.4, 7.0), dpi=200, facecolor=SURF)  # khung hình lớn
    gs = fig.add_gridspec(2, 2, width_ratios=[1.75, 1], height_ratios=[1, 1.15], left=0.045, right=0.985, top=0.885,  # bố cục
                          bottom=0.085, wspace=0.05, hspace=0.12)  # (tiếp)
    ax, zx, ky = fig.add_subplot(gs[:, 0]), fig.add_subplot(gs[0, 1]), fig.add_subplot(gs[1, 1])  # bản đồ chính, phóng to, chú giải
    quan_g = {d: unary_union(list(cm.loc[cm.quan_huyen == d, "geom"])) for d in DISTRICTS}  # hình học từng quận
    ve_hanh_chinh(ax, cm, quan_g, st, 0.5, True, 6.4, 13)  # bản đồ chính
    ax.set_xlim(W - 0.02, E + 0.02)  # khung ngang
    ax.set_ylim(S_ - 0.03, N + 0.02)  # khung dọc
    ax.grid(color=GRID, lw=.6)  # lưới
    ax.set_axisbelow(True)  # lưới nằm dưới
    ax.xaxis.set_major_formatter(nhan_kinh_do)  # nhãn kinh độ
    ax.yaxis.set_major_formatter(nhan_vi_do)  # nhãn vĩ độ
    ax.tick_params(labelsize=7)  # cỡ chữ nhãn
    ax.add_patch(Rectangle((ZOOM[0], ZOOM[2]), ZOOM[1] - ZOOM[0], ZOOM[3] - ZOOM[2], fill=False, ec=INK, lw=1,  # khung phóng to
                           ls=(0, (4, 2)), zorder=7))  # (tiếp)
    thanh_ty_le(ax, W + 0.005, S_ - 0.018)  # thước tỷ lệ
    ax.legend(handles=[Line2D([], [], marker="o", ls="", mfc=INK, mec="white", ms=5, label=f"Trạm y tế xã/phường ({len(st)})"),  # chú giải
                       Line2D([], [], color=INK, lw=0.9, label="Ranh giới quận/huyện")], loc="lower right", fontsize=7)  # (tiếp)
    ve_hanh_chinh(zx, cm, quan_g, st, 0.7, False, 6.4, 7)  # hình phóng to
    zx.set_xlim(ZOOM[0], ZOOM[1])  # khung ngang phóng to
    zx.set_ylim(ZOOM[2], ZOOM[3])  # khung dọc phóng to
    zx.set_xticks([])  # bỏ vạch chia
    zx.set_yticks([])  # bỏ vạch chia
    zx.set_title("Lõi đô thị (phóng to)", loc="left", fontsize=8.5, color=INK)  # tiêu đề
    chu_giai_quan(ky, cm)  # khung chú giải dạng chữ
    fig.suptitle(f"Đà Nẵng trước 01/01/2025: {len(cm)} xã/phường, 7 quận/huyện và {len(st)} trạm y tế", x=0.045, ha="left", fontsize=12.5,  # tiêu đề lớn
                 color=INK, weight="bold")  # (tiếp)
    fig.text(0.045, 0.917, f"Phạm vi: {so_vn(W, 4)}–{so_vn(E, 4)}° Đông, {so_vn(S_, 4)}–{so_vn(N, 4)}° Bắc · "  # phụ đề
             f"{so_vn(cm.dien_tich_km2.sum(), 1)} km² · {n_p} phường, {n_x} xã", fontsize=8.5, color=INK2)  # (tiếp)
    fig.text(0.045, 0.018, f"Ranh giới: {nguon} (chỉ dùng học thuật). Trạm: toạ độ nhóm nhập tay (A13). "  # nguồn
             "File: xa_phuong_56_toa_do.csv, pham_vi_da_nang_cu.csv", fontsize=6.3, color=INK2)  # (tiếp)
    luu(fig, "h8_ban_do_hanh_chinh_truoc_2025.png", "ban do hanh chinh 56 xa/phuong truoc 01/01/2025")  # lưu


# ======================= h9: TRƯỚC / SAU KHI THÊM K ĐIỂM ĐỀ XUẤT (kèm bảng) =======================
def lop_truoc_sau(o, sk):  # lớp khoảng cách của từng ô TRƯỚC và SAU khi thêm các điểm sk (thêm cột o["dist_sau"])
    xy_o = np.column_stack(utm49n(o.lon.values, o.lat.values))  # toạ độ mét của các ô
    kc = cKDTree(sk[["x_m", "y_m"]].values).query(xy_o)[0] if len(sk) else np.inf  # tới điểm thêm gần nhất (không có điểm nào: vô cùng)
    o["dist_sau"] = np.minimum(o.dist_m.values, kc)  # tới trạm/điểm gần nhất sau khi thêm
    return {k_: np.digitize(o[c].values, MOC_LOP, right=True) for k_, c in (("truoc", "dist_m"), ("sau", "dist_sau"))}  # lớp trước / sau


def bang_truoc_sau(o, lop_k, tong, K):  # dân theo lớp khoảng cách trước / sau -> ban_do_truoc_sau_de_xuat.csv
    rows = []  # bảng so sánh
    for i, lb in enumerate(NHAN_LOP):  # từng lớp
        r = dict(lop_khoang_cach=lb)  # dòng
        for k_ in ("truoc", "sau"):  # trước, sau
            v = o.loc[lop_k[k_] == i, P].sum()  # dân của lớp
            r[f"dan_{k_}"], r[f"ty_le_{k_}_pct"] = round(v), round(100 * v / tong, 2)  # số dân, tỷ lệ
        r["thay_doi_dan"] = r["dan_sau"] - r["dan_truoc"]  # thay đổi
        rows.append(r)  # thêm
    p3 = {k_: 100 * o.loc[o[c] <= MAIN_M, P].sum() / tong for k_, c in (("truoc", "dist_m"), ("sau", "dist_sau"))}  # % trong ngưỡng chính
    xa5 = {k_: o.loc[o[c] > WHITE_M, P].sum() for k_, c in (("truoc", "dist_m"), ("sau", "dist_sau"))}  # dân vùng trắng
    rows.append(dict(lop_khoang_cach=f"Trong {CK} (KPI chính)", dan_truoc=round(tong * p3["truoc"] / 100),  # dòng KPI chính
                     ty_le_truoc_pct=round(p3["truoc"], 2), dan_sau=round(tong * p3["sau"] / 100),  # (tiếp)
                     ty_le_sau_pct=round(p3["sau"], 2), thay_doi_dan=round(tong * (p3["sau"] - p3["truoc"]) / 100)))  # (tiếp)
    bs = pd.DataFrame(rows)  # bảng
    bs.insert(0, "so_diem_de_xuat", K)  # thêm cột số điểm ở đầu
    save_csv(bs, bang("ban_do_truoc_sau_de_xuat.csv"), S, note=f"dan {B} theo lop khoang cach, truoc va sau khi them {K} diem")  # ghi CSV
    return p3, xa5  # % trong ngưỡng chính, dân vùng trắng (trước / sau)


CHO_NHAN = ((7, 6, "left", 0), (7, -6, "left", 0), (0, 9, "center", .5), (0, -9, "center", .5), (-7, 6, "right", 1), (-7, -6, "right", 1))  # các chỗ đặt nhãn: lệch ngang, lệch dọc, canh chữ, phần nhãn nằm bên trái ngôi sao


def goc_dat_nhan(a, x, y, chu, da_dat):  # chọn chỗ đặt nhãn quanh ngôi sao ở (x, y): không đè lên chữ hay ngôi sao khác, không ra ngoài mép phải
    rong, cao = 4.6 * len(chu), 9  # cỡ ước lượng của nhãn
    for dx, dy, canh, phan_trai in CHO_NHAN:  # thử lần lượt: phải trên, phải dưới, ngay trên, ngay dưới, trái trên, trái dưới
        trai, duoi = x + dx - rong * phan_trai, y + dy - cao * (dy < 0)  # góc dưới trái của nhãn nếu đặt ở chỗ này
        bi_de = any(trai < t + r and t < trai + rong and abs(duoi - d) < cao for t, d, r in da_dat)  # có đè lên thứ đã vẽ không
        if not bi_de and trai + rong <= a.get_window_extent().x1 * 72 / a.figure.dpi:  # không đè, không vượt mép phải
            break  # dùng chỗ này
    da_dat.append((trai, duoi, rong))  # nhớ chỗ đã dùng
    return dx, dy, canh  # độ lệch của nhãn so với ngôi sao, cách canh chữ


def ve_diem_de_xuat(a, sk):  # vẽ các điểm đặt thêm: vòng phủ, nhãn tên xã, ngôi sao
    a.apply_aspect()  # chốt khung bản đồ để tính đúng chỗ đặt nhãn
    sao = a.transData.transform(sk[["lon", "lat"]].values) * 72 / a.figure.dpi  # vị trí các ngôi sao trên hình, tính bằng điểm in như cỡ chữ
    da_dat = [(x - 4.5, y - 4.5, 9) for x, y in sao]  # chỗ đã có hình: các ngôi sao, rồi thêm dần các nhãn (trái, dưới, rộng)
    nhieu = len(sk) > 15  # mục tiêu cao có thể cần vài chục điểm
    for (_, s_), (x, y) in zip(sk.iterrows(), sao):  # từng điểm
        a.add_patch(Ellipse((s_.lon, s_.lat), 2 * MAIN_M / (111320 * KLAT), 2 * MAIN_M / 110600, fill=False, ec=C2, lw=1,  # vòng phủ
                            ls=(0, (4, 2)), zorder=6))  # (tiếp)
        chu = f"{int(s_.thu_tu)}  {s_.xa}".replace("Xã ", "").replace("Phường ", "")  # số thứ tự, tên xã ngắn
        chu = chu.split()[0] if nhieu else chu  # nhiều điểm thì chỉ ghi số thứ tự cho khỏi chồng chữ
        dx, dy, canh = goc_dat_nhan(a, x, y, chu, da_dat)  # nhãn nằm bên nào của ngôi sao
        a.annotate(chu, (s_.lon, s_.lat), xytext=(dx, dy), textcoords="offset points", fontsize=7.2, weight="bold", zorder=8,  # nhãn
                   ha=canh, va="top" if dy < 0 else "baseline")  # (tiếp) chữ mọc ra phía ngoài ngôi sao
    ve_sao(a, sk, C2, s=45 if nhieu else 95, linewidth=0.9, zorder=7)  # sao


def hinh_9(o, polys, st, sk, khung):  # h9: hai bản đồ trước / sau khi đặt thêm các điểm đang dùng (sk)
    W, S_, E, N = khung  # khung toạ độ Đà Nẵng cũ
    K, n_td = len(sk), int((sk.loai == "Thực địa").sum())  # số điểm đang vẽ, trong đó có bao nhiêu vị trí thực địa
    chu_k = f"{K} điểm đề xuất" + (f" ({n_td} thực địa)" if n_td else "")  # cách gọi trong tiêu đề
    lop_k = lop_truoc_sau(o, sk)  # lớp khoảng cách trước / sau
    tong = o[P].sum()  # tổng dân
    p3, xa5 = bang_truoc_sau(o, lop_k, tong, K)  # bảng so sánh
    fig, axs = plt.subplots(1, 2, figsize=(12.4, 6.0), dpi=200, facecolor=SURF)  # hai bản đồ
    fig.subplots_adjust(left=0.01, right=0.99, top=0.83, bottom=0.2, wspace=0.02)  # lề
    for a, k_, ttl in ((axs[0], "truoc", f"TRƯỚC: {len(st)} trạm hiện có"), (axs[1], "sau", f"SAU: {len(st)} trạm + {chu_k}")):  # 2 bản đồ
        a.scatter(o.lon, o.lat, c=[C_SEQ[c] for c in lop_k[k_]], s=0.75, marker="s", linewidths=0, rasterized=True)  # ô theo lớp
        ve_ranh_gioi(a, polys, .25)  # viền xã
        a.scatter(st.lon, st.lat, s=14, c=INK, edgecolor="white", linewidth=0.8, zorder=6)  # trạm
        a.set_xlim(W - 0.015, E + 0.015)  # khung ngang
        a.set_ylim(S_ - 0.02, N + 0.015)  # khung dọc
        lam_dep(a)  # bỏ trục
        a.set_facecolor(SURF)  # nền
        if k_ == "sau":  # bản đồ sau: vẽ điểm đề xuất (vẽ khi khung bản đồ đã chốt)
            ve_diem_de_xuat(a, sk)  # vòng phủ, nhãn, sao
        hs = [Patch(color=C_SEQ[i], label=f"{NHAN_LOP[i]}: {so_vn(100 * o.loc[lop_k[k_] == i, P].sum() / tong, 1)}% dân")  # chú giải
              for i in range(len(NHAN_LOP))]  # (tiếp) từng lớp
        a.legend(handles=hs, loc="upper left", bbox_to_anchor=(0, -0.01), ncol=3, frameon=False, fontsize=7.4,  # chú giải
                 title="Khoảng cách tới trạm/điểm gần nhất", title_fontsize=7.8)  # (tiếp)
        a.set_title(ttl, loc="left", fontsize=10.5, color=INK, weight="bold", pad=20)  # tiêu đề
        a.text(0, 1.012, f"{so_vn(p3[k_], 2)}% dân trong {CK}  ·  {so_vn(xa5[k_], 0)} người cách trên {CW}",  # phụ đề
               transform=a.transAxes, fontsize=8.6, color=INK2, va="bottom")  # (tiếp)
    fig.suptitle(f"Tiếp cận trạm y tế trước và sau khi thêm {K} điểm đề xuất – dân số {B}", x=0.01, ha="left", fontsize=12.5,  # tiêu đề lớn
                 color=INK, weight="bold")  # (tiếp)
    chu = ("Điểm đề xuất do thuật toán tham lam chọn (A10), chưa xét quỹ đất. File: ban_do_truoc_sau_de_xuat.csv, greedy_sites.csv"  # chưa khảo sát
           if set(sk.loai) <= {"Đề xuất"} else "Sao xanh lá: vị trí thực địa. Sao cam: vị trí gợi ý chưa khảo sát, đã dời tới nơi tới được (A10, A19). "  # đã khảo sát
           "Chưa xét quỹ đất. File: ban_do_truoc_sau_de_xuat.csv, diem_khao_sat.csv")  # (tiếp)
    fig.text(0.01, 0.012, f"Khoảng cách đường chim bay. {chu}", fontsize=6.3, color=INK2)  # ghi nguồn
    luu(fig, "h9_truoc_sau_de_xuat.png", f"ban do truoc/sau khi them {K} diem de xuat")  # lưu
    so_hinh = len(list(FIG.glob("h*.png")))  # đếm hình thật có trong thư mục (h6 chỉ vẽ khi có xã giảm tiếp cận)
    log.info("Da ve %d hinh; truoc/sau %d diem: trong %s %.2f%% -> %.2f%%", so_hinh, K, CK, p3["truoc"], p3["sau"])  # in


# ======================= TỪ ĐIỂN DỮ LIỆU, KIỂM TRA SỔ, SỐ LIỆU CHỐT =======================
def tu_dien():  # từ điển dữ liệu: các bảng của hồ dữ liệu và bảng kết quả chính
    WP, OSM = "WorldPop Global2 R2025A (CC BY 4.0)", "© OpenStreetMap contributors (ODbL 1.0)"  # nhãn nguồn
    D = [  # (tầng, tập dữ liệu, trường, kiểu, ý nghĩa, nguồn, quy tắc chất lượng, mức nhạy cảm)
        ("bronze", "worldpop/pop_100m_raw.csv", "year, row, col, pop_raw", "số", "Giá trị pixel 100 m THÔ từng năm; -99999 là NoData", WP, "NoData/ngoài 56 xã -> excluded (không phải lỗi)", "Thấp (mô hình)"),  # tầng bronze: worldpop/pop_100m_raw.csv
        ("bronze", "worldpop/pop_1km_raw.csv", "year, k1_row, k1_col, bien, gia_tri", "số/chuỗi", "Lưới 1 km: tổng dân (pop) và 7 nhóm tuổi t_60…t_90, 2015–2030 (2025–2030 là số chiếu)", WP, "bien ∈ 8 giá trị; năm ∈ 2015–2030", "Trung bình (nhóm tuổi)"),  # tầng bronze: worldpop/pop_1km_raw.csv
        ("bronze", "co_so_y_te/tyt_raw.csv", "dong_excel, cot1, cot2, cot3", "chuỗi", "Nguyên văn file toạ độ trạm nhập tay (cả dòng tiêu đề, dòng tên quận)", "Nhóm nhập tay, kiểm tra theo congdulieu.vn 12/12/2024 (A13)", "cot3 đúng mẫu 'vĩ độ, kinh độ', trong hộp bao; tên khớp danh mục", "Công khai"),  # tầng bronze: co_so_y_te/tyt_raw.csv
        ("bronze", "co_so_y_te/cskcb_raw.csv", "ma_cs, ten_cs, tuyen, hang, cap, diem, dia_chi, toa_do", "chuỗi", "Nguyên văn danh sách 30 CSKCB của Sở Y tế", "Người dùng cung cấp (A17)", "toạ độ đọc được, trong hộp bao; mã không trùng", "Công khai"),  # tầng bronze: co_so_y_te/cskcb_raw.csv
        ("bronze", "tra_cuu_khong_gian/o_luoi_100m.csv", "row, col, cell_id, lon, lat, x_m, y_m, ma_tram, k1_row, k1_col, elev_m, slope_deg, nut_duong, kc_ra_duong_m", "số/chuỗi", "Mọi pixel 100 m trong hộp bao: xã chứa tâm pixel (rỗng = ngoài 56 xã), ô 1 km, độ cao, nút đường gần nhất", "GADM 4.1 (A12); AWS Terrain Tiles; " + OSM, "khoá không trùng; toạ độ trong hộp bao; mã xã ∈ danh mục", "Công khai"),  # tầng bronze: tra_cuu_khong_gian/o_luoi_100m.csv
        ("bronze", "tra_cuu_khong_gian/duong_nut.csv, duong_canh.csv", "nut, x_m, y_m / i, j, dai_m, phut", "số", "Đồ thị đường xe máy (thành phần liên thông lớn nhất); thời gian theo tốc độ giả định", OSM + " (A6)", "cạnh trỏ tới nút có thật; độ dài > 0", "Công khai"),  # tầng bronze: tra_cuu_khong_gian/duong_nut.csv, duong_canh.csv
        ("silver", "quarantine_records / excluded_records", "nguon, loai, ly_do, khoa, ban_ghi", "chuỗi", "Dòng không vào bảng sạch: LOI_DU_LIEU (lỗi thật) -> quarantine, có nguyên văn ban_ghi; NGOAI_PHAM_VI (NoData, ngoài 56 xã) -> excluded, chỉ khoá tham chiếu (ban_ghi rỗng, tra lại Bronze theo khoa)", "b2_kiem_tra_lam_sach.py", "ly_do có thể nhiều mã nối bằng ';'", "Thấp"),  # tầng silver: quarantine_records / excluded_records
        ("silver", "dim_o_luoi (theo ma_quan)", "cell_id, ma_tram, ma_quan, lon, lat, x_m, y_m, elev_m, slope_deg, nut_duong, kc_ra_duong_m", "số/chuỗi", "Ô 100 m có dân (> 0 ở ít nhất một năm) trong 56 xã", "b3_bien_doi.py", "41 nghìn ô; mỗi ô thuộc đúng 1 xã", "Công khai"),  # tầng silver: dim_o_luoi (theo ma_quan)
        ("silver", "fact_dan_so_o_nam (theo year, ma_quan)", "cell_id, ma_tram, year, pop, pop60, share60", "số", "Dân và dân 60+ từng ô từng năm 2015–2024 (60+ theo tỷ lệ ô 1 km, A3)", WP, "pop ≥ 0; pop60 ≤ pop", "Thấp"),  # tầng silver: fact_dan_so_o_nam (theo year, ma_quan)
        ("silver", f"o_luoi_tiep_can_{B} (theo ma_quan)", "dist_m, tram_gan_nhat, net_dist_m, net_time_min, net_station, kc_cskcb_m, kc_cskcb_duong_m, tg_cskcb_phut, detour, nhom", "số/chuỗi", "Một dòng / ô có dân năm 2024: khoảng cách chim bay và đường đi tới TYT và CSKCB gần nhất", "b3_bien_doi.py", "net_dist_m ≥ dist_m (bất đẳng thức tam giác)", "Thấp"),  # tầng silver: o_luoi_tiep_can_2024
        ("silver", "dim_tram, dim_cskcb, dim_xa", "toạ độ WGS84 + UTM 49N; nhóm địa bàn (A7)", "số/chuỗi", "Danh mục trạm (mặc định 56, đổi được – A20), 30 CSKCB, 56 xã sau làm sạch", "b3_bien_doi.py", "mỗi trạm thuộc một xã (ma_xa)", "Công khai"),  # tầng silver: dim_tram, dim_cskcb, dim_xa
        ("gold", "fact_health_access_yearly (theo year)", f"ma_tram, year, dan, ty_le_trong_{'/'.join(ma_so(k) for k in THRESH_KM)}km_pct, kc_trung_vi_m, kc_p95_m, {COT_XA}…", "số", "KPI tiếp cận theo xã x năm 2015–2024 (giữ các trạm hiện nay, A14)", "b4_tong_hop.py", "tỷ lệ 0–100", "Công khai (số tổng hợp)"),  # tầng gold: fact_health_access_yearly (theo year)
        ("gold", "kpi_tong_hop, kpi_theo_nam, kpi_theo_xa, kpi_theo_nhom, kpi_theo_quan, tram_vung_phuc_vu", "chi_so, gia_tri… / cột KPI", "số/chuỗi", "Bảng KPI năm 2024 và theo năm; bản CSV cùng tên *_spark.csv trong outputs/tables", "b4_tong_hop.py", "khớp bộ số 19/11/2026 (doi_soat_spark.csv)", "Công khai (số tổng hợp)"),  # tầng gold: kpi_tong_hop, kpi_theo_nam, kpi_theo_xa, kpi_theo_nhom, kpi_theo_quan, tram_vung_phuc_vu
        ("gold", f"fact_khoang_cach_o_{B}, fact_khoang_cach_tyt_cskcb", "khoảng cách ô -> cơ sở; ma trận 56 TYT x 30 CSKCB", "số", "Ma trận khoảng cách phục vụ bản đồ", "b3_bien_doi, b4_tong_hop", "≥ 0", "Thấp"),  # tầng gold: ma trận khoảng cách
        ("gold", "vung_lom_tiep_can, fact_optimal_facility_placement, kich_ban_nq1251, kich_ban_gop_tram, tyt_cskcb", "xem CSV cùng nội dung", "số/chuỗi", "Vùng lõm (A8, A18), điểm đặt mới (A10), kịch bản gộp NQ 1251, gộp theo quy tắc so với NQ 1251 (A22), TYT và CSKCB (A15)", "b4_tong_hop.py", "điểm đề xuất chưa xét quỹ đất; danh sách A15 là danh sách rà soát", "Nội bộ – chưa công bố"),  # tầng gold: vung_lom_tiep_can, fact_optimal_facility_placement, kich_ban_nq1251, tyt_cskcb
        ("gold", "fact_access_forecast_2030", f"dan_2030, dan_2030_lo80/hi80, ty_le_{MK}km_2030…", "số", "DỰ BÁO 2030 theo 56 xã cũ (file riêng, không trộn với KPI 2015–2024)", "b4_du_bao.py (A9)", "lo80 ≤ dự báo ≤ hi80", "Thấp"),  # tầng gold: fact_access_forecast_2030
        ("outputs", "dan_cu_luoi_100m.csv", "cell_id, lon, lat, ma_tram, nhom, pop_2015…pop_2024, share60_src, share60_2024, pop60_2024, elev_m, slope_deg", "số/chuỗi", "Lưới dân cư 100 m dạng CSV (mở bằng Excel)", WP + " (A2, A3)", "cùng tập ô với dim_o_luoi", "Thấp"),  # tầng outputs: dan_cu_luoi_100m.csv
        ("outputs", "tiep_can_luoi_100m.csv", "dist_m, dist_m_chi_osm, net_dist_m, net_time_min, net_station, snap_cell_m, detour, kc_cskcb_m, kc_cskcb_duong_m, tg_cskcb_phut", "số", "Khoảng cách từng ô (dist_m_chi_osm giữ tên cũ: chỉ dùng trạm có toạ độ thực – A5)", "b5_ghi.py", "đơn vị m, phút", "Thấp"),  # tầng outputs: tiep_can_luoi_100m.csv
        ("outputs", "diem_khao_sat.csv (phần gợi ý)", f"lat, lon, loai_diem, ly_do_thay, dan_phu_them, giu_lai_pct, {COT_DOI}, duong_gan_nhat, lat_khu_dan, lon_khu_dan, {COT_KHU}, google_maps", "số/chuỗi", f"Nơi nên tới khảo sát cho {len(doc('greedy_sites.csv').head(KS_SO_DIEM))} điểm đề xuất đầu tiên: điểm mô hình, hoặc điểm thay thế khi điểm mô hình khó tới (A19); bản đồ cùng nội dung: diem_khao_sat.kml", "diem_khao_sat.py", "chưa xét quỹ đất, quy hoạch, ngập lụt, quyền ra vào", "Nội bộ – chưa công bố"),  # tầng outputs: diem_khao_sat.csv
        ("outputs", "diem_khao_sat.csv (phần thực địa)", "toa_do_thuc_dia, ket_qua_khao_sat, trang_thai, luu_y, lat_dung, lon_dung, xa_dung, cach_goi_y_m, dan_phu_them_dung", "số/chuỗi", "Kết quả khảo sát nhập ở data/khao_sat/diem_khao_sat.xlsx; *_dung = vị trí đang dùng để vẽ h7, h9 và tính độ phủ (trống = điểm bị loại); ghi chú chỉ lưu trong file Excel", "Người khảo sát nhập tay", "toạ độ đọc được và nằm trong hộp bao; sai thì trang_thai = LỖI NHẬP", "Nội bộ – chưa công bố"),  # tầng outputs: phần người dùng nhập
        ("outputs", "do_phu_khao_sat.csv", "phuong_an, so_tram, so_diem_them, ty_le_trong_…km_pct, ty_le_…_mang_duong_pct, ty_le_toi_tram_…_phut_pct", "số/chuỗi", "So độ phủ: hiện tại, thêm điểm mô hình, thêm điểm gợi ý, thêm các vị trí đang dùng sau khảo sát", "diem_khao_sat.py", "dòng hiện tại phải khớp kpi_tong_hop_spark.csv", "Nội bộ – chưa công bố"),  # tầng outputs: do_phu_khao_sat.csv
        ("outputs", "so_diem_can_them.csv", f"truong_hop, muc_pct, so_diem_can_them, tong_so_tram, ty_le_{MK}km_pct, dan_con_ngoai, diem_cuoi_phu_them, dat_duoc", "số/chuỗi", "Cần thêm bao nhiêu điểm: dòng đầu là cách người dùng chọn trong tham_so.toml, các dòng sau là từng mức % dân; dat_duoc = False: không đạt được, hoặc chỉ cần ít điểm hơn", "b4_khuyen_nghi.py (A10, A21)", "dùng thứ tự của thuật toán tham lam, chưa xét quỹ đất", "Nội bộ – chưa công bố"),  # tầng outputs: so_diem_can_them.csv
        ("outputs", "phuong_an_gop_tram.csv", f"thu_tu_xet, ma_tram, ten_tram, quan_huyen, {COT_CSKCB_GOP}, dan_phuc_vu, ket_luan, ly_do, tram_nhan_chinh, kc_toi_tram_nhan_m, di_xa_them_tb_m, xa_bi_gop_nq1251", "số/chuỗi", "Từng ứng viên gộp trạm (A15): Nên gộp / Giữ lại theo 3 điều kiện của A22, trạm nhận phần lớn dân, quãng đường đi thêm", "b4_khuyen_nghi.py (A15, A22)", "chỉ xét khoảng cách và số dân, chưa xét năng lực trạm: để rà soát, không phải đề nghị đóng trạm", "Nội bộ – chưa công bố"),  # tầng outputs: phuong_an_gop_tram.csv
        ("outputs", "so_sanh_gop_tram_nq1251.csv", f"kich_ban, so_tram, so_tram_bo, {COT_TRONG}, {COT_DUONG}, {COT_PHUT}, {COT_XA}, dan_mat_phu_{MK}km, dan_doi_tram, kc_tb_m, kc_trung_vi_m, dan_tram_dong_nhat, so_tram_bo_trung_nq1251", "số/chuỗi", "Tỷ lệ tính lại cho 4 mạng lưới: hiện trạng, gộp theo quy tắc, NQ 1251 giữ trạm tốt nhất / kém nhất mỗi nhóm", "b4_khuyen_nghi.py (A22)", "dòng hiện trạng phải khớp kpi_tong_hop_spark.csv", "Nội bộ – chưa công bố"),  # tầng outputs: so_sanh_gop_tram_nq1251.csv
        ("outputs", "cham_diem_tram.csv", "loai, hang, ma_tram, ten_tram, xa, dan_phuc_vu, dan_chi_tram_nay_phu, di_xa_them_tb_m, tram_khac_gan_nhat, cach_tram_khac_m, nhan_xet", "số/chuỗi", "Mỗi trạm đang có và mỗi điểm đề xuất quan trọng tới đâu với độ phủ; hang 1 = thiếu nó thì nhiều dân ra ngoài ngưỡng nhất (trạm đang có) hoặc nên đặt trước nhất (điểm đề xuất)", "b4_khuyen_nghi.py (A16, A21)", "chấm từng trạm riêng lẻ: dùng để rà soát, không phải đề nghị đóng trạm", "Nội bộ – chưa công bố"),  # tầng outputs: cham_diem_tram.csv
        ("outputs", "tham_so_da_dung.csv", "tham_so, mo_ta, gia_tri, mac_dinh, da_doi", "số/chuỗi", "Tham số (tham_so.toml) và mã file trạm, file CSKCB dùng trong lần chạy Spark gần nhất", "b5_ghi.py", "da_doi = True: khác cấu hình đã chốt 19/11/2026", "Công khai"),  # tầng outputs: tham_so_da_dung.csv
        ("outputs", "qa_official_population.csv", f"lech_pct, {COT_LECH_HEP}, {COT_LECH_A11}, canh_bao", "số/chuỗi", f"So WorldPop với số liệu NQ 1251: quy tắc ±{chu_so(POP_TOL_CANH_BAO_PCT)}% chỉ CẢNH BÁO, ±{chu_so(POP_TOL_A11_PCT)}% là ngưỡng A11", "b2_kiem_tra_lam_sach.py", "không cách ly vì WorldPop là ước tính mô hình", "Công khai"),  # tầng outputs: qa_official_population.csv
    ]  # hết danh sách
    td = pd.DataFrame(D, columns=["tang", "tap_du_lieu", "ten_truong", "kieu", "y_nghia", "nguon", "quy_tac_chat_luong", "muc_nhay_cam"])  # bảng từ điển
    td = td[["tap_du_lieu", "ten_truong", "kieu", "y_nghia", "nguon", "quy_tac_chat_luong", "muc_nhay_cam", "tang"]]  # giữ thứ tự cột cũ, cột mới "tang" ở cuối
    save_csv(td, bang("tu_dien_du_lieu.csv"), S, note="tu dien bang Bronze / Silver / Gold va bang ket qua chinh")  # ghi CSV


def kiem_tra_so():  # kiểm tra sổ run_manifest: mỗi bảng/hình còn đúng SHA-256 lúc ghi không -> kiem_tra_run_manifest.csv
    so = pd.read_csv(RUN_MANIFEST, encoding="utf-8")  # đọc toàn bộ sổ
    con = so.file.map(lambda f: (ROOT / f).exists())  # dòng nào còn file thật
    if (~con).any():  # có dòng trỏ tới file đã bị xoá / chuyển đi (ví dụ kết quả của phiên bản cũ)
        log.info("Bo %d dong so run_manifest tro toi file khong con ton tai: %s", int((~con).sum()), ", ".join(so.file[~con].head(10)))  # in
        so[con].to_csv(RUN_MANIFEST, index=False, encoding="utf-8")  # ghi lại sổ chỉ gồm file còn tồn tại
    man = so[con].drop_duplicates("file", keep="last").set_index("file")  # sổ kết quả, mỗi file một dòng
    rows = []  # kết quả kiểm tra
    for p in sorted(list(TAB.rglob("*.csv")) + list(FIG.glob("*.png"))):  # mọi bảng (trong mọi thư mục bước) và hình
        rel = str(p.relative_to(ROOT))  # đường dẫn tương đối
        if p.name in ("so_lieu_chot.csv", "kiem_tra_run_manifest.csv"):  # hai file do chính bước này ghi
            continue  # bỏ qua
        if rel not in man.index:  # chưa đăng ký
            rows.append(dict(file=rel, co_trong_so=False, sha256_khop=None, script="", created_utc="",  # ghi lại
                             trang_thai="CẦN XEM – chưa đăng ký"))  # (tiếp)
            continue  # sang file khác
        m = man.loc[rel]  # dòng sổ
        khop = sha256(p) == m.sha256  # SHA-256 còn khớp không
        rows.append(dict(file=rel, co_trong_so=True, sha256_khop=khop, script=m.script, created_utc=m.created_utc,  # ghi lại
                         trang_thai="ĐẠT" if khop else "CẦN XEM – file đổi sau khi đăng ký"))  # (tiếp)
    kt = pd.DataFrame(rows)  # bảng kiểm tra
    save_csv(kt, bang("kiem_tra_run_manifest.csv"), S, note="doi chieu SHA-256 moi file ket qua voi run_manifest.csv")  # ghi CSV
    log.info("Kiem tra run_manifest: %d file, %d DAT, %d CAN XEM", len(kt), int((kt.trang_thai == "ĐẠT").sum()),  # in
             int((kt.trang_thai != "ĐẠT").sum()))  # (tiếp)
    return man, dict(zip(kt.file, kt.trang_thai))  # sổ (mỗi file một dòng), trạng thái theo file


def dong_chot(man, tt_file, nhom, chi_so, gia_tri, don_vi, file, cach_lay):  # một dòng số liệu chốt: con số + file nguồn + SHA-256
    rel = file if file.startswith("data/") else str(bang(file).relative_to(ROOT))  # đường dẫn tương đối của file nguồn
    m = man.loc[rel] if rel in man.index else None  # dòng sổ
    return dict(nhom=nhom, chi_so=chi_so, gia_tri=gia_tri, don_vi=don_vi, file=rel, cach_lay=cach_lay,  # dòng
                script=m.script if m is not None else "", created_utc=m.created_utc if m is not None else "",  # (tiếp) script, giờ ghi
                sha256_file=m.sha256 if m is not None else "",  # (tiếp) mã SHA-256 lúc ghi
                trang_thai_file=tt_file.get(rel, "ĐẠT" if rel.startswith("data/reference/") else "CẦN XEM – chưa đăng ký"))  # (tiếp)


# Bốn hàm dưới đây mỗi hàm trả một nhóm số liệu chốt, mỗi số là: (nhóm, chỉ số, giá trị, đơn vị, file nguồn, cách lấy)
def chot_kpi_them_bot():  # KPI chính; thêm bao nhiêu điểm; trạm cần rà soát gộp
    g = doc("greedy_before_after.csv").set_index("K")  # trước / sau khi thêm điểm
    u = doc("ung_vien_gop_tram.csv")  # ứng viên rà soát gộp trạm (A15)
    chua = u[~u.xa_bi_gop_nq1251.astype(bool)].ten_tram.str.replace("Trạm Y tế ", "").tolist()  # các trạm chưa bị NQ 1251 gộp (astype: bảng rỗng vẫn lọc được)
    kpi = [(f"KPI {B} ({r.loai})", r.chi_so, r.gia_tri, r.don_vi, "kpi_tong_hop_spark.csv", f"dòng chi_so = '{r.chi_so}'")  # mọi KPI tổng hợp
           for r in doc("kpi_tong_hop_spark.csv").itertuples()]  # (tiếp)
    them = [("Thêm trạm", f"Tỷ lệ dân trong {CK} với {K} điểm đề xuất", g.loc[K, f"ty_le_{MK}km"], "%", "greedy_before_after.csv",  # độ phủ
             f"K = {K}, cột ty_le_{MK}km") for K in sorted({0, min(KS_SO_DIEM, g.index.max())})]  # (tiếp) hiện trạng và số điểm đưa đi khảo sát (mặc định 5); K = 0 chỉ một dòng
    them += [("Thêm trạm", f"Số điểm cần thêm ({r.truong_hop}, ngưỡng {CK})", r.so_diem_can_them, "điểm", "so_diem_can_them.csv",  # số điểm cần thêm
              f"truong_hop = {r.truong_hop}") for r in doc("so_diem_can_them.csv").itertuples()]  # (tiếp) cách đang chọn và các mức % dân
    return kpi + them + [  # (tiếp) ba dòng về trạm cần rà soát
        ("Bớt trạm (A15)", f"TYT có từ {A15_NGUONG} CSKCB trong {CG} (ứng viên rà soát)", len(u), "trạm", "ung_vien_gop_tram.csv", "số dòng"),  # tất cả
        ("Bớt trạm (A15)", "…trong đó đã bị NQ 1251 gộp", int(u.xa_bi_gop_nq1251.sum()), "trạm", "ung_vien_gop_tram.csv", "xa_bi_gop_nq1251 = True"),  # đã gộp
        ("Bớt trạm (A15)", "…chưa gộp, cần rà soát: " + ", ".join(chua), len(chua), "trạm", "ung_vien_gop_tram.csv", "xa_bi_gop_nq1251 = False")]  # chưa gộp


def chot_gop_tram():  # gộp trạm theo quy tắc (A22) so với NQ 1251: số trạm nên gộp; tỷ lệ, khoảng cách, số dân đổi trạm của từng mạng lưới
    p, s = doc("phuong_an_gop_tram.csv"), doc("so_sanh_gop_tram_nq1251.csv")  # từng ứng viên; 4 mạng lưới
    nen = p[p.ket_luan == "Nên gộp"]  # các trạm nên gộp
    c = [("Gộp trạm (A22)", "Ứng viên nên gộp (đạt 3 điều kiện)", f"{len(nen)}/{len(p)}", "trạm", "phuong_an_gop_tram.csv", "ket_luan = Nên gộp"),  # số trạm
         ("Gộp trạm (A22)", "…trong đó NQ 1251 cũng gộp", int(nen.xa_bi_gop_nq1251.sum()), "trạm", "phuong_an_gop_tram.csv",  # trùng NQ 1251
          "ket_luan = Nên gộp và xa_bi_gop_nq1251 = True")]  # (tiếp)
    for r in s.iloc[1:].itertuples():  # gộp theo quy tắc, NQ 1251 tốt nhất, kém nhất (hiện trạng đã có ở dòng KPI)
        for cot, ten, dv in ((COT_TRONG, f"Tỷ lệ dân trong {CK}", "%"), (COT_DUONG, f"Tỷ lệ dân trong {CK} theo đường đi", "%"),  # các chỉ số
                             ("kc_trung_vi_m", "Khoảng cách trung vị", "m"), ("dan_doi_tram", "Số dân phải đổi trạm", "người")):  # (tiếp)
            c.append(("Gộp trạm (A22)", f"{ten}: {r.kich_ban}", getattr(r, cot), dv, "so_sanh_gop_tram_nq1251.csv", f"kich_ban = {r.kich_ban}, cột {cot}"))  # một số
    return c  # danh sách số


def chot_vi_tri_tai():  # trạm đặt xa dân, xã yếu nhất, số dân mỗi trạm phục vụ
    tram, v = doc("tram_y_te_56.csv"), doc("tram_vung_phuc_vu_spark.csv")  # bảng trạm, vùng phục vụ
    x = doc("kpi_theo_xa_spark.csv").sort_values(COT_TRONG).iloc[0]  # xã có tỷ lệ thấp nhất
    it, nhieu = v.loc[v.dan_phuc_vu.idxmin()], v.loc[v.dan_phuc_vu.idxmax()]  # trạm phục vụ ít dân nhất, nhiều dân nhất
    xa_dan = [("Đặt sai chỗ", f"Khoảng cách {r.ten_tram} – tâm dân cư xã", r.kc_tram_tam_dan_cu_m, "m", "tram_y_te_56.csv", f"ma_tram = {r.ma_tram}")  # trạm
              for r in tram[tram.kc_tram_tam_dan_cu_m > 3000].itertuples()]  # (tiếp) cách tâm dân cư trên 3 km
    return xa_dan + [  # (tiếp) các dòng còn lại
        ("Đặt sai chỗ", f"Xã có tỷ lệ dân trong {CK} thấp nhất: {x.ten_day_du}", round(x[COT_TRONG], 2), "%", "kpi_theo_xa_spark.csv", f"min {COT_TRONG}"),  # chim bay
        ("Đặt sai chỗ", f"{x.ten_day_du}: tỷ lệ dân trong {CK} theo đường đi", round(x[COT_DUONG], 2), "%", "kpi_theo_xa_spark.csv", f"ma_tram = {x.ma_tram}"),  # đường
        ("Đặt sai chỗ", "Trạm nằm ngoài ranh giới xã (lệch nhỏ, do ranh giới GADM – không phải bằng chứng)", int((~tram.trong_ranh_gioi_xa).sum()), "trạm",  # ranh giới
         "tram_y_te_56.csv", f"trong_ranh_gioi_xa = False; xa nhất {tram.kc_ngoai_ranh_gioi_m.max():.0f} m"),  # (tiếp)
        ("Phân bổ tải", f"Dân vùng phục vụ ít nhất: {it.ten_tram}", round(it.dan_phuc_vu), "người", "tram_vung_phuc_vu_spark.csv", "min dan_phuc_vu"),  # ít nhất
        ("Phân bổ tải", f"Dân vùng phục vụ nhiều nhất: {nhieu.ten_tram}", round(nhieu.dan_phuc_vu), "người", "tram_vung_phuc_vu_spark.csv", "max dan_phuc_vu"),  # nhiều nhất
        ("Phân bổ tải", "Trung vị dân vùng phục vụ", round(v.dan_phuc_vu.median()), "người", "tram_vung_phuc_vu_spark.csv", "median dan_phuc_vu")]  # trung vị


def chot_theo_nam_du_bao():  # năm đầu, năm cuối, dự báo 2030
    n = doc("kpi_theo_nam_spark.csv").set_index("year")  # KPI theo năm
    a30, f30 = doc("access_2030_total.csv").iloc[0], doc("forecast_total_2030.csv").set_index("chi_so").gia_tri  # tiếp cận 2030, tổng dự báo
    c = []  # kết quả
    for y in (n.index.min(), n.index.max()):  # năm đầu, năm cuối
        c.append(("Theo năm", f"Tổng dân 56 xã năm {y}", round(n.loc[y, "dan"]), "người", "kpi_theo_nam_spark.csv", f"year = {y}"))  # tổng dân
        c.append(("Theo năm", f"Tỷ lệ dân trong {CK} năm {y}", round(n.loc[y, COT_TRONG], 2), "%", "kpi_theo_nam_spark.csv", f"year = {y}"))  # tỷ lệ
    c.append(("Dự báo 2030", f"Tỷ lệ dân trong {CK} năm 2030 (dự báo, giữ {len(doc('tram_y_te_56.csv'))} trạm)", a30[f"ty_le_{MK}km_2030"], "%",  # tiếp cận
              "access_2030_total.csv", f"cột ty_le_{MK}km_2030"))  # (tiếp)
    for k_, ten in (("dan_2030", "Tổng dân 2030 (dự báo)"), ("dan_2030_lo80", "…cận dưới khoảng 80%"), ("dan_2030_hi80", "…cận trên khoảng 80%")):  # 3 số
        c.append(("Dự báo 2030", ten, round(f30[k_]), "người", "forecast_total_2030.csv", f"chi_so = {k_}"))  # tổng dân dự báo
    return c  # danh sách số


def chot_nguyen_nhan_chat_luong():  # vì sao dân ở xa; CSKCB ở Hòa Vang; chất lượng dữ liệu
    w, sd = doc("white_zones.csv"), doc("spark_so_dong_theo_nguon.csv")  # vùng lõm, số dòng từng nguồn
    tr = w[w.loai_vung.str.startswith("trang")]  # vùng trắng
    hv = doc("tyt_cskcb_theo_nhom.csv").set_index("nhom_dia_ban").loc["Huyện Hòa Vang"]  # CSKCB quanh trạm ở Hòa Vang
    ds = doc("doi_soat_spark.csv")  # đối soát
    ds = ds[ds.ket_qua != "BỎ QUA"]  # phép bỏ qua có chủ ý (đã đổi ngưỡng hoặc file trạm) không tính vào mẫu số
    return [  # từng số một dòng
        ("Nguyên nhân", f"Cụm dân cách trạm trên {CW}", len(tr), "cụm", "white_zones.csv", f"loai_vung = trang_>{WK}km"),  # số cụm
        ("Nguyên nhân", "…mang cả địa hình và dân cư phân tán", int(tr.nguyen_nhan.str.contains("Địa hình").sum()), "cụm", "white_zones.csv",  # nguyên nhân
         "nguyen_nhan chứa 'Địa hình' (A8)"),  # (tiếp)
        ("CSKCB không thay TYT", "Hòa Vang: TYT không có CSKCB nào trong 2 km", f"{int(hv.so_tram_khong_co_cskcb_2km)}/{int(hv.so_tram)}", "trạm",  # không có CSKCB
         "tyt_cskcb_theo_nhom.csv", "nhom_dia_ban = Huyện Hòa Vang"),  # (tiếp)
        ("CSKCB không thay TYT", "Hòa Vang: khoảng cách trung bình tới CSKCB gần nhất", round(hv.kc_cskcb_gan_nhat_tb_m), "m", "tyt_cskcb_theo_nhom.csv",  # khoảng cách
         "kc_cskcb_gan_nhat_tb_m"),  # (tiếp)
        ("Chất lượng dữ liệu", "Dòng lỗi dữ liệu (quarantine)", int(sd.so_dong_loi_du_lieu.sum()), "dòng", "spark_so_dong_theo_nguon.csv",  # lỗi thật
         "tổng so_dong_loi_du_lieu"),  # (tiếp)
        ("Chất lượng dữ liệu", "Dòng ngoài phạm vi (excluded – không phải lỗi)", int(sd.so_dong_ngoai_pham_vi.sum()), "dòng",  # ngoài phạm vi
         "spark_so_dong_theo_nguon.csv", "tổng so_dong_ngoai_pham_vi"),  # (tiếp)
        ("Chất lượng dữ liệu", "Phép đối soát đạt", f"{int((ds.ket_qua == 'ĐẠT').sum())}/{len(ds)}", "phép", "doi_soat_spark.csv", "ket_qua = ĐẠT")]  # đối soát


def chot_so_lieu(man, tt_file):  # bảng số liệu chốt cho báo cáo: mỗi con số kèm file nguồn, SHA-256 -> so_lieu_chot.csv
    cac_so = chot_kpi_them_bot() + chot_gop_tram() + chot_vi_tri_tai() + chot_theo_nam_du_bao() + chot_nguyen_nhan_chat_luong()  # năm nhóm
    so = pd.DataFrame([dong_chot(man, tt_file, *t) for t in cac_so])  # thêm file nguồn, SHA-256
    save_csv(so, bang("so_lieu_chot.csv"), S, note="con so chot cho bao cao kem file nguon va SHA-256")  # ghi CSV
    log.info("Chot %d con so tu %d file; file nguon CAN XEM: %d", len(so), so.file.nunique(), int((so.trang_thai_file != "ĐẠT").sum()))  # in


# ======================= MỤC LỤC =======================
def main():  # chạy toàn bộ phần báo cáo theo thứ tự
    dung_neu_chua_chay_lai()  # đổi ngưỡng hoặc file trạm mà chưa chạy lại Spark thì dừng, nhắc chạy lại toàn bộ
    feats, st, kx, o, polys = doc_du_lieu()  # ranh giới, trạm, KPI theo xã, lưới 100 m, đa giác xã
    diem = doc_diem()  # các điểm đặt thêm vẽ ở h7, h9: điểm mô hình, hoặc kết quả khảo sát nếu đã nhập
    hinh_1(o, polys, st)  # h1 bản đồ khoảng cách
    hinh_2(o, polys, st)  # h2 vùng xám / trắng trên nền độ cao
    hinh_3(kx)  # h3 xã chưa đạt 100% trong ngưỡng chính
    hinh_4(kx)  # h4 mật độ dân và khoảng cách
    hinh_5()  # h5 dân số và dự báo 2030
    hinh_6()  # h6 xã giảm tiếp cận đến 2030 (nếu có)
    hinh_7(o, polys, st, diem)  # h7 vị trí đề xuất đặt thêm
    cm = bang_xa_phuong(feats, st)  # bảng 56 xã/phường
    khung, n_p, n_x, nguon = bang_pham_vi(cm, st)  # bảng phạm vi Đà Nẵng cũ
    hinh_8(cm, st, khung, n_p, n_x, nguon)  # h8 bản đồ hành chính
    hinh_9(o, polys, st, diem, khung)  # h9 trước / sau thêm điểm
    tu_dien()  # từ điển dữ liệu
    man, tt_file = kiem_tra_so()  # kiểm tra sổ run_manifest
    chot_so_lieu(man, tt_file)  # bảng số liệu chốt


if __name__ == "__main__":  # chạy trực tiếp
    main()  # gọi hàm chính
