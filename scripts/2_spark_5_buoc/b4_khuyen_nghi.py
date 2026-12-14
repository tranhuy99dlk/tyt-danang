# -*- coding: utf-8 -*-
"""BƯỚC 4 · TỔNG HỢP – phần 4.3 KHUYẾN NGHỊ (Bước 07b, 07c, 07d của luồng dữ liệu), gọi từ b4_tong_hop.py.

4.3a Kịch bản gộp trạm theo NQ 1251: xét mọi cách giữ lại 1 trạm mỗi nhóm gộp (384 tổ hợp), so độ phủ 1/2/3 km.
4.3b Điểm đặt mới: Spark chọn ứng viên (ô đông dân nhất mỗi khối 300 × 300 m bằng row_number trên cửa sổ), driver chạy
     thuật toán tham lam bao phủ tối đa (A10) – bài toán tổ hợp lặp không song song hoá tốt nên chạy trên driver.
4.3c TYT cạnh 30 CSKCB: ma trận 56 × 30 bằng broadcast join; ứng viên RÀ SOÁT gộp trạm (A15) – không phải đề nghị đóng
     trạm (A16); đối chiếu quy tắc với danh sách xã NQ 1251 đã gộp (p-value lạc quan, xem A15).

Đọc file này: hàm `chay` ở CUỐI file là mục lục (4.3a → 4.3c).
"""
import itertools  # sinh mọi tổ hợp (kịch bản NQ 1251)

import numpy as np  # tính toán mảng
import pandas as pd  # bảng dữ liệu trên driver
from scipy.sparse import csr_matrix  # ma trận thưa (bài toán bao phủ)
from scipy.spatial import cKDTree  # cây láng giềng gần nhất
from scipy.stats import hypergeom  # kiểm định siêu bội (đối chiếu quy tắc A15 với NQ 1251)

from common import BASE_YEAR, MAIN_M, NQ1251_GROUPS, norm_name, ty_le_pct, wquantile  # tham số và hàm dùng chung
from hinh_hoc import utm49n  # đổi toạ độ sang mét

S = "b4_khuyen_nghi"  # tên phần ghi trong sổ run_manifest
B = BASE_YEAR  # năm hiện trạng (2024)
KMAX = 10  # số điểm đặt mới tối đa xét trong thuật toán tham lam
A15_NGUONG, MIN_KCB_1KM, MAX_TYT_GAN_M = 6, 3, 1500  # ngưỡng A15 mới (>= 6 CSKCB/2 km) và A15 cũ (>= 3/1 km, TYT khác <= 1,5 km)


def bang_o_dan(nc, d3):  # mọi ô có dân (pandas) kèm dân 2024 và khoảng cách tới trạm gần nhất
    F = nc.F  # hàm cột Spark
    o = d3["o_dan"].select("cell_id", "row", "col", "x_m", "y_m", "lon", "lat", "nut_duong", "kc_ra_duong_m",  # thông tin ô
                           "ten_day_du", "ma_tram")  # (tiếp)
    dan_B = d3["fact"].filter(F.col("year") == B).select("cell_id", "pop", "pop60")  # dân 2024
    g = (o.join(dan_B, "cell_id", "left").fillna(0, ["pop", "pop60"])  # dân 2024 (0 nếu thiếu)
         .join(d3["a"].select("cell_id", "dist_m"), "cell_id", "left").orderBy("row", "col").toPandas())  # khoảng cách; theo hàng/cột
    g["dist_m"] = cKDTree(d3["tp"][["x_m", "y_m"]].values).query(g[["x_m", "y_m"]].values)[0]  # khoảng cách cho cả ô không có dân 2024
    return g  # bảng ô (pandas)


# ======================= 4.3a KỊCH BẢN GỘP TRẠM THEO NQ 1251 (56 -> 47) – Bước 07b =======================
def chi_so_phu(w, d):  # % dân trong 1/2/3 km và khoảng cách trung vị, cho một bộ khoảng cách d của các ô
    return dict(ty_le_1km=ty_le_pct(w, d <= 1000), ty_le_2km=ty_le_pct(w, d <= 2000),  # % trong 1, 2 km
                ty_le_3km=ty_le_pct(w, d <= 3000), kc_trung_vi_m=wquantile(d, w, 0.5))  # % trong 3 km, trung vị


def kich_ban_nq1251(nc, g, tp):  # mọi cách giữ lại 1 trạm mỗi nhóm gộp -> scenario_nq1251.csv, gold/kich_ban_nq1251
    w, d0 = g["pop"].values, g.dist_m.values  # trọng số dân; khoảng cách hiện trạng (56 trạm)
    st = tp.copy()  # bản sao bảng trạm
    st["k"] = st.ten_tram.str.replace(r"^Trạm Y tế (phường|xã) ", "", regex=True).map(norm_name)  # tên xã chuẩn hoá từ tên trạm
    k2id = dict(zip(st.k, st.ma_tram))  # tên -> mã trạm
    nhom_gop = [[k2id[norm_name(n)] for n in grp] for grp in NQ1251_GROUPS]  # 8 nhóm mã trạm bị gộp
    co_dinh = [s for s in st.ma_tram if not any(s in grp for grp in nhom_gop)]  # trạm không thuộc nhóm nào
    xy = st.set_index("ma_tram")[["x_m", "y_m"]]  # toạ độ theo mã trạm
    xy_o = g[["x_m", "y_m"]].values  # toạ độ các ô
    kb = []  # kết quả từng tổ hợp
    for combo in itertools.product(*nhom_gop):  # mọi cách giữ lại 1 trạm mỗi nhóm (2x2x2x2x2x3x2x2 = 384)
        d, _ = cKDTree(xy.loc[co_dinh + list(combo)].values).query(xy_o)  # khoảng cách khi chỉ còn 47 trạm
        kb.append(dict(giu_lai=";".join(combo), **chi_so_phu(w, d),  # trạm giữ lại, độ phủ
                       dan_tang_kc=w[d > d0 + 1].sum(), dan_mat_3km=w[(d0 <= 3000) & (d > 3000)].sum(),  # dân bị ảnh hưởng
                       dan_mat_1km=w[(d0 <= 1000) & (d > 1000)].sum()))  # (tiếp)
    kb = pd.DataFrame(kb)  # bảng tổ hợp
    goc = dict(kich_ban="56 trạm (hiện trạng)", **chi_so_phu(w, d0), dan_mat_3km=0, dan_mat_1km=0, dan_tang_kc=0, giu_lai="")  # hiện trạng
    tot = kb.sort_values(["ty_le_1km", "kc_trung_vi_m"], ascending=[False, True]).iloc[0].to_dict()  # tổ hợp tốt nhất
    xau = kb.sort_values(["ty_le_1km", "kc_trung_vi_m"], ascending=[True, False]).iloc[0].to_dict()  # tổ hợp kém nhất
    tot["kich_ban"], xau["kich_ban"] = "47 trạm - giữ trạm tốt nhất mỗi nhóm", "47 trạm - giữ trạm kém nhất mỗi nhóm"  # đặt nhãn
    sc = pd.DataFrame([goc, tot, xau])  # 3 kịch bản
    sc["so_to_hop_da_xet"] = [1, len(kb), len(kb)]  # số tổ hợp đã xét
    sc = sc[["kich_ban", "giu_lai", "ty_le_1km", "ty_le_2km", "ty_le_3km", "kc_trung_vi_m", "dan_mat_1km", "dan_mat_3km",  # thứ tự cột
             "dan_tang_kc", "so_to_hop_da_xet"]].round(2)  # (tiếp)
    nc.xuat("scenario_nq1251.csv", sc, S, note="kich ban giu 1 tram moi nhom gop NQ 1251")  # vào hàng chờ (Bước 5 ghi)
    nc.gold(nc.tao_df(sc).coalesce(1), "gold/kich_ban_nq1251")  # vào hàng chờ Gold (Bước 5 ghi)


# ======================= 4.3b ĐIỂM ĐẶT MỚI – THAM LAM BAO PHỦ TỐI ĐA (A10) – Bước 07c =======================
def chon_ung_vien(nc, g):  # ứng viên = ô đông dân nhất mỗi khối 300 m x 300 m (Spark: row_number trên cửa sổ)
    F, W = nc.F, nc.Window  # hàm cột, cửa sổ
    hang_trong_khoi = F.row_number().over(W.partitionBy("br", "bc").orderBy(F.desc("pop"), "row", "col"))  # xếp hạng ô theo dân trong khối
    return (nc.tao_df(g[["cell_id", "row", "col", "x_m", "y_m", "lon", "lat", "ma_tram", "ten_day_du", "pop"]])  # mọi ô có dân
            .withColumn("br", F.floor(F.col("row") / 3)).withColumn("bc", F.floor(F.col("col") / 3))  # khối 300 m x 300 m chứa ô
            .withColumn("_r", hang_trong_khoi)  # hạng của ô trong khối
            .filter("_r = 1").orderBy("br", "bc").toPandas())  # giữ ô đông dân nhất mỗi khối


def tham_lam(g, uv, phu0, wv):  # chọn tối đa KMAX ứng viên, mỗi bước chọn ứng viên phủ thêm nhiều dân nhất (trọng số wv)
    chua = np.where(~phu0)[0]  # chỉ số ô chưa được phủ
    lan_can = cKDTree(g[["x_m", "y_m"]].values[chua]).query_ball_point(uv[["x_m", "y_m"]].values, MAIN_M)  # ô chưa phủ trong 3 km
    hang = np.repeat(np.arange(len(lan_can)), [len(n) for n in lan_can])  # hàng ma trận = ứng viên
    cot = np.concatenate([np.asarray(n, int) for n in lan_can]) if len(hang) else np.array([], int)  # cột = ô chưa phủ
    Mx = csr_matrix((np.ones(len(hang)), (hang, cot)), shape=(len(lan_can), len(chua)))  # ma trận phủ thưa
    wu = wv[chua].astype(float).copy()  # dân của các ô chưa phủ
    chon = []  # kết quả (chỉ số ứng viên, dân phủ thêm)
    for _ in range(KMAX):  # tối đa KMAX vòng
        loi = Mx @ wu  # dân phủ thêm của từng ứng viên
        j = int(loi.argmax())  # ứng viên tốt nhất
        if loi[j] <= 0:  # không còn ai để phủ
            break  # dừng
        chon.append((j, float(loi[j])))  # ghi nhận
        wu[Mx[j].indices] = 0.0  # ô vừa được phủ không tính lại
    return chon  # danh sách lựa chọn


def diem_dat_moi(nc, g, tp, uv):  # đường cong độ phủ theo K và vị trí điểm đề xuất -> greedy_curve.csv, greedy_sites.csv
    w = g["pop"].values  # trọng số dân
    phu0 = g.dist_m.values <= MAIN_M  # ô đã được 56 trạm phủ trong 3 km
    nc.log.info("4. Ung vien: %d; o chua phu 3 km: %d (%.0f nguoi)", len(uv), int((~phu0).sum()), w[~phu0].sum())  # in
    duong_cong, diem = [], []  # đường cong độ phủ; bảng điểm đề xuất
    for muc_tieu, wv in ((f"Dân {B}", w), (f"Dân 60+ {B}", g["pop60"].values)):  # hai mục tiêu: toàn dân, dân 60+
        chon = tham_lam(g, uv, phu0, wv)  # chạy tham lam
        tong_w = wv.sum()  # tổng trọng số
        cum = wv[phu0].sum()  # đã phủ ban đầu
        duong_cong.append(dict(muc_tieu=muc_tieu, K=0, ty_le_3km_pct=100 * cum / tong_w, dan_moi_duoc_phu=0))  # điểm K = 0
        for kk, (j, loi) in enumerate(chon, 1):  # từng điểm được chọn
            cum += loi  # cộng dồn
            duong_cong.append(dict(muc_tieu=muc_tieu, K=kk, ty_le_3km_pct=100 * cum / tong_w, dan_moi_duoc_phu=loi))  # điểm K = kk
            if muc_tieu == f"Dân {B}":  # chỉ ghi vị trí của mục tiêu toàn dân
                c = uv.iloc[j]  # ứng viên
                diem.append(dict(thu_tu=kk, cell_id=c.cell_id, lon=round(c.lon, 5), lat=round(c.lat, 5), xa=c.ten_day_du,  # điểm đề xuất
                                 dan_moi_duoc_phu=round(loi), ty_le_3km_sau_pct=round(100 * cum / tong_w, 2)))  # (tiếp)
    nc.xuat("greedy_curve.csv", pd.DataFrame(duong_cong).round(3), S, note="do phu 3 km theo so diem moi K (A10)")  # vào hàng chờ
    sites = pd.DataFrame(diem)  # bảng điểm đề xuất
    sites["x_m"], sites["y_m"] = utm49n(sites.lon.values, sites.lat.values)  # toạ độ mét
    dd, ii = cKDTree(tp[["x_m", "y_m"]].values).query(sites[["x_m", "y_m"]].values)  # trạm hiện hữu gần nhất
    sites["kc_toi_tram_hien_huu_m"] = dd.round(0)  # khoảng cách tới trạm hiện hữu
    sites["tram_hien_huu_gan_nhat"] = tp.ten_tram.values[ii]  # tên trạm hiện hữu gần nhất
    nc.xuat("greedy_sites.csv", sites, S, note="diem dat moi de xuat (tham lam, R = 3 km, A10)")  # vào hàng chờ
    nc.gold(nc.tao_df(sites).coalesce(1), "gold/fact_optimal_facility_placement")  # vào hàng chờ Gold
    return sites  # bảng điểm đề xuất


def truoc_sau(nc, g, tp, sites, do_thi):  # trước / sau khi thêm K điểm đề xuất -> greedy_before_after.csv
    w, w60 = g["pop"].values, g["pop60"].values  # dân, dân 60+
    xy_o = g[["x_m", "y_m"]].values  # toạ độ các ô
    ba = []  # các dòng kết quả
    for K in (0, 1, 3, 5, 10):  # các mức K
        if K > len(sites):  # không đủ điểm
            continue  # bỏ qua
        pts = np.vstack([tp[["x_m", "y_m"]].values] + ([sites[["x_m", "y_m"]].values[:K]] if K else []))  # trạm hiện có + K điểm mới
        d, _ = cKDTree(pts).query(xy_o)  # khoảng cách chim bay mới
        kc_n, _, _ = do_thi.dijkstra(pts, "dai")  # Dijkstra với bộ trạm mới
        dn = kc_n[g.nut_duong.values] + g.kc_ra_duong_m.values  # khoảng cách đường đi mới của từng ô
        ok = np.isfinite(dn)  # ô tới được
        ba.append(dict(K=K, so_tram=len(pts), ty_le_2km=ty_le_pct(w, d <= 2000), ty_le_3km=ty_le_pct(w, d <= 3000),  # dòng kết quả
                       ty_le_5km=ty_le_pct(w, d <= 5000), ty_le60_3km=ty_le_pct(w60, d <= 3000),  # (tiếp)
                       dan_tren_5km=w[d > 5000].sum(), dan60_tren_5km=w60[d > 5000].sum(), kc_trung_vi_m=wquantile(d, w, 0.5),  # (tiếp)
                       ty_le_3km_mang_duong=ty_le_pct(w, ok & (dn <= 3000)),  # (tiếp) theo đường
                       ty_le_5km_mang_duong=ty_le_pct(w, ok & (dn <= 5000))))  # (tiếp)
    ba = pd.DataFrame(ba).round(2)  # bảng trước/sau
    nc.xuat("greedy_before_after.csv", ba, S, note="truoc / sau khi them K diem de xuat")  # vào hàng chờ (Bước 5 ghi)
    for r in ba.itertuples():  # in
        nc.log.info("4. K=%d: 3 km %.2f%%, 5 km %.2f%%, dan > 5 km %.0f", r.K, r.ty_le_3km, r.ty_le_5km, r.dan_tren_5km)  # dòng log


# ======================= 4.3c TYT VÀ CƠ SỞ KHÁM CHỮA BỆNH (A15, A16, A17) – Bước 07d =======================
def kc_euclid(nc, x1, y1, x2, y2):  # biểu thức Spark: khoảng cách Euclid (mét) giữa điểm (x1, y1) và (x2, y2)
    F = nc.F  # hàm cột Spark
    return F.sqrt((F.col(x1) - F.col(x2)) ** 2 + (F.col(y1) - F.col(y2)) ** 2)  # căn của tổng bình phương chênh lệch


def dem_neu(nc, dk):  # biểu thức Spark: đếm số dòng thoả điều kiện dk
    return nc.F.sum(nc.F.when(dk, 1).otherwise(0))  # thoả -> 1, không thoả -> 0, rồi cộng


def so_tram_bang_0(s):  # pandas: số trạm có giá trị bằng 0 (ví dụ không có CSKCB nào trong 2 km)
    return int((s == 0).sum())  # đếm giá trị 0


def khoang_cach_tyt_cskcb(nc, tram, cs):  # ma trận 56 TYT x 30 CSKCB (broadcast); số CSKCB và TYT khác quanh mỗi TYT (pandas)
    F = nc.F  # hàm cột Spark
    tc = (tram.select("ma_tram", "x_m", "y_m")  # 56 TYT
          .crossJoin(F.broadcast(cs.select("ma_cs", "ten_cs", "tuyen", "cap", F.col("x_m").alias("cx"), F.col("y_m").alias("cy"))))  # x 30
          .withColumn("d", kc_euclid(nc, "x_m", "y_m", "cx", "cy")))  # ma trận khoảng cách TYT - CSKCB
    nc.gold(tc.select("ma_tram", "ma_cs", "cap", F.col("d").alias("kc_m")), "gold/fact_khoang_cach_tyt_cskcb")  # vào hàng chờ Gold
    dem = tc.groupBy("ma_tram").agg(  # tổng hợp quanh từng TYT
        F.min(F.struct("d", "ten_cs", "tuyen", "cap")).alias("m"),  # CSKCB gần nhất
        *[dem_neu(nc, F.col("d") <= r).alias(f"cskcb_{r // 1000}km") for r in (1000, 2000, 3000, 5000)],  # số CSKCB trong 1/2/3/5 km
        *[dem_neu(nc, (F.col("d") <= 2000) & (F.col("cap") == c)).alias(f"cap_{h}_2km")  # số CSKCB từng cấp trong 2 km
          for c, h in (("Cấp cơ bản", "co_ban"), ("Cấp chuyên sâu", "chuyen_sau"), ("Cấp ban đầu", "ban_dau"))],  # (tiếp)
        dem_neu(nc, (F.col("d") <= 5000) & (F.col("cap") == "Cấp chuyên sâu")).alias("cap_chuyen_sau_5km"))  # chuyên sâu trong 5 km
    tt = (tram.select("ma_tram", "x_m", "y_m").alias("p").crossJoin(tram.select("ma_tram", "ten_tram", "x_m", "y_m").alias("q"))  # TYT x TYT
          .filter(F.col("p.ma_tram") != F.col("q.ma_tram"))  # bỏ cặp trùng chính nó
          .withColumn("d", kc_euclid(nc, "p.x_m", "p.y_m", "q.x_m", "q.y_m"))  # khoảng cách
          .groupBy(F.col("p.ma_tram").alias("ma_tram")).agg(F.min(F.struct("d", F.col("q.ten_tram").alias("ten"))).alias("t")))  # TYT gần nhất
    return (tram.select("ma_tram", "ten_tram", "lon", "lat").join(dem, "ma_tram").join(tt, "ma_tram")  # ghép
            .select("ma_tram", "ten_tram", "lon", "lat", F.col("t.ten").alias("tyt_gan_nhat"), F.round("t.d").alias("tyt_gan_nhat_m"),  # cột
                    F.col("m.ten_cs").alias("cskcb_gan_nhat"), F.col("m.tuyen").alias("cskcb_gan_nhat_tuyen"),  # (tiếp)
                    F.col("m.cap").alias("cskcb_gan_nhat_cap"), F.round("m.d").alias("kc_cskcb_gan_nhat_m"),  # (tiếp)
                    "cskcb_1km", "cskcb_2km", "cskcb_3km", "cskcb_5km",  # (tiếp)
                    "cap_co_ban_2km", "cap_chuyen_sau_2km", "cap_ban_dau_2km", "cap_chuyen_sau_5km").toPandas())  # (tiếp) -> pandas


def doi_chieu_nq1251(nc, d2):  # danh sách xã bị gộp viết trong code (NQ1251_GROUPS) phải khớp file nq1251_sap_xep.csv
    nq_xa = {x for grp in NQ1251_GROUPS for x in grp}  # 17 xã bị gộp theo NQ 1251 (trong code)
    nq_sx = d2["nq_sx"]  # bảng tham chiếu đã làm sạch ở Bước 2
    tu_file = set()  # tên xã gộp đọc từ file tham chiếu
    for s_ in nq_sx[pd.to_numeric(nq_sx.so_xa_nhap) >= 2].cac_xa_nhap_vao:  # các dòng gộp từ 2 xã trở lên
        tu_file.update(x.strip() for x in str(s_).split("+"))  # tách tên xã
    if tu_file == nq_xa:  # danh sách trong code khớp file tham chiếu
        nc.log.info("4. Doi chieu NQ 1251: %d xa gop thanh %d don vi - code va file tham chieu KHOP", len(nq_xa), len(NQ1251_GROUPS))  # in
    else:  # lệch
        nc.log.warning("LECH: danh sach xa gop trong code vs file tham chieu: %s", tu_file.symmetric_difference(nq_xa))  # cảnh báo
    nc.kiem("Danh sach xa gop NQ 1251: code vs data/reference/nq1251_sap_xep.csv", len(tu_file), len(nq_xa), tu_file == nq_xa)  # đối soát
    return nq_xa  # tập xã bị gộp


def danh_dau_ung_vien(o, nq_xa):  # thêm cột: xã bị gộp NQ 1251?, nhóm địa bàn, ứng viên A15 mới / cũ
    o["ten_xa"] = o.ten_day_du.str.replace("Phường |Xã ", "", regex=True)  # tên xã bỏ tiền tố
    o["xa_bi_gop_nq1251"] = o.ten_xa.isin(nq_xa)  # xã có bị gộp không
    loi = o.quan_huyen.isin(["Quận Hải Châu", "Quận Thanh Khê"])  # hai quận lõi
    o["nhom_dia_ban"] = np.where(o.quan_huyen.str.contains("Hòa Vang"), "Huyện Hòa Vang",  # 3 nhóm địa bàn theo quận
                                 np.where(loi, "Quận lõi (Hải Châu, Thanh Khê)", "Quận ven"))  # (tiếp)
    nguong_dan = o.dan_phuc_vu.median()  # trung vị dân vùng phục vụ
    o["ung_vien_A15_moi"] = o.cskcb_2km >= A15_NGUONG  # A15 mới: >= 6 CSKCB trong 2 km
    o["ung_vien_A15_cu"] = (o.cskcb_1km >= MIN_KCB_1KM) & (o.dan_phuc_vu < nguong_dan) & (o.tyt_gan_nhat_m <= MAX_TYT_GAN_M)  # A15 cũ
    return o  # bảng đã đánh dấu


def danh_gia(ten, du_doan, thuc_te, N=56):  # bảng nhầm lẫn + kiểm định siêu bội cho một quy tắc
    tp_ = int((du_doan & thuc_te).sum())  # đúng dương
    fp = int((du_doan & ~thuc_te).sum())  # báo động giả
    fn = int((~du_doan & thuc_te).sum())  # bỏ sót
    tn = int((~du_doan & ~thuc_te).sum())  # đúng âm
    kd, K_ = tp_ + fp, int(thuc_te.sum())  # số xã dự đoán, số xã thực sự gộp
    pr = tp_ / kd if kd else np.nan  # độ chính xác
    rc = tp_ / K_ if K_ else np.nan  # độ bao phủ
    f1 = 2 * pr * rc / (pr + rc) if kd and tp_ else 0.0  # F1
    return {"quy_tac": ten, "so_xa_du_doan": kd, "so_xa_NQ1251_gop": K_, "dung_TP": tp_, "bao_dong_gia_FP": fp, "bo_sot_FN": fn,  # dòng
            "dung_am_TN": tn, "do_chinh_xac_precision_pct": round(100 * pr, 1) if kd else np.nan,  # (tiếp)
            "do_bao_phu_recall_pct": round(100 * rc, 1) if K_ else np.nan, "f1_pct": round(100 * f1, 1),  # (tiếp)
            "ky_vong_TP_neu_chon_ngau_nhien": round(kd * K_ / N, 1),  # (tiếp)
            "p_value_hypergeom": f"{hypergeom.sf(tp_ - 1, N, K_, kd):.3g}" if kd else "n/a"}  # (tiếp) xác suất trùng ngẫu nhiên


def doi_soat_quy_tac(nc, o):  # 5 quy tắc đem so với danh sách xã NQ 1251 đã gộp -> doi_soat_nq1251_quy_tac.csv
    thuc = o.xa_bi_gop_nq1251.values  # nhãn thực tế
    quy_tac = {f"A15 moi: >= {A15_NGUONG} CSKCB trong 2 km": o.ung_vien_A15_moi.values,  # 5 quy tắc đem so
               f"A15 cu: >= {MIN_KCB_1KM} CSKCB/1km + dan < trung vi + TYT khac <= {MAX_TYT_GAN_M} m": o.ung_vien_A15_cu.values,  # (tiếp)
               f"Chi >= {MIN_KCB_1KM} CSKCB trong 1 km": (o.cskcb_1km >= MIN_KCB_1KM).values,  # (tiếp)
               "CSKCB gan nhat <= 1000 m": (o.kc_cskcb_gan_nhat_m <= 1000).values,  # (tiếp)
               f">= {A15_NGUONG} CSKCB/2km VA TYT khac <= {MAX_TYT_GAN_M} m":  # (tiếp)
                   ((o.cskcb_2km >= A15_NGUONG) & (o.tyt_gan_nhat_m <= MAX_TYT_GAN_M)).values}  # (tiếp)
    bang_qt = pd.DataFrame([danh_gia(k_, v_, thuc) for k_, v_ in quy_tac.items()])  # bảng đối soát quy tắc
    nc.xuat("doi_soat_nq1251_quy_tac.csv", bang_qt, S, note="p-value lac quan vi nguong chon sau khi biet NQ 1251 (A15)")  # hàng chờ
    dd_ = o.ung_vien_A15_moi.values  # dự đoán theo A15 mới
    o["phan_loai_nq1251"] = np.select([dd_ & thuc, dd_ & ~thuc, ~dd_ & thuc],  # phân loại từng xã
                                      ["TP - du doan dung", "FP - du doan gop nhung NQ 1251 giu",  # (tiếp)
                                       "FN - NQ 1251 gop nhung quy tac bo sot"], default="TN - ca hai deu giu")  # (tiếp)
    return o  # bảng thêm cột phân loại


def xuat_tyt_cskcb(nc, o):  # các bảng TYT – CSKCB và danh sách ứng viên rà soát vào hàng chờ
    nc.xuat("tyt_cskcb.csv", o.drop(columns=["ten_xa"]).sort_values("cskcb_2km", ascending=False).round(2), S,  # vào hàng chờ
            note=f"khoang cach va so CSKCB quanh moi TYT; ung_vien_A15_moi = >= {A15_NGUONG} CSKCB/2km (danh sach ra soat)")  # (tiếp)
    nc.gold(nc.tao_df(o.drop(columns=["ten_xa"])).coalesce(1), "gold/tyt_cskcb")  # vào hàng chờ Gold
    gg = (o.groupby("nhom_dia_ban").agg(  # tổng hợp theo nhóm địa bàn
        so_tram=("ma_tram", "count"), kc_cskcb_gan_nhat_tb_m=("kc_cskcb_gan_nhat_m", "mean"),  # số trạm, khoảng cách TB
        kc_cskcb_gan_nhat_min_m=("kc_cskcb_gan_nhat_m", "min"), kc_cskcb_gan_nhat_max_m=("kc_cskcb_gan_nhat_m", "max"),  # min, max
        cskcb_2km_tb=("cskcb_2km", "mean"), cskcb_2km_max=("cskcb_2km", "max"),  # số CSKCB trong 2 km
        so_tram_khong_co_cskcb_2km=("cskcb_2km", so_tram_bang_0), so_tram_khong_co_cskcb_3km=("cskcb_3km", so_tram_bang_0),  # trạm không có
        tyt_gan_nhat_tb_m=("tyt_gan_nhat_m", "mean"), tyt_gan_nhat_min_m=("tyt_gan_nhat_m", "min"),  # TYT lân cận
        dan_phuc_vu_tb=("dan_phuc_vu", "mean"), ty_le_3km_tb=("ty_le_trong_3km_pct", "mean"),  # dân, % 3 km
        so_ung_vien_A15_moi=("ung_vien_A15_moi", "sum")).reset_index().round(2))  # số ứng viên
    nc.xuat("tyt_cskcb_theo_nhom.csv", gg, S, note="CSKCB quanh TYT theo nhom dia ban (A15, A17)")  # vào hàng chờ
    theo_xa = o[["ma_tram", "ten_day_du", "quan_huyen", "nhom_dia_ban", "dan", "dan_phuc_vu", "cskcb_1km", "cskcb_2km",  # bảng theo xã
                 "kc_cskcb_gan_nhat_m", "tyt_gan_nhat_m", "xa_bi_gop_nq1251", "ung_vien_A15_moi", "phan_loai_nq1251"]]  # (tiếp)
    nc.xuat("doi_soat_nq1251_theo_xa.csv", theo_xa.sort_values(["phan_loai_nq1251", "cskcb_2km"], ascending=[True, False]).round(2),  # hàng chờ
            S, note="phan loai tung xa: quy tac A15 moi vs NQ 1251")  # (tiếp)
    u = o[o.ung_vien_A15_moi].copy()  # ứng viên rà soát
    u["trang_thai_nq1251"] = np.where(u.xa_bi_gop_nq1251, "Da gop tu 01/01/2025 theo NQ 1251",  # trạng thái
                                      "Chua gop - de nghi So Y te ra soat")  # (tiếp)
    u["ly_do"] = (u.cskcb_2km.astype(str) + " CSKCB trong 2 km (trong do " + u.cap_co_ban_2km.astype(str) + " cap co ban, "  # lý do
                  + u.cap_chuyen_sau_2km.astype(str) + " cap chuyen sau); CSKCB gan nhat " + u.kc_cskcb_gan_nhat_m.astype(int).astype(str)  # (tiếp)
                  + " m; TYT lan can " + u.tyt_gan_nhat_m.astype(int).astype(str) + " m")  # (tiếp)
    cot_u = ["ma_tram", "ten_tram", "quan_huyen", "nhom_dia_ban", "dan_phuc_vu", "cskcb_2km", "cap_co_ban_2km", "cap_chuyen_sau_2km",  # cột
             "kc_cskcb_gan_nhat_m", "tyt_gan_nhat", "tyt_gan_nhat_m", "ty_le_trong_3km_pct", "xa_bi_gop_nq1251", "trang_thai_nq1251", "ly_do"]  # (tiếp)
    nc.xuat("ung_vien_gop_tram.csv", u[cot_u].sort_values("cskcb_2km", ascending=False).round(2), S,  # vào hàng chờ
            note=f"ung vien RA SOAT (khong phai de nghi dong cua); nguong {A15_NGUONG} CSKCB trong 2 km (A15, A16)")  # (tiếp)
    nc.log.info("4. Ung vien A15: %d/56 tram, %d da bi NQ 1251 gop, %d chua gop: %s", len(u), int(u.xa_bi_gop_nq1251.sum()),  # in
                int((~u.xa_bi_gop_nq1251).sum()), ", ".join(u[~u.xa_bi_gop_nq1251].ten_tram))  # (tiếp)


# ======================= MỤC LỤC CỦA PHẦN 4.3 =======================
def chay(nc, d2, d3, g3, g5):  # chạy phần 4.3; d2/d3 = kết quả Bước 2/3; g3/g5 = KPI theo xã / vùng phục vụ (4.1)
    tp = d3["tp"]  # 56 trạm (pandas)
    g = bang_o_dan(nc, d3)  # mọi ô có dân (pandas)
    kich_ban_nq1251(nc, g, tp)  # 4.3a kịch bản gộp trạm NQ 1251
    uv = chon_ung_vien(nc, g)  # 4.3b ứng viên vị trí mới
    sites = diem_dat_moi(nc, g, tp, uv)  # điểm đặt mới (tham lam)
    truoc_sau(nc, g, tp, sites, d3["do_thi"])  # trước / sau khi thêm K điểm
    o = khoang_cach_tyt_cskcb(nc, d3["tram"], d3["cs"])  # 4.3c TYT – CSKCB (Spark)
    o = (o.merge(g3[["ma_tram", "ten_day_du", "quan_huyen", "nhom", "dan", "ty_le_trong_3km_pct", "ty_le_trong_3km_mang_duong_pct"]],  # + KPI xã
                 on="ma_tram", how="left")  # (tiếp)
         .merge(g5[["ma_tram", "dan_phuc_vu", "dan60_phuc_vu"]], on="ma_tram", how="left"))  # + dân vùng phục vụ
    nq_xa = doi_chieu_nq1251(nc, d2)  # danh sách xã gộp: code vs file tham chiếu
    o = doi_soat_quy_tac(nc, danh_dau_ung_vien(o, nq_xa))  # đánh dấu ứng viên, so 5 quy tắc với NQ 1251
    xuat_tyt_cskcb(nc, o)  # các bảng TYT – CSKCB vào hàng chờ
    return dict(g=g, sites=sites)  # trả cho 4.4 dự báo và Bước 5
