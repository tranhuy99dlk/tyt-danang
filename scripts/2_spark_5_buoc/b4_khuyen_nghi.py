# -*- coding: utf-8 -*-
"""BƯỚC 4 · TỔNG HỢP – phần 4.3 KHUYẾN NGHỊ (Bước 07b, 07c, 07d của luồng dữ liệu), gọi từ b4_tong_hop.py.

4.3a Kịch bản gộp trạm theo NQ 1251: xét mọi cách giữ lại 1 trạm mỗi nhóm gộp (384 tổ hợp), so độ phủ 1/2/3 km và ngưỡng chính.
4.3b Cần thêm bao nhiêu điểm, đặt ở đâu: Spark chọn ứng viên (ô đông dân nhất mỗi khối 300 × 300 m bằng row_number trên cửa sổ), driver chạy
     thuật toán tham lam bao phủ tối đa (A10) – bài toán tổ hợp lặp không song song hoá tốt nên chạy trên driver. Số điểm lấy theo
     tham_so.toml (A21): A. tối đa so_diem_de_xuat điểm; B. đủ để đạt muc_tieu_phu_pct % dân; C. đủ để có tong_so_tram trạm.
     Kèm bảng chấm điểm từng trạm: phục vụ bao nhiêu dân, bao nhiêu dân chỉ trông vào trạm đó.
4.3c TYT cạnh 30 CSKCB: ma trận 56 × 30 bằng broadcast join; ứng viên RÀ SOÁT gộp trạm (A15) – không phải đề nghị đóng
     trạm (A16); đối chiếu quy tắc với danh sách xã NQ 1251 đã gộp (p-value lạc quan, xem A15).
4.3d Phương án gộp trạm theo quy tắc (A22): xét lần lượt từng ứng viên A15, ít hại nhất trước; gộp nếu không đẩy quá
     gop_tram_mat_phu_toi_da người ra ngoài ngưỡng chính và không trạm nhận nào quá tải. Tính lại độ phủ (chim bay, đường đi,
     thời gian) của mạng lưới sau khi gộp và đặt cạnh hai kịch bản NQ 1251 (giữ trạm tốt nhất / kém nhất mỗi nhóm).

Đọc file này: hàm `chay` ở CUỐI file là mục lục (4.3a → 4.3d).
"""
import itertools  # sinh mọi tổ hợp (kịch bản NQ 1251)

import numpy as np  # tính toán mảng
import pandas as pd  # bảng dữ liệu trên driver
from scipy.sparse import csr_matrix  # ma trận thưa (bài toán bao phủ)
from scipy.spatial import cKDTree  # cây láng giềng gần nhất
from scipy.stats import hypergeom  # kiểm định siêu bội (đối chiếu quy tắc A15 với NQ 1251)

from b3_bien_doi import DI_BO  # tốc độ đi bộ (m/giây), cùng cách tính thời gian với Bước 3
from common import (BASE_YEAR, THRESH_KM, MAIN_KM, MAIN_M, WHITE_M, TIME_MIN, KMAX, KS_SO_DIEM, KHOI_UV, NQ1251_GROUPS, XY,  # tham số
                    MUC_TIEU_PCT, TONG_SO_TRAM, CACH_CHON, MK, WK, CK, CW, COT_TRONG, COT_DUONG, COT_PHUT, COT_XA,  # (tiếp) cách chọn số điểm, nhãn
                    A15_NGUONG, GOP_BAN_KINH_KM, GOP_MAT_PHU, GOP_KC_NHAN_KM, GOP_TAI_PCT, COT_CSKCB_GOP, CG,  # (tiếp) quy tắc gộp trạm (A15, A22)
                    chu_so, khong_trung, ma_so, norm_name, so_vn, ty_le_pct, wquantile)  # (tiếp) hàm dùng chung
from hinh_hoc import utm49n  # đổi toạ độ sang mét

S = "b4_khuyen_nghi"  # tên phần ghi trong sổ run_manifest
B = BASE_YEAR  # năm hiện trạng (2024)
KM_PHU, KM_MAT = sorted({1.0, 2.0, 3.0, MAIN_KM}), sorted({1.0, 3.0, MAIN_KM})  # mốc (km) tính % dân được phủ, tính dân mất phủ; luôn gồm ngưỡng chính
MUC_THAM_KHAO = (80, 90, 95, 98, 99, 99.5, 99.8, 99.9, 100)  # các mức % dân dùng để trả lời "cần thêm bao nhiêu điểm"
MIN_KCB_1KM, MAX_TYT_GAN_M = 3, 1500  # quy tắc A15 bản cũ (>= 3 CSKCB/1 km, TYT khác <= 1,5 km): giữ cố định, chỉ để đối chiếu
BK_CSKCB = sorted({1.0, 2.0, 3.0, 5.0, GOP_BAN_KINH_KM})  # bán kính (km) đếm CSKCB quanh TYT; luôn gồm bán kính của quy tắc gộp trạm


def bang_o_dan(nc, d3):  # mọi ô có dân (pandas) kèm dân 2024 và khoảng cách tới trạm gần nhất
    F = nc.F  # hàm cột Spark
    o = d3["o_dan"].select("cell_id", "row", "col", *XY, "lon", "lat", "nut_duong", "kc_ra_duong_m",  # thông tin ô
                           "ten_day_du", "ma_tram")  # (tiếp)
    dan_B = d3["fact"].filter(F.col("year") == B).select("cell_id", "pop", "pop60")  # dân 2024
    g = (o.join(dan_B, "cell_id", "left").fillna(0, ["pop", "pop60"])  # dân 2024 (0 nếu thiếu)
         .join(d3["a"].select("cell_id", "dist_m"), "cell_id", "left").orderBy("row", "col").toPandas())  # khoảng cách; theo hàng/cột
    g["dist_m"] = cKDTree(d3["tp"][XY].values).query(g[XY].values)[0]  # khoảng cách cho cả ô không có dân 2024
    return g  # bảng ô (pandas)


# ======================= 4.3a KỊCH BẢN GỘP TRẠM THEO NQ 1251 (56 -> 47) – Bước 07b =======================
def chi_so_phu(w, d, d0):  # chỉ số của một kịch bản: d = khoảng cách mới của các ô, d0 = khoảng cách hiện trạng
    chi_so = {f"ty_le_{ma_so(km)}km": ty_le_pct(w, d <= km * 1000) for km in KM_PHU}  # % dân trong từng mốc (mặc định 1, 2, 3 km)
    chi_so["kc_trung_vi_m"] = wquantile(d, w, 0.5)  # khoảng cách trung vị
    chi_so.update({f"dan_mat_{ma_so(km)}km": w[(d0 <= km * 1000) & (d > km * 1000)].sum() for km in KM_MAT})  # dân đang trong mốc nay ra ngoài
    chi_so["dan_tang_kc"] = w[d > d0 + 1].sum()  # dân phải đi xa hơn
    return chi_so  # thứ tự này cũng là thứ tự cột của bảng kết quả


def kich_ban_nq1251(nc, g, tp):  # mọi cách giữ lại 1 trạm mỗi nhóm gộp -> scenario_nq1251.csv, gold/kich_ban_nq1251
    w, d0 = g["pop"].values, g.dist_m.values  # trọng số dân; khoảng cách hiện trạng (56 trạm)
    st = tp.copy()  # bản sao bảng trạm
    st["k"] = st.ten_tram.str.replace(r"^Trạm Y tế (phường|xã) ", "", regex=True).map(norm_name)  # tên xã chuẩn hoá từ tên trạm
    k2id = dict(zip(st.k, st.ma_tram))  # tên -> mã trạm
    nhom_gop = [[k2id[norm_name(n)] for n in grp if norm_name(n) in k2id] for grp in NQ1251_GROUPS]  # 8 nhóm mã trạm bị gộp (trừ trạm đã bỏ)
    nhom_gop = [grp for grp in nhom_gop if grp]  # nhóm không còn trạm nào thì bỏ cả nhóm
    co_dinh = [s for s in st.ma_tram if not any(s in grp for grp in nhom_gop)]  # trạm không thuộc nhóm nào (gồm cả trạm thêm mới)
    n_sau = len(co_dinh) + len(nhom_gop)  # số trạm còn lại sau khi gộp (mặc định 47)
    kc = {r.ma_tram: np.sqrt((g.x_m.values - r.x_m) ** 2 + (g.y_m.values - r.y_m) ** 2) for r in st.itertuples()}  # từ mọi ô tới từng trạm, tính một lần
    nen = np.minimum.reduce([np.full(len(g), np.inf), *[kc[ma] for ma in co_dinh]])  # tới trạm gần nhất trong các trạm không bị gộp
    kb = []  # kết quả từng tổ hợp
    for combo in itertools.product(*nhom_gop):  # mọi cách giữ lại 1 trạm mỗi nhóm (2x2x2x2x2x3x2x2 = 384)
        d = np.minimum.reduce([nen, *[kc[ma] for ma in combo]])  # khoảng cách khi chỉ còn 47 trạm
        kb.append(dict(giu_lai=";".join(combo), **chi_so_phu(w, d, d0)))  # trạm giữ lại, độ phủ, dân bị ảnh hưởng
    kb = pd.DataFrame(kb)  # bảng tổ hợp
    goc = dict(kich_ban=f"{len(st)} trạm (hiện trạng)", giu_lai="", **chi_so_phu(w, d0, d0))  # hiện trạng: so với chính nó nên không ai mất phủ
    tot = kb.sort_values(["ty_le_1km", "kc_trung_vi_m"], ascending=[False, True]).iloc[0].to_dict()  # tổ hợp tốt nhất
    xau = kb.sort_values(["ty_le_1km", "kc_trung_vi_m"], ascending=[True, False]).iloc[0].to_dict()  # tổ hợp kém nhất
    tot["kich_ban"], xau["kich_ban"] = f"{n_sau} trạm - giữ trạm tốt nhất mỗi nhóm", f"{n_sau} trạm - giữ trạm kém nhất mỗi nhóm"  # đặt nhãn
    sc = pd.DataFrame([goc, tot, xau]).round(2)  # 3 kịch bản, cột theo thứ tự của dòng hiện trạng
    sc["so_to_hop_da_xet"] = [1, len(kb), len(kb)]  # số tổ hợp đã xét
    nc.xuat("scenario_nq1251.csv", sc, S, note="kich ban giu 1 tram moi nhom gop NQ 1251")  # vào hàng chờ (Bước 5 ghi)
    nc.gold_nho(sc, "gold/kich_ban_nq1251")  # vào hàng chờ Gold (Bước 5 ghi)
    mang = {ten: co_dinh + [m for m in r["giu_lai"].split(";") if m] for ten, r in (("tot", tot), ("xau", xau))}  # trạm còn lại của hai kịch bản
    return mang  # dùng lại ở 4.3d để tính đủ chỉ số (đường đi, thời gian, số dân mỗi trạm)


# ======================= 4.3b CẦN THÊM BAO NHIÊU ĐIỂM, Ở ĐÂU – THAM LAM BAO PHỦ TỐI ĐA (A10, A21) – Bước 07c =======================
def chon_ung_vien(nc, g):  # ứng viên = ô đông dân nhất mỗi khối 300 m x 300 m (Spark: row_number trên cửa sổ)
    F, W = nc.F, nc.Window  # hàm cột, cửa sổ
    hang_trong_khoi = F.row_number().over(W.partitionBy("br", "bc").orderBy(F.desc("pop"), "row", "col"))  # xếp hạng ô theo dân trong khối
    return (nc.tao_df(g[["cell_id", "row", "col", *XY, "lon", "lat", "ma_tram", "ten_day_du", "pop"]])  # mọi ô có dân
            .withColumn("br", F.floor(F.col("row") / KHOI_UV)).withColumn("bc", F.floor(F.col("col") / KHOI_UV))  # khối chứa ô (mặc định 3 x 3 ô)
            .withColumn("_r", hang_trong_khoi)  # hạng của ô trong khối
            .filter("_r = 1").orderBy("br", "bc").toPandas())  # giữ ô đông dân nhất mỗi khối


def tham_lam(g, uv, phu0, wv):  # mỗi bước chọn ứng viên phủ thêm nhiều dân nhất (trọng số wv), tới khi điểm tốt nhất phủ thêm chưa tới nửa người
    chua = np.where(~phu0)[0]  # chỉ số ô chưa được phủ
    lan_can = cKDTree(g[XY].values[chua]).query_ball_point(uv[XY].values, MAIN_M)  # ô chưa phủ trong bán kính phủ
    hang = np.repeat(np.arange(len(lan_can)), [len(n) for n in lan_can])  # hàng ma trận = ứng viên
    cot = np.concatenate([np.asarray(n, int) for n in lan_can]) if len(hang) else np.array([], int)  # cột = ô chưa phủ
    Mx = csr_matrix((np.ones(len(hang)), (hang, cot)), shape=(len(lan_can), len(chua)))  # ma trận phủ thưa
    wu = wv[chua].astype(float).copy()  # dân của các ô chưa phủ
    chon, them = [], []  # kết quả: ứng viên được chọn, số dân điểm đó phủ thêm
    while True:  # mỗi vòng chọn một điểm
        loi = Mx @ wu  # dân phủ thêm của từng ứng viên
        j = int(loi.argmax())  # ứng viên tốt nhất
        if loi[j] < 0.5:  # điểm tốt nhất cũng chưa phủ thêm được một người (dân của ô là ước tính, có số lẻ)
            break  # dừng
        chon.append(j)  # ghi nhận ứng viên
        them.append(float(loi[j]))  # số dân phủ thêm
        wu[Mx[j].indices] = 0.0  # ô vừa được phủ không tính lại
    ty_le = 100 * np.cumsum([wv[phu0].sum(), *them]) / wv.sum()  # % được phủ khi thêm 0, 1, 2... điểm
    vun = 100 * (wv[chua][np.unique(cot)].sum() - sum(them)) / wv.sum()  # % dân còn sót trong tầm của ứng viên nhưng mỗi điểm chỉ phủ thêm chưa tới nửa người
    return chon, them, ty_le, vun  # thứ tự ưu tiên, phần phủ thêm, đường cong độ phủ, phần sót vụn


def so_diem_de_dat(ty_le, muc, vun):  # số điểm cần thêm để đạt `muc` % dân, theo thứ tự tham lam (gần tối ưu, không bảo đảm ít nhất tuyệt đối – A21)
    dat = np.flatnonzero(ty_le >= muc - vun - 1e-9)  # các số điểm đã đạt mức này (phần sót vụn, mỗi điểm chưa tới nửa người, coi như đã phủ)
    return (int(dat[0]), True) if len(dat) else (len(ty_le) - 1, False)  # số nhỏ nhất, đạt; không đạt được thì đặt hết các điểm còn có ích


def so_diem_dang_chon(ty_le, n_tram, vun):  # số điểm đề xuất K theo cách người dùng chọn trong tham_so.toml (A21), và có đúng như người dùng muốn không
    if MUC_TIEU_PCT:  # cách B: đạt % dân mong muốn
        return so_diem_de_dat(ty_le, MUC_TIEU_PCT, vun)  # số điểm theo thứ tự tham lam; False nếu không đạt được mục tiêu
    muon_them = max(TONG_SO_TRAM - n_tram, 0) if TONG_SO_TRAM else KMAX  # cách C: thêm cho đủ số trạm; cách A: số người dùng ghi
    K = min(muon_them, len(ty_le) - 1)  # không nhiều hơn số điểm đủ để phủ hết dân
    return K, K == muon_them  # False: chỉ cần ít điểm hơn số người dùng muốn là đã phủ hết


def nhan_dang_chon(K, du, ty_le):  # chữ ở dòng đầu bảng so_diem_can_them.csv: cách đang chọn, kèm lưu ý khi không làm đúng như yêu cầu
    if du:  # làm đúng như người dùng muốn
        return f"Đang chọn: {CACH_CHON}"  # chỉ ghi cách chọn
    if MUC_TIEU_PCT:  # cách B mà mục tiêu không đạt được
        return f"Đang chọn: {CACH_CHON} – KHÔNG ĐẠT, tối đa {chu_so(round(ty_le[K], 2))}%"  # nói rõ mức tối đa
    return f"Đang chọn: {CACH_CHON} – chỉ cần {K} điểm là phủ hết"  # cách A, C: thêm nữa không phủ thêm ai


def bang_so_diem(nc, them, ty_le, tong, n_tram, K, du, vun):  # trả lời "cần thêm bao nhiêu điểm" cho cách đang chọn và các mức tham khảo -> so_diem_can_them.csv
    truong_hop = [(nhan_dang_chon(K, du, ty_le), MUC_TIEU_PCT or np.nan, K, du)]  # dòng đầu: cấu hình của người dùng
    for m in MUC_THAM_KHAO:  # các mức % dân tham khảo
        if m > ty_le[0]:  # chỉ các mức hiện chưa đạt
            k_, dat = so_diem_de_dat(ty_le, m, vun)  # số điểm, có đạt được không
            truong_hop.append((f"Đạt {chu_so(m)}% dân" if dat else f"Không đạt được {chu_so(m)}% dân", m, k_, dat))  # một dòng
    b = pd.DataFrame(truong_hop, columns=["truong_hop", "muc_pct", "so_diem_can_them", "dat_duoc"])  # mỗi trường hợp một dòng
    k = b.so_diem_can_them.values  # số điểm của từng dòng
    b["tong_so_tram"] = n_tram + k  # trạm đang có + điểm thêm
    b[f"ty_le_{MK}km_pct"] = ty_le[k].round(2)  # % dân trong ngưỡng chính khi đó
    b["dan_con_ngoai"] = (tong * (1 - ty_le[k] / 100)).round().astype(int)  # số dân vẫn ở ngoài ngưỡng
    b["diem_cuoi_phu_them"] = [round(them[i - 1]) if i else 0 for i in k]  # điểm cuối cùng phủ thêm được bao nhiêu người
    b = b[["truong_hop", "muc_pct", "so_diem_can_them", "tong_so_tram", f"ty_le_{MK}km_pct", "dan_con_ngoai", "diem_cuoi_phu_them", "dat_duoc"]]  # thứ tự cột
    nc.xuat("so_diem_can_them.csv", b, S, note=f"so diem can them de dat tung muc % dan trong {CK} (A10, A21)")  # vào hàng chờ


def diem_dat_moi(nc, g, tp, uv):  # số điểm cần thêm, đường cong độ phủ, vị trí điểm đề xuất -> so_diem_can_them, greedy_curve, greedy_sites
    phu0 = g.dist_m.values <= MAIN_M  # ô đã được các trạm hiện có phủ trong ngưỡng chính
    cot_luy, cot_sau = f"ty_le_{MK}km_pct", f"ty_le_{MK}km_sau_pct"  # tên cột đi theo ngưỡng chính
    nc.log.info("4. Ung vien: %d; o chua phu %s: %d (%.0f nguoi)", len(uv), CK, int((~phu0).sum()), g["pop"].values[~phu0].sum())  # in
    chon, them, ty_le, vun = tham_lam(g, uv, phu0, g["pop"].values)  # mục tiêu 1: toàn dân, quyết định các điểm đề xuất
    _, them60, ty_le60, _ = tham_lam(g, uv, phu0, g["pop60"].values)  # mục tiêu 2: dân 60+, chỉ để vẽ đường cong so sánh
    K, du = so_diem_dang_chon(ty_le, len(tp), vun)  # số điểm đề xuất theo tham_so.toml; du = False khi không làm đúng như yêu cầu
    nc.log.info("4. %s: them %d diem (%d -> %d tram), trong %s %.2f%% -> %.2f%%; phu het can %d diem", CACH_CHON, K, len(tp),  # in
                len(tp) + K, CK, ty_le[0], ty_le[K], len(them))  # (tiếp)
    if not du:  # không làm đúng như người dùng muốn: nói rõ trong log
        nc.log.warning("CAN XEM: %s", nhan_dang_chon(K, du, ty_le))  # mục tiêu không đạt được, hoặc chỉ cần ít điểm hơn
    bang_so_diem(nc, them, ty_le, g["pop"].sum(), len(tp), K, du, vun)  # bảng số điểm cần thêm
    dai = max(K, KMAX) + 1  # đường cong vẽ ít nhất tới KMAX điểm để thấy xu hướng
    duong_cong = [pd.DataFrame({"muc_tieu": ten, "K": range(len(tl[:dai])), cot_luy: tl[:dai], "dan_moi_duoc_phu": [0.0, *th][:dai]})  # một mục tiêu
                  for ten, th, tl in ((f"Dân {B}", them, ty_le), (f"Dân 60+ {B}", them60, ty_le60))]  # (tiếp) hai mục tiêu
    nc.xuat("greedy_curve.csv", pd.concat(duong_cong).round(3), S, note=f"do phu {CK} theo so diem moi K (A10)")  # vào hàng chờ
    diem = []  # bảng điểm đề xuất
    for i, c in enumerate(uv.iloc[chon[:K]].itertuples(), 1):  # từng điểm được chọn, theo thứ tự ưu tiên
        diem.append({"thu_tu": i, "cell_id": c.cell_id, "lon": round(c.lon, 5), "lat": round(c.lat, 5), "xa": c.ten_day_du,  # vị trí
                     "dan_moi_duoc_phu": round(them[i - 1]), cot_sau: round(ty_le[i], 2)})  # (tiếp) lợi ích
    sites = pd.DataFrame(diem, columns=["thu_tu", "cell_id", "lon", "lat", "xa", "dan_moi_duoc_phu", cot_sau])  # có thể rỗng
    sites["x_m"], sites["y_m"] = utm49n(sites.lon.values, sites.lat.values)  # toạ độ mét
    dd, ii = cKDTree(tp[XY].values).query(sites[XY].values)  # trạm hiện hữu gần nhất
    sites["kc_toi_tram_hien_huu_m"] = dd.round(0)  # khoảng cách tới trạm hiện hữu
    sites["tram_hien_huu_gan_nhat"] = tp.ten_tram.values[ii]  # tên trạm hiện hữu gần nhất
    nc.xuat("greedy_sites.csv", sites, S, note=f"diem dat moi de xuat (tham lam, R = {CK}, A10, A21)")  # vào hàng chờ
    nc.gold_nho(sites, "gold/fact_optimal_facility_placement")  # vào hàng chờ Gold
    return sites  # bảng điểm đề xuất


def cham_mang_luoi(g, ds):  # chấm từng trạm của mạng lưới ds, nhờ khoảng cách từ mỗi ô tới trạm gần nhất và trạm gần thứ hai
    xy, dan = ds[XY].values, g["pop"].values  # toạ độ các trạm; dân từng ô
    d, i = cKDTree(xy).query(g[XY].values, k=2)  # mỗi ô: khoảng cách và số thứ tự của 2 trạm gần nhất
    o = pd.DataFrame({"tram": i[:, 0], "dan_phuc_vu": dan,  # dân được tính cho trạm gần nhất
                      "dan_chi_tram_nay_phu": dan * ((d[:, 0] <= MAIN_M) & (d[:, 1] > MAIN_M)),  # trong ngưỡng chỉ có đúng một trạm
                      "nguoi_met_them": dan * (d[:, 1] - d[:, 0])})  # thiếu trạm này thì phải tới trạm thứ hai: tổng quãng đường tăng
    t = o.groupby("tram").sum().reindex(range(len(ds)), fill_value=0)  # cộng theo trạm; trạm không có ô nào -> 0
    kc, gan = cKDTree(xy).query(xy, k=2)  # hai trạm gần nhất của từng trạm, thường cái đầu là chính nó
    khac = np.where(gan[:, 0] == np.arange(len(ds)), gan[:, 1], gan[:, 0])  # số thứ tự của trạm khác gần nhất
    return ds[["ma_tram", "ten_tram", "loai", "xa"]].assign(  # thông tin trạm và các cột chấm điểm
        dan_phuc_vu=t.dan_phuc_vu.values, dan_chi_tram_nay_phu=t.dan_chi_tram_nay_phu.values,  # (tiếp)
        di_xa_them_tb_m=t.nguoi_met_them.values / np.where(t.dan_phuc_vu > 0, t.dan_phuc_vu, np.nan),  # (tiếp) trung bình mỗi người
        tram_khac_gan_nhat=ds.ten_tram.values[khac], cach_tram_khac_m=kc.max(axis=1), nguoi_met_them=t.nguoi_met_them.values)  # (tiếp)


def nhan_xet_tram(r):  # một câu đọc hiểu ngay cho từng trạm trong bảng chấm điểm
    if r.dan_phuc_vu == 0:  # ô dân nào cũng gần trạm khác hơn
        return "Không có ô dân nào gần trạm này nhất"  # không có gì để chấm
    if r.dan_chi_tram_nay_phu > 0:  # có nhóm dân chỉ trông vào trạm này
        return f"{so_vn(r.dan_chi_tram_nay_phu)} người chỉ có {'điểm' if r.loai == 'đề xuất' else 'trạm'} này trong {CK}"  # số dân đó
    return f"Dân quanh đây còn trạm khác trong {CK}; thiếu trạm này thì đi xa thêm trung bình {so_vn(r.di_xa_them_tb_m)} m"  # mức ảnh hưởng


def cham_diem_tram(nc, g, tp, sites):  # trạm đang có (xếp hạng) và điểm đề xuất: mỗi nơi quan trọng tới đâu với độ phủ (A21) -> cham_diem_tram.csv
    co = tp.assign(loai="đang có", xa=tp.ten_day_du)  # trạm đang có
    moi = sites.assign(loai="đề xuất", ma_tram=[f"DX{i:02d}" for i in sites.thu_tu], ten_tram=[f"Điểm đề xuất {i}" for i in sites.thu_tu])  # điểm đề xuất
    a = cham_mang_luoi(g, co).sort_values(["dan_chi_tram_nay_phu", "nguoi_met_them"], ascending=False)  # chấm mạng lưới hiện nay, quan trọng nhất trước
    b = cham_mang_luoi(g, pd.concat([co, moi], ignore_index=True)).tail(len(moi))  # chấm điểm đề xuất khi đã đặt đủ các điểm
    bang_cham = pd.concat([a.assign(hang=range(1, len(a) + 1)), b.assign(hang=sites.thu_tu.values)], ignore_index=True)  # hạng trong từng loại
    so = ["dan_phuc_vu", "dan_chi_tram_nay_phu", "di_xa_them_tb_m", "cach_tram_khac_m"]  # các cột số
    bang_cham[so] = bang_cham[so].round().astype("Int64")  # làm tròn tới người, mét
    bang_cham["nhan_xet"] = [nhan_xet_tram(r) for r in bang_cham.itertuples()]  # câu nhận xét
    cot = ["loai", "hang", "ma_tram", "ten_tram", "xa", *so[:3], "tram_khac_gan_nhat", "cach_tram_khac_m", "nhan_xet"]  # thứ tự cột
    nc.xuat("cham_diem_tram.csv", bang_cham[cot], S, note=f"cham tung tram rieng le theo do phu {CK}: de ra soat, khong phai de nghi dong tram (A16, A21)")  # hàng chờ
    nc.log.info("4. Cham diem: %d/%d tram dang co la tram duy nhat trong %s cua mot nhom dan", int((a.dan_chi_tram_nay_phu >= 0.5).sum()), len(a), CK)  # in


def truoc_sau(nc, g, tp, sites, do_thi):  # trước / sau khi thêm K điểm đề xuất -> greedy_before_after.csv
    w, w60 = g["pop"].values, g["pop60"].values  # dân, dân 60+
    xy_o = g[XY].values  # toạ độ các ô
    ba = []  # các dòng kết quả
    for K in sorted({0, 1, 3, 5, 10, KS_SO_DIEM, KMAX, len(sites)}):  # các mức K, luôn gồm số điểm khảo sát và mọi điểm đề xuất
        if K > len(sites):  # không đủ điểm
            continue  # bỏ qua
        pts = np.vstack([tp[XY].values, sites[XY].values[:K]])  # trạm hiện có + K điểm mới
        d, _ = cKDTree(pts).query(xy_o)  # khoảng cách chim bay mới
        kc_n, _, _ = do_thi.dijkstra(pts, "dai")  # Dijkstra với bộ trạm mới
        dn = kc_n[g.nut_duong.values] + g.kc_ra_duong_m.values  # khoảng cách đường đi mới của từng ô
        ok = np.isfinite(dn)  # ô tới được
        dong = {"K": K, "so_tram": len(pts)}  # dòng kết quả; tên cột bên dưới đi theo ngưỡng trong tham_so.toml
        dong.update({f"ty_le_{ma_so(km)}km": ty_le_pct(w, d <= km * 1000) for km in THRESH_KM})  # % dân trong từng mốc, chim bay
        dong[f"ty_le60_{MK}km"] = ty_le_pct(w60, d <= MAIN_M)  # % dân 60+ trong ngưỡng chính
        dong[f"dan_tren_{WK}km"], dong[f"dan60_tren_{WK}km"] = w[d > WHITE_M].sum(), w60[d > WHITE_M].sum()  # dân ở vùng trắng
        dong["kc_trung_vi_m"] = wquantile(d, w, 0.5)  # khoảng cách trung vị
        dong[f"ty_le_{MK}km_mang_duong"] = ty_le_pct(w, ok & (dn <= MAIN_M))  # % trong ngưỡng chính theo đường
        dong[f"ty_le_{WK}km_mang_duong"] = ty_le_pct(w, ok & (dn <= WHITE_M))  # % trong ngưỡng vùng trắng theo đường
        ba.append(dong)  # thêm vào bảng
    ba = pd.DataFrame(ba).round(2)  # bảng trước/sau
    nc.xuat("greedy_before_after.csv", ba, S, note="truoc / sau khi them K diem de xuat")  # vào hàng chờ (Bước 5 ghi)
    for _, r in ba.iterrows():  # in
        nc.log.info("4. K=%d: trong %s %.2f%%, dan cach tram > %s: %.0f", r.K, CK, r[f"ty_le_{MK}km"], CW, r[f"dan_tren_{WK}km"])  # dòng log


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
        *[dem_neu(nc, F.col("d") <= km * 1000).alias(f"cskcb_{ma_so(km)}km") for km in BK_CSKCB],  # số CSKCB trong 1/2/3/5 km (và bán kính gộp trạm)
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
                    *[f"cskcb_{ma_so(km)}km" for km in BK_CSKCB],  # (tiếp) số CSKCB theo từng bán kính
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
    o["ung_vien_A15_moi"] = o[COT_CSKCB_GOP] >= A15_NGUONG  # A15 mới: >= 6 CSKCB trong 2 km (hai số nhập ở tham_so.toml)
    o["ung_vien_A15_cu"] = (o.cskcb_1km >= MIN_KCB_1KM) & (o.dan_phuc_vu < nguong_dan) & (o.tyt_gan_nhat_m <= MAX_TYT_GAN_M)  # A15 cũ
    return o  # bảng đã đánh dấu


def danh_gia(ten, du_doan, thuc_te):  # bảng nhầm lẫn + kiểm định siêu bội cho một quy tắc
    N = len(thuc_te)  # số xã đem so (mặc định 56)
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


def doi_soat_quy_tac(nc, tat_ca):  # 5 quy tắc đem so với danh sách xã NQ 1251 đã gộp -> doi_soat_nq1251_quy_tac.csv
    la_goc = (tat_ca.ma_tram == tat_ca.ma_xa).values  # trạm gốc của xã; trạm thêm mới không có trong NQ 1251 nên không đem so
    o = tat_ca[la_goc]  # chỉ các trạm gốc
    thuc = o.xa_bi_gop_nq1251.values  # nhãn thực tế
    quy_tac = {f"A15 moi: >= {A15_NGUONG} CSKCB trong {CG}": o.ung_vien_A15_moi.values,  # 5 quy tắc đem so
               f"A15 cu: >= {MIN_KCB_1KM} CSKCB/1km + dan < trung vi + TYT khac <= {MAX_TYT_GAN_M} m": o.ung_vien_A15_cu.values,  # (tiếp)
               f"Chi >= {MIN_KCB_1KM} CSKCB trong 1 km": (o.cskcb_1km >= MIN_KCB_1KM).values,  # (tiếp)
               "CSKCB gan nhat <= 1000 m": (o.kc_cskcb_gan_nhat_m <= 1000).values,  # (tiếp)
               f">= {A15_NGUONG} CSKCB/{ma_so(GOP_BAN_KINH_KM)}km VA TYT khac <= {MAX_TYT_GAN_M} m":  # (tiếp)
                   ((o[COT_CSKCB_GOP] >= A15_NGUONG) & (o.tyt_gan_nhat_m <= MAX_TYT_GAN_M)).values}  # (tiếp)
    bang_qt = pd.DataFrame([danh_gia(k_, v_, thuc) for k_, v_ in quy_tac.items()])  # bảng đối soát quy tắc
    nc.xuat("doi_soat_nq1251_quy_tac.csv", bang_qt, S, note="p-value lac quan vi nguong chon sau khi biet NQ 1251 (A15)")  # hàng chờ
    dd_ = o.ung_vien_A15_moi.values  # dự đoán theo A15 mới
    tat_ca["phan_loai_nq1251"] = "Tram them moi - khong doi chieu NQ 1251"  # nhãn mặc định cho trạm thêm mới
    tat_ca.loc[la_goc, "phan_loai_nq1251"] = np.select([dd_ & thuc, dd_ & ~thuc, ~dd_ & thuc],  # phân loại từng xã
                                                       ["TP - du doan dung", "FP - du doan gop nhung NQ 1251 giu",  # (tiếp)
                                                        "FN - NQ 1251 gop nhung quy tac bo sot"], default="TN - ca hai deu giu")  # (tiếp)
    return tat_ca  # bảng thêm cột phân loại


def xuat_tyt_cskcb(nc, o):  # các bảng TYT – CSKCB và danh sách ứng viên rà soát vào hàng chờ
    nc.xuat("tyt_cskcb.csv", o.drop(columns=["ten_xa", "ma_xa"]).sort_values(COT_CSKCB_GOP, ascending=False).round(2), S,  # vào hàng chờ
            note=f"khoang cach va so CSKCB quanh moi TYT; ung_vien_A15_moi = >= {A15_NGUONG} CSKCB/{ma_so(GOP_BAN_KINH_KM)}km (danh sach ra soat)")  # (tiếp)
    nc.gold_nho(o.drop(columns=["ten_xa", "ma_xa"]), "gold/tyt_cskcb")  # vào hàng chờ Gold
    gg = (o.groupby("nhom_dia_ban").agg(  # tổng hợp theo nhóm địa bàn
        so_tram=("ma_tram", "count"), kc_cskcb_gan_nhat_tb_m=("kc_cskcb_gan_nhat_m", "mean"),  # số trạm, khoảng cách TB
        kc_cskcb_gan_nhat_min_m=("kc_cskcb_gan_nhat_m", "min"), kc_cskcb_gan_nhat_max_m=("kc_cskcb_gan_nhat_m", "max"),  # min, max
        cskcb_2km_tb=("cskcb_2km", "mean"), cskcb_2km_max=("cskcb_2km", "max"),  # số CSKCB trong 2 km
        so_tram_khong_co_cskcb_2km=("cskcb_2km", so_tram_bang_0), so_tram_khong_co_cskcb_3km=("cskcb_3km", so_tram_bang_0),  # trạm không có
        tyt_gan_nhat_tb_m=("tyt_gan_nhat_m", "mean"), tyt_gan_nhat_min_m=("tyt_gan_nhat_m", "min"),  # TYT lân cận
        dan_phuc_vu_tb=("dan_phuc_vu", "mean"), **{f"ty_le_{MK}km_tb": (COT_TRONG, "mean")},  # dân, % trong ngưỡng chính
        so_ung_vien_A15_moi=("ung_vien_A15_moi", "sum")).reset_index().round(2))  # số ứng viên
    nc.xuat("tyt_cskcb_theo_nhom.csv", gg, S, note="CSKCB quanh TYT theo nhom dia ban (A15, A17)")  # vào hàng chờ
    theo_xa = o[o.ma_tram == o.ma_xa][khong_trung(["ma_tram", "ten_day_du", "quan_huyen", "nhom_dia_ban", "dan", "dan_phuc_vu", "cskcb_1km",  # bảng theo xã
                 COT_CSKCB_GOP, "kc_cskcb_gan_nhat_m", "tyt_gan_nhat_m", "xa_bi_gop_nq1251", "ung_vien_A15_moi", "phan_loai_nq1251"])]  # (tiếp)
    nc.xuat("doi_soat_nq1251_theo_xa.csv", theo_xa.sort_values(["phan_loai_nq1251", COT_CSKCB_GOP], ascending=[True, False]).round(2),  # hàng chờ
            S, note="phan loai tung xa: quy tac A15 moi vs NQ 1251")  # (tiếp)
    u = o[o.ung_vien_A15_moi].copy()  # ứng viên rà soát
    u["trang_thai_nq1251"] = np.where(u.xa_bi_gop_nq1251, "Da gop tu 01/01/2025 theo NQ 1251",  # trạng thái
                                      "Chua gop - de nghi So Y te ra soat")  # (tiếp)
    trong_do = " (trong do " if GOP_BAN_KINH_KM == 2 else "; trong 2 km co "  # số theo cấp luôn đếm trong 2 km; đổi bán kính thì nói rõ
    u["ly_do"] = (u[COT_CSKCB_GOP].astype(str) + f" CSKCB trong {CG}{trong_do}" + u.cap_co_ban_2km.astype(str) + " cap co ban, "  # lý do
                  + u.cap_chuyen_sau_2km.astype(str) + " cap chuyen sau); CSKCB gan nhat " + u.kc_cskcb_gan_nhat_m.astype(int).astype(str)  # (tiếp)
                  + " m; TYT lan can " + u.tyt_gan_nhat_m.astype(int).astype(str) + " m")  # (tiếp)
    cot_u = ["ma_tram", "ten_tram", "quan_huyen", "nhom_dia_ban", "dan_phuc_vu", COT_CSKCB_GOP, "cap_co_ban_2km", "cap_chuyen_sau_2km",  # cột
             "kc_cskcb_gan_nhat_m", "tyt_gan_nhat", "tyt_gan_nhat_m", COT_TRONG, "xa_bi_gop_nq1251", "trang_thai_nq1251", "ly_do"]  # (tiếp)
    nc.xuat("ung_vien_gop_tram.csv", u[cot_u].sort_values(COT_CSKCB_GOP, ascending=False).round(2), S,  # vào hàng chờ
            note=f"ung vien RA SOAT (khong phai de nghi dong cua); nguong {A15_NGUONG} CSKCB trong {ma_so(GOP_BAN_KINH_KM)} km (A15, A16)")  # (tiếp)
    nc.log.info("4. Ung vien A15: %d/%d tram, %d da bi NQ 1251 gop, %d chua gop: %s", len(u), len(o), int(u.xa_bi_gop_nq1251.sum()),  # in
                int((~u.xa_bi_gop_nq1251).sum()), ", ".join(u[~u.xa_bi_gop_nq1251].ten_tram))  # (tiếp)


# ======================= 4.3d PHƯƠNG ÁN GỘP TRẠM THEO QUY TẮC, SO VỚI NQ 1251 (A15, A22) =======================
def gan_tram(g, tp, giu):  # mỗi ô -> khoảng cách (m, chim bay) và mã trạm gần nhất, khi mạng lưới chỉ còn các trạm trong danh sách giu
    con = tp[tp.ma_tram.isin(giu)]  # các trạm còn lại
    d, i = cKDTree(con[XY].values).query(g[XY].values)  # trạm gần nhất của từng ô
    return d, con.ma_tram.values[i]  # khoảng cách, mã trạm


def tai_tram(w, ma):  # số dân mỗi trạm phục vụ: dân của ô tính cho trạm gần nhất (cùng cách với tram_vung_phuc_vu_spark.csv)
    return pd.Series(w).groupby(ma).sum()  # cộng dân theo mã trạm


def hai_khi_bo_rieng(g, tp, ung_vien, d0):  # tác hại khi bỏ riêng từng ứng viên: dân bị đẩy ra ngoài ngưỡng chính, tổng quãng đường tăng (người x mét)
    w, tat_ca = g["pop"].values, list(tp.ma_tram)  # dân từng ô; mọi trạm đang có
    hai = []  # một dòng mỗi ứng viên
    for ma in ung_vien.ma_tram:  # từng ứng viên
        d, _ = gan_tram(g, tp, [m for m in tat_ca if m != ma])  # mạng lưới thiếu trạm này
        hai.append((w[(d0 <= MAIN_M) & (d > MAIN_M)].sum(), (w * (d - d0)).sum()))  # dân mất phủ, người x mét đi thêm
    return ung_vien.assign(_mat=[h[0] for h in hai], _met=[h[1] for h in hai]).sort_values(["_mat", "_met"])  # ít hại nhất đứng trước


def ly_do_giu(mat, nhan, kc_nhan, qua_tai, ten, tran):  # câu giải thích vì sao giữ lại một ứng viên; chuỗi rỗng = gộp được
    if mat > GOP_MAT_PHU:  # điều kiện 1: phương án đẩy quá nhiều người ra ngoài ngưỡng chính
        return f"Gộp thì {so_vn(round(mat))} người ra ngoài {CK} (cho phép {so_vn(GOP_MAT_PHU)})"  # lý do thứ nhất
    if kc_nhan > GOP_KC_NHAN_KM * 1000:  # điều kiện 2: trạm nhận phần lớn dân ở quá xa
        return f"Trạm nhận phần lớn dân ({ten[nhan]}) cách {so_vn(round(kc_nhan))} m, xa hơn {chu_so(GOP_KC_NHAN_KM)} km"  # lý do thứ hai
    if len(qua_tai):  # điều kiện 3: có trạm nhận phải phục vụ quá trần
        return f"Gộp thì {ten[qua_tai.idxmax()]} phải phục vụ {so_vn(round(qua_tai.max()))} người, quá trần {so_vn(round(tran))}"  # lý do thứ ba
    return ""  # đạt cả hai điều kiện


def tram_nhan(g, tp, ma, a0, a, thu):  # trạm nhận phần lớn dân của trạm `ma` khi chỉ còn các trạm `thu`, và khoảng cách giữa hai trạm (m)
    w, xy = g["pop"].values, tp.set_index("ma_tram")[XY]  # dân từng ô; toạ độ trạm theo mã
    o = a0 == ma  # các ô trạm này đang phục vụ
    nhan = tai_tram(w[o], a[o]).idxmax() if o.any() else min(thu, key=lambda m: np.hypot(*(xy.loc[ma] - xy.loc[m])))  # không có ô nào: trạm gần nhất
    return nhan, float(np.hypot(*(xy.loc[ma] - xy.loc[nhan])))  # mã trạm nhận, khoảng cách chim bay giữa hai trạm


def xet_gop(g, tp, ung_vien):  # xét lần lượt từng ứng viên (ít hại nhất trước): gộp nếu đạt ba điều kiện của A22 -> (bảng xét, trạm còn lại)
    w, ten = g["pop"].values, tp.set_index("ma_tram").ten_tram  # dân từng ô; tên trạm theo mã
    d0, a0 = gan_tram(g, tp, list(tp.ma_tram))  # hiện trạng: khoảng cách và trạm gần nhất của từng ô
    tai0 = tai_tram(w, a0)  # dân mỗi trạm đang phục vụ
    tran = GOP_TAI_PCT / 100 * tai0.max()  # trần dân của một trạm nhận (mặc định 100% = bằng trạm đông nhất hiện nay)
    giu, xet = list(tp.ma_tram), []  # trạm còn lại; kết quả xét từng ứng viên
    for r in hai_khi_bo_rieng(g, tp, ung_vien, d0).itertuples():  # lần lượt từng ứng viên
        thu = [m for m in giu if m != r.ma_tram]  # thử bỏ thêm trạm này
        d, a = gan_tram(g, tp, thu)  # mạng lưới khi đó
        tai = tai_tram(w, a)  # dân mỗi trạm sau khi gộp
        nhan = tai[tai > tai0.reindex(tai.index).fillna(0) + 0.5]  # các trạm phải nhận thêm dân
        ma_nhan, kc_nhan = tram_nhan(g, tp, r.ma_tram, a0, a, thu)  # trạm nhận phần lớn dân của trạm đang xét
        ly_do = ly_do_giu(w[(d0 <= MAIN_M) & (d > MAIN_M)].sum(), ma_nhan, kc_nhan, nhan[nhan > tran], ten, tran)  # vì sao giữ (rỗng = gộp được)
        giu = giu if ly_do else thu  # gộp được thì bỏ trạm khỏi mạng lưới
        xet.append(dict(ma_tram=r.ma_tram, ket_luan="Giữ lại" if ly_do else "Nên gộp", ly_do=ly_do))  # kết luận
    return pd.DataFrame(xet, columns=["ma_tram", "ket_luan", "ly_do"]), giu, tran  # bảng xét theo thứ tự đã xét, mạng lưới cuối, trần dân


def bang_gop_tram(g, tp, ung_vien, xet, giu, tran):  # thêm trạm nhận, quãng đường đi thêm cho từng ứng viên -> phuong_an_gop_tram.csv
    w, ten = g["pop"].values, tp.set_index("ma_tram").ten_tram  # dân từng ô; tên trạm theo mã
    d0, a0 = gan_tram(g, tp, list(tp.ma_tram))  # hiện trạng
    d1, a1 = gan_tram(g, tp, giu)  # sau khi gộp mọi trạm "Nên gộp"
    xy = tp.set_index("ma_tram")[XY]  # toạ độ trạm theo mã
    dong = []  # các cột thêm, theo thứ tự của bảng xét
    for r in xet.itertuples():  # từng ứng viên
        o = a0 == r.ma_tram  # các ô trạm này đang phục vụ
        nhan = tai_tram(w[o], a1[o]).idxmax() if r.ket_luan == "Nên gộp" and o.any() else None  # trạm nhận phần lớn dân của trạm bị gộp
        dong.append(dict(dan_phuc_vu=round(w[o].sum()), tram_nhan_chinh=ten.get(nhan, ""),  # dân đang phục vụ, trạm nhận
                         kc_toi_tram_nhan_m=round(np.hypot(*(xy.loc[r.ma_tram] - xy.loc[nhan]))) if nhan else np.nan,  # khoảng cách hai trạm
                         di_xa_them_tb_m=round(np.average(d1[o] - d0[o], weights=w[o])) if nhan and w[o].sum() else np.nan))  # mỗi người đi thêm
    them = pd.DataFrame(dong, columns=["dan_phuc_vu", "tram_nhan_chinh", "kc_toi_tram_nhan_m", "di_xa_them_tb_m"])  # có thể rỗng khi không có ứng viên
    b = pd.concat([xet.reset_index(drop=True), them], axis=1).merge(ung_vien, on="ma_tram")  # ghép thông tin ứng viên
    du = f"Không ai ra ngoài {CK}" if GOP_MAT_PHU == 0 else f"Tối đa {so_vn(GOP_MAT_PHU)} người ra ngoài {CK}"  # điều kiện 1 đã đạt
    b["ly_do"] = b.ly_do.where(b.ly_do != "", f"{du}; trạm nhận cách dưới {chu_so(GOP_KC_NHAN_KM)} km; không trạm nào phải phục vụ quá {so_vn(round(tran))} người")  # câu cho trạm nên gộp
    b.insert(0, "thu_tu_xet", range(1, len(b) + 1))  # thứ tự đã xét: ít hại nhất trước
    cot = ["thu_tu_xet", "ma_tram", "ten_tram", "quan_huyen", COT_CSKCB_GOP, "dan_phuc_vu", "ket_luan", "ly_do", "tram_nhan_chinh",  # thứ tự cột
           "kc_toi_tram_nhan_m", "di_xa_them_tb_m", "xa_bi_gop_nq1251"]  # (tiếp)
    return b[cot]  # bảng từng ứng viên


def chi_so_mang_luoi(g, tp, giu, do_thi, d0, a0, nq_ma):  # tính lại các tỷ lệ của một mạng lưới trạm (A22) – một dòng của bảng so sánh
    w = g["pop"].values  # dân từng ô
    d, a = gan_tram(g, tp, giu)  # chim bay: khoảng cách, trạm gần nhất
    pts = tp[tp.ma_tram.isin(giu)][XY].values  # toạ độ các trạm còn lại
    kc_n, _, _ = do_thi.dijkstra(pts, "dai")  # mét theo đường tới trạm gần nhất, từ mọi nút đường
    phut, _, _ = do_thi.dijkstra(pts, "phut")  # phút xe máy tới trạm gần nhất, từ mọi nút đường
    dn = kc_n[g.nut_duong.values] + g.kc_ra_duong_m.values  # mét theo đường của từng ô (cộng đoạn ra đường), như Bước 3
    tn = phut[g.nut_duong.values] + g.kc_ra_duong_m.values / DI_BO / 60  # phút của từng ô (đoạn ra đường đi bộ), như Bước 3
    tai = tai_tram(w, a)  # dân mỗi trạm phục vụ
    bo = [m for m in tp.ma_tram if m not in giu]  # các trạm bị gộp
    return {"so_tram": len(giu), "so_tram_bo": len(bo), COT_TRONG: ty_le_pct(w, d <= MAIN_M),  # số trạm, % dân trong ngưỡng chính (chim bay)
            COT_DUONG: ty_le_pct(w, np.isfinite(dn) & (dn <= MAIN_M)), COT_PHUT: ty_le_pct(w, np.isfinite(tn) & (tn <= TIME_MIN)),  # theo đường, theo phút
            COT_XA: w[d > WHITE_M].sum(), f"dan_mat_phu_{MK}km": w[(d0 <= MAIN_M) & (d > MAIN_M)].sum(),  # dân vùng trắng, dân bị đẩy ra ngoài ngưỡng
            "dan_doi_tram": w[a != a0].sum(), "kc_tb_m": np.average(d, weights=w), "kc_trung_vi_m": wquantile(d, w, 0.5),  # đổi trạm, khoảng cách
            "dan_tram_dong_nhat": tai.max(), "tram_dong_nhat": tp.set_index("ma_tram").ten_tram[tai.idxmax()],  # trạm phải phục vụ nhiều dân nhất
            "so_tram_bo_trung_nq1251": len(set(bo) & nq_ma),  # bao nhiêu trạm bị gộp nằm ở xã mà NQ 1251 cũng gộp
            "cac_tram_bo": "; ".join(tp.set_index("ma_tram").ten_tram[bo].str.replace("Trạm Y tế ", ""))}  # tên các trạm bị gộp


def so_sanh_gop(nc, g, tp, do_thi, giu, mang_nq, nq_ma):  # hiện trạng, gộp theo quy tắc, hai kịch bản NQ 1251 -> so_sanh_gop_tram_nq1251.csv
    d0, a0 = gan_tram(g, tp, list(tp.ma_tram))  # hiện trạng: mốc để tính dân mất phủ, dân đổi trạm
    kb = [(f"{len(tp)} trạm (hiện trạng)", list(tp.ma_tram)), (f"{len(giu)} trạm - gộp theo quy tắc (A15, A22)", giu),  # 4 mạng lưới đem so
          (f"{len(mang_nq['tot'])} trạm - NQ 1251, giữ trạm tốt nhất mỗi nhóm", mang_nq["tot"]),  # (tiếp)
          (f"{len(mang_nq['xau'])} trạm - NQ 1251, giữ trạm kém nhất mỗi nhóm", mang_nq["xau"])]  # (tiếp)
    ss = pd.DataFrame([{"kich_ban": ten, **chi_so_mang_luoi(g, tp, ds, do_thi, d0, a0, nq_ma)} for ten, ds in kb])  # mỗi mạng lưới một dòng
    ss = ss.round({COT_TRONG: 2, COT_DUONG: 2, COT_PHUT: 2, COT_XA: 0, f"dan_mat_phu_{MK}km": 0, "dan_doi_tram": 0,  # làm tròn
                   "kc_tb_m": 0, "kc_trung_vi_m": 0, "dan_tram_dong_nhat": 0})  # (tiếp)
    nc.xuat("so_sanh_gop_tram_nq1251.csv", ss, S, note=f"do phu {CK} tinh lai khi gop tram: quy tac A15/A22 so voi NQ 1251 (chi so khoang cach, khong xet nang luc tram)")  # hàng chờ
    nc.gold_nho(ss, "gold/kich_ban_gop_tram")  # vào hàng chờ Gold (Bước 5 ghi)
    return ss  # bảng so sánh


def phuong_an_gop(nc, g, tp, o, do_thi, mang_nq):  # 4.3d: ứng viên nào nên gộp, độ phủ sau khi gộp, so với NQ 1251 (A15, A22)
    goc = o[o.ma_tram == o.ma_xa]  # chỉ trạm gốc của 56 xã (trạm thêm mới không xét gộp, như so sánh NQ 1251)
    ung_vien = goc[goc.ung_vien_A15_moi][["ma_tram", "ten_tram", "quan_huyen", COT_CSKCB_GOP, "xa_bi_gop_nq1251"]]  # ứng viên A15
    xet, giu, tran = xet_gop(g, tp, ung_vien)  # xét từng ứng viên
    nc.xuat("phuong_an_gop_tram.csv", bang_gop_tram(g, tp, ung_vien, xet, giu, tran), S,  # vào hàng chờ
            note=f"ung vien A15 nen gop / giu lai theo A22 (mat phu toi da {GOP_MAT_PHU:g} nguoi, tram nhan <= {GOP_KC_NHAN_KM:g} km, tran {GOP_TAI_PCT:g}% tram dong nhat); ra soat, khong phai de nghi dong tram")  # (tiếp)
    ss = so_sanh_gop(nc, g, tp, do_thi, giu, mang_nq, set(goc[goc.xa_bi_gop_nq1251].ma_tram))  # tính lại tỷ lệ, so với NQ 1251
    nc.log.info("4. Gop tram (A22): %d/%d ung vien nen gop -> %d tram; trong %s %.2f%% -> %.2f%%; NQ 1251 (%d tram): %.2f%%; trung NQ 1251: %d",  # in
                len(tp) - len(giu), len(ung_vien), len(giu), CK, ss[COT_TRONG][0], ss[COT_TRONG][1], ss.so_tram[2], ss[COT_TRONG][2],  # (tiếp)
                ss.so_tram_bo_trung_nq1251[1])  # (tiếp)


# ======================= MỤC LỤC CỦA PHẦN 4.3 =======================
def chay(nc, d2, d3, g3, g5):  # chạy phần 4.3; d2/d3 = kết quả Bước 2/3; g3/g5 = KPI theo xã / vùng phục vụ (4.1)
    tp = d3["tp"]  # các trạm đang dùng (pandas), mặc định 56
    g = bang_o_dan(nc, d3)  # mọi ô có dân (pandas)
    mang_nq = kich_ban_nq1251(nc, g, tp)  # 4.3a kịch bản gộp trạm NQ 1251 (trả mạng lưới tốt nhất / kém nhất)
    uv = chon_ung_vien(nc, g)  # 4.3b ứng viên vị trí mới
    sites = diem_dat_moi(nc, g, tp, uv)  # cần thêm bao nhiêu điểm, ở đâu (tham lam)
    truoc_sau(nc, g, tp, sites, d3["do_thi"])  # trước / sau khi thêm K điểm
    cham_diem_tram(nc, g, tp, sites)  # chấm điểm từng trạm đang có và từng điểm đề xuất
    o = khoang_cach_tyt_cskcb(nc, d3["tram"], d3["cs"])  # 4.3c TYT – CSKCB (Spark)
    o["ma_xa"] = o.ma_tram.map(tp.set_index("ma_tram").ma_xa)  # mã xã chứa trạm (trạm gốc: trùng mã trạm)
    kpi_xa = g3[["ma_tram", "ten_day_du", "quan_huyen", "nhom", "dan", COT_TRONG, COT_DUONG]].rename(columns={"ma_tram": "ma_xa"})  # KPI của xã
    o = (o.merge(kpi_xa, on="ma_xa", how="left")  # + thông tin và KPI của xã chứa trạm
         .merge(g5[["ma_tram", "dan_phuc_vu", "dan60_phuc_vu"]], on="ma_tram", how="left"))  # + dân vùng phục vụ
    nq_xa = doi_chieu_nq1251(nc, d2)  # danh sách xã gộp: code vs file tham chiếu
    o = doi_soat_quy_tac(nc, danh_dau_ung_vien(o, nq_xa))  # đánh dấu ứng viên, so 5 quy tắc với NQ 1251
    xuat_tyt_cskcb(nc, o)  # các bảng TYT – CSKCB vào hàng chờ
    phuong_an_gop(nc, g, tp, o, d3["do_thi"], mang_nq)  # 4.3d ứng viên nên gộp, độ phủ sau khi gộp, so với NQ 1251
    return dict(g=g, sites=sites)  # trả cho 4.4 dự báo và Bước 5
