# -*- coding: utf-8 -*-
"""BƯỚC 4 · TỔNG HỢP (Aggregate) – khung 5 bước của pipeline Spark (nội dung nghiệp vụ: Bước 06 + 07 + 08 của luồng dữ liệu).

4.1 KPI theo khoá phân tích (MÔ TẢ): groupBy theo năm, xã, nhóm địa bàn, quận và toàn 56 xã (phép biến đổi RỘNG – có
    shuffle): % dân trong 2/3/5 km (chim bay và đường đi), % tới trạm trong 15 phút, % cần trên 20 phút (A18), khoảng cách
    trung vị p50 và đuôi p95 có trọng số dân (hàm cửa sổ cộng dồn – một lần quét cho cả p50 và p95), dân > 5 km, dân 60+,
    chênh lệch phường – xã miền núi, khoảng cách tới CSKCB. KPI theo nhóm viết thêm bằng Spark SQL để đối soát.
4.2 CHẨN ĐOÁN: vùng lõm = cụm ô cách trạm > 5 km, 3–5 km hoặc cần > 20 phút, kèm nguyên nhân địa hình / phân tán (A8).
4.3 KHUYẾN NGHỊ (b4_khuyen_nghi.py): kịch bản gộp trạm NQ 1251, cần thêm bao nhiêu điểm và ở đâu (tham lam, A10, A21), chấm điểm
    từng trạm, TYT cạnh CSKCB (A15, A16).
4.4 DỰ BÁO (b4_du_bao.py): dân số 2030 theo 56 xã cũ (applyInPandas), tiếp cận 2030 giữ 56 trạm (A9).
4.5 ĐỐI SOÁT với bộ số đã chốt 19/11/2026 (tests/tham_chieu_19_11_2026/) trên chính các bảng đang chờ ghi – kết quả
    sai thì biết TRƯỚC khi ghi. (Các phép bảo toàn số dòng, tổng dân, Spark SQL vs DataFrame nằm ngay tại chỗ tính.)
Bước này KHÔNG ghi file CSV hay Gold: mọi bảng kết quả vào hàng chờ của NguCanh, Bước 5 ghi một lần.
Các số 2/3/5 km, 15 phút, 20 phút ở trên là giá trị mặc định: đổi trong tham_so.toml thì phép tính, tên cột và nhãn đổi theo (COT_…, CK…).

Đọc file này: hàm `chay` ở CUỐI file là mục lục. Các bảng KPI đặt tên G1…G6 (G1 theo năm, G2 xã x năm, G3 theo xã,
G4 theo nhóm/quận, G5 vùng phục vụ từng trạm, G6 tổng hợp toàn 56 xã).
"""
import numpy as np  # tính toán mảng
import pandas as pd  # bảng dữ liệu trên driver
from scipy import ndimage  # gom cụm ô liền kề (vùng lõm)

import b4_du_bao  # 4.4 dự báo 2030
import b4_khuyen_nghi  # 4.3 khuyến nghị
from common import (ROOT, BASE_YEAR, THRESH_KM, MAIN_KM, MAIN_M, WHITE_M, TIME_MIN, TIME_LOM_MIN,  # tham số
                    DOC_MAX_DO, CAO_MAX_M, VONG_MAX, THUA_O, THUA_CUM,  # (tiếp) ngưỡng chẩn đoán địa hình khó, dân cư phân tán (A8)
                    NHOM_PHUONG, NHOM_DONG_BANG, NHOM_MIEN_NUI, MK, WK, MLOM, CK, CW, CP, CLOM,  # (tiếp) 3 nhóm địa bàn, chữ số của ngưỡng
                    COT_MOC, COT_TRONG, COT_TRONG_60, COT_DUONG, COT_DUONG_W, COT_PHUT, COT_LOM, COT_DAN_LOM, COT_XA, COT_XA_60,  # (tiếp) tên cột
                    COT_CSKCB, COT_CSKCB_DUONG, chu_so, khac_goc, khong_trung, wquantile)  # (tiếp) đi theo ngưỡng trong tham_so.toml

S = "b4_tong_hop"  # tên bước ghi trong sổ run_manifest
B = BASE_YEAR  # năm hiện trạng (2024)
THAM_CHIEU = ROOT / "tests" / "tham_chieu_19_11_2026"  # bộ kết quả đã chốt của pipeline cũ
P50_P95 = dict(kc_trung_vi_m=0.5, kc_p95_m=0.95)  # hai mức phân vị hay dùng: trung vị và p95 của khoảng cách chim bay
COT_NHOM = khong_trung(["dan", "dan_60", *COT_MOC, COT_TRONG_60, COT_XA, COT_XA_60, "kc_trung_vi_m", COT_DUONG, COT_DUONG_W,  # cột bảng nhóm
                        COT_PHUT, "so_xa", "kc_p95_m", COT_LOM, COT_DAN_LOM, "kc_cskcb_trung_vi_m", COT_CSKCB])  # (tiếp)

COT_VUNG = ["loai_vung", "ma_vung", "so_o", "dan", "dan_60", "dan_tb_moi_o", "kc_tb_toi_tram_m", "kc_mang_duong_tb_m",  # cột bảng vùng lõm
            "he_so_vong_trung_vi", "do_cao_tb_m", "do_doc_tb_deg", "xa", "tram_gan_nhat", "nguyen_nhan", "lon", "lat", COT_DAN_LOM]  # (tiếp)


# ======================= CÔNG CỤ TÍNH KPI (dùng lại cho mọi bảng) =======================
def ty_le(nc, dk, w="pop"):  # biểu thức Spark: % trọng số (dân) thoả điều kiện dk
    F = nc.F  # hàm cột Spark
    return F.sum(F.when(dk, F.col(w)).otherwise(0.0)) / F.sum(w) * 100  # tổng dân thoả / tổng dân x 100


def kpi_co_ban(nc, df, by):  # các KPI theo khoảng cách chim bay, gom theo danh sách cột `by`
    F = nc.F  # hàm cột Spark
    kc = F.col("dist_m")  # cột khoảng cách chim bay (mét)
    return df.groupBy(*by).agg(  # gom nhóm (shuffle) rồi tính
        F.sum("pop").alias("dan"), F.sum("pop60").alias("dan_60"),  # tổng dân, dân 60+
        *[ty_le(nc, kc <= km * 1000).alias(cot) for km, cot in zip(THRESH_KM, COT_MOC)],  # % dân trong từng mốc (mặc định 2, 3, 5 km)
        ty_le(nc, kc <= MAIN_M, "pop60").alias(COT_TRONG_60),  # % dân 60+ trong ngưỡng chính
        F.sum(F.when(kc > WHITE_M, F.col("pop")).otherwise(0.0)).alias(COT_XA),  # dân ở vùng trắng (mặc định cách trạm > 5 km)
        F.sum(F.when(kc > WHITE_M, F.col("pop60")).otherwise(0.0)).alias(COT_XA_60))  # dân 60+ ở vùng trắng


def kpi_duong(nc, df, by):  # các KPI theo mạng đường (năm 2024)
    F = nc.F  # hàm cột Spark
    cot = {  # tên cột (đi theo ngưỡng) -> công thức; hai ngưỡng bằng nhau thì tự còn một cột
        COT_DUONG: ty_le(nc, F.col("net_dist_m") <= MAIN_M),  # % trong ngưỡng chính theo đường
        COT_DUONG_W: ty_le(nc, F.col("net_dist_m") <= WHITE_M),  # % trong ngưỡng vùng trắng theo đường
        COT_PHUT: ty_le(nc, F.col("net_time_min") <= TIME_MIN),  # % tới trạm trong thời gian đạt (mặc định 15 phút)
        COT_LOM: ty_le(nc, F.col("net_time_min") > TIME_LOM_MIN),  # % cần lâu hơn ngưỡng vùng lõm (mặc định 20 phút, A18)
        COT_DAN_LOM: F.sum(F.when(F.col("net_time_min") > TIME_LOM_MIN, F.col("pop")).otherwise(0.0)),  # dân ở vùng lõm
        COT_CSKCB: ty_le(nc, F.col("kc_cskcb_m") <= MAIN_M),  # % trong ngưỡng chính tới CSKCB (chim bay)
        COT_CSKCB_DUONG: ty_le(nc, F.col("kc_cskcb_duong_m") <= MAIN_M),  # % trong ngưỡng chính tới CSKCB (đường)
    }  # hết các cột
    return df.groupBy(*by).agg(*[cong_thuc.alias(ten) for ten, cong_thuc in cot.items()])  # gom nhóm, tính mọi cột một lần


def phan_vi(nc, df, by, v, **muc):  # phân vị có trọng số dân của cột v, MỘT lần quét cửa sổ, ví dụ muc = P50_P95
    F, W = nc.F, nc.Window  # hàm cột, cửa sổ
    d = df.filter((F.col("pop") > 0) & F.col(v).isNotNull())  # chỉ ô có dân và có giá trị
    p = W.partitionBy(*by) if by else W.partitionBy(F.lit(1))  # cửa sổ theo nhóm (hoặc toàn bảng)
    d = (d.withColumn("_cw", F.sum("pop").over(p.orderBy(v, "cell_id").rowsBetween(W.unboundedPreceding, 0)))  # dân cộng dồn theo giá trị tăng
         .withColumn("_tot", F.sum("pop").over(p)))  # tổng dân của nhóm
    return d.groupBy(*by).agg(*[F.min(F.when(F.col("_cw") >= q * F.col("_tot"), F.col(v))).alias(ten)  # phân vị q = giá trị nhỏ nhất
                                for ten, q in muc.items()])  # (tiếp) mà dân luỹ kế >= q x tổng (giống common.wquantile); mỗi mức q một cột


def ve_pd(df, sx):  # chuyển kết quả Spark (nhỏ) về pandas, có sắp xếp
    return df.orderBy(*sx).toPandas()  # sắp rồi gom về driver


# ======================= 4.1 CÁC BẢNG KPI (Bước 06 của luồng dữ liệu) =======================
def kpi_theo_nam(nc, fy, n_tram):  # G1: toàn 56 xã theo từng năm 2015–2024 (giữ nguyên các trạm hiện nay – A14)
    F = nc.F  # hàm cột Spark
    g1 = (kpi_co_ban(nc, fy, ["year"]).join(phan_vi(nc, fy, ["year"], "dist_m", **P50_P95), "year")  # KPI + trung vị + p95
          .withColumn("so_tram", F.lit(n_tram)).withColumn("dan_binh_quan_moi_tram", F.col("dan") / n_tram))  # + số trạm, dân / trạm
    return ve_pd(g1, ["year"])[["year", "dan", "dan_60", *COT_MOC, COT_TRONG_60, COT_XA, COT_XA_60,  # về pandas, giữ thứ tự cột cũ
                                "kc_trung_vi_m", "so_tram", "dan_binh_quan_moi_tram", "kc_p95_m"]]  # (tiếp) cột mới ở cuối


def kpi_xa_nam(nc, fy, xa):  # G2: xã x năm -> bảng Gold chính fact_health_access_yearly
    F = nc.F  # hàm cột Spark
    khoa = ["ma_tram", "year"]  # khoá: xã x năm
    g2s = (kpi_co_ban(nc, fy, khoa).join(phan_vi(nc, fy, khoa, "dist_m", **P50_P95), khoa)  # KPI + p50 + p95
           .join(F.broadcast(xa.select("ma_tram", "ten_day_du", "quan_huyen", "nhom", "ma_quan")), "ma_tram"))  # + thông tin xã
    nc.gold(g2s.repartition("year"), "gold/fact_health_access_yearly", "year")  # vào hàng chờ Gold, chia thư mục theo năm
    return ve_pd(g2s, khoa)[["ma_tram", "year", "dan", "dan_60", *COT_MOC, COT_TRONG_60, COT_XA, COT_XA_60,  # về pandas
                             "kc_trung_vi_m", "ten_day_du", "quan_huyen", "nhom", "kc_p95_m"]]  # (tiếp)


def kpi_theo_xa(nc, a, xa):  # G3: theo xã, năm 2024, đủ chỉ số đường đi và CSKCB
    F = nc.F  # hàm cột Spark
    k = ["ma_tram"]  # khoá: xã
    g3 = (kpi_co_ban(nc, a, k).join(phan_vi(nc, a, k, "dist_m", **P50_P95), "ma_tram")  # chim bay: KPI + p50 + p95
          .join(kpi_duong(nc, a, k), "ma_tram")  # đường đi, thời gian, CSKCB
          .join(phan_vi(nc, a, k, "net_dist_m", kc_mang_duong_trung_vi_m=0.5), "ma_tram", "left")  # trung vị đường đi
          .join(phan_vi(nc, a.filter("dist_m > 500"), k, "detour", he_so_vong_trung_vi=0.5), "ma_tram", "left")  # hệ số vòng (ô > 500 m)
          .join(phan_vi(nc, a, k, "kc_cskcb_m", kc_cskcb_trung_vi_m=0.5, kc_cskcb_p95_m=0.95), "ma_tram")  # trung vị, p95 tới CSKCB
          .join(F.broadcast(xa), "ma_tram"))  # thông tin xã
    return ve_pd(g3, k)[khong_trung([  # về pandas, giữ thứ tự cột
        "ma_tram", "dan", "dan_60", *COT_MOC, COT_TRONG_60, COT_XA, COT_XA_60, "kc_trung_vi_m",  # cột cũ: dân, % theo chim bay
        COT_DUONG, COT_DUONG_W, COT_PHUT, "kc_mang_duong_trung_vi_m", "he_so_vong_trung_vi", "doc_tb_theo_dan", "cao_tb_theo_dan",  # đường đi, địa hình
        "ten_day_du", "quan_huyen", "loai_dv", "mien_nui_dia_hinh", "nhom",  # thông tin xã
        "kc_p95_m", COT_LOM, COT_DAN_LOM, "kc_cskcb_trung_vi_m", "kc_cskcb_p95_m", COT_CSKCB, COT_CSKCB_DUONG])]  # cột mới


def kpi_theo_nhom(nc, a, by):  # G4: KPI theo một cột phân nhóm (nhóm địa bàn hoặc quận/huyện)
    F = nc.F  # hàm cột Spark
    g = (kpi_co_ban(nc, a, [by]).join(phan_vi(nc, a, [by], "dist_m", **P50_P95), by)  # chim bay (p50, p95)
         .join(kpi_duong(nc, a, [by]), by)  # đường đi
         .join(phan_vi(nc, a, [by], "kc_cskcb_m", kc_cskcb_trung_vi_m=0.5), by)  # trung vị tới CSKCB
         .join(a.groupBy(by).agg(F.countDistinct("ma_tram").alias("so_xa")), by))  # số xã trong nhóm
    return ve_pd(g, [by])[[by] + COT_NHOM]  # về pandas, giữ thứ tự cột


def kpi_sql(nc, a, g4):  # G4c: cùng KPI theo nhóm, viết bằng Spark SQL trên bảng tạm, đối soát với DataFrame API
    a.createOrReplaceTempView("o_luoi_tiep_can")  # đăng ký bảng tạm tên o_luoi_tiep_can
    sql = f"""
        SELECT nhom,
               SUM(pop)                                                                  AS dan,
               SUM(CASE WHEN dist_m       <= {MAIN_M} THEN pop ELSE 0 END) / SUM(pop) * 100   AS {COT_TRONG},
               SUM(CASE WHEN net_dist_m   <= {MAIN_M} THEN pop ELSE 0 END) / SUM(pop) * 100   AS {COT_DUONG},
               SUM(CASE WHEN net_time_min <= {TIME_MIN} THEN pop ELSE 0 END) / SUM(pop) * 100 AS {COT_PHUT},
               COUNT(DISTINCT ma_tram)                                                   AS so_xa
        FROM o_luoi_tiep_can
        GROUP BY nhom"""  # câu SQL tính KPI theo nhóm
    g4s = nc.spark.sql(sql)  # chạy SQL (đi qua cùng bộ tối ưu Catalyst như DataFrame API)
    nc.ke_hoach(g4s, f"plan_kpi_sql_{B}.txt", f"KPI theo nhom nam {B} viet bang Spark SQL")  # ghi kế hoạch thực thi
    g4s = ve_pd(g4s, ["nhom"])  # về pandas
    ks = g4.merge(g4s, on="nhom", suffixes=("_df", "_sql"))  # ghép hai cách viết
    cot = (COT_TRONG, COT_DUONG, COT_PHUT)  # các cột đem so
    lech = max(float((ks[f"{c}_df"] - ks[f"{c}_sql"]).abs().max()) for c in cot)  # lệch lớn nhất
    nc.kiem("KPI theo nhom: Spark SQL vs DataFrame API, lech lon nhat (diem %)", lech, 0.0,  # đối soát
            lech <= 1e-9 and (ks.so_xa_df == ks.so_xa_sql).all(), f"ke hoach: logs/plan_kpi_sql_{B}.txt")  # (tiếp)
    return g4s  # bảng KPI viết bằng SQL


def kpi_vung_phuc_vu(nc, tram, a):  # G5: vùng phục vụ từng trạm (ô thuộc trạm gần nhất theo đường chim bay)
    F = nc.F  # hàm cột Spark
    phuc_vu = a.groupBy(F.col("tram_gan_nhat").alias("ma_tram")).agg(  # gom ô theo trạm gần nhất
        F.sum("pop").alias("dan_phuc_vu"), F.sum("pop60").alias("dan60_phuc_vu"),  # tổng dân, dân 60+ phục vụ
        F.avg("dist_m").alias("kc_tb_m"), F.count("*").alias("so_o_luoi"))  # khoảng cách TB, số ô
    g5 = (tram.select("ma_tram", "ten_tram", "quan_huyen", "loai_dv")  # danh sách trạm
          .join(phuc_vu, "ma_tram", "left").fillna(0, ["dan_phuc_vu", "dan60_phuc_vu", "so_o_luoi"]))  # trạm không có ô nào -> 0
    return ve_pd(g5, ["ma_tram"])  # về pandas


def chenh_phuong_nui(nh, cot):  # chênh lệch giữa phường và xã miền núi (rỗng nếu không có nhóm xã miền núi)
    return nh.loc[NHOM_PHUONG, cot] - nh.loc[NHOM_MIEN_NUI, cot] if NHOM_MIEN_NUI in nh.index else float("nan")  # điểm %


def kpi_tong_hop(nc, a, g4, n_tram):  # G6: bảng KPI tổng hợp toàn 56 xã năm 2024 (kpi_tong_hop_spark.csv)
    tong = (kpi_co_ban(nc, a, []).crossJoin(phan_vi(nc, a, [], "dist_m", **P50_P95)).crossJoin(kpi_duong(nc, a, []))  # chim bay + đường
            .crossJoin(phan_vi(nc, a.filter("dist_m > 500"), [], "detour", he_so_vong_trung_vi=0.5))  # hệ số vòng
            .crossJoin(phan_vi(nc, a, [], "net_time_min", thoi_gian_trung_vi_phut=0.5))  # thời gian trung vị
            .crossJoin(phan_vi(nc, a, [], "net_dist_m", kc_mang_duong_p95_m=0.95))  # p95 đường đi
            .crossJoin(phan_vi(nc, a, [], "kc_cskcb_m", kc_cskcb_trung_vi_m=0.5, kc_cskcb_p95_m=0.95)))  # CSKCB
    nc.ke_hoach(tong, f"plan_kpi_{B}.txt", f"truy van KPI chinh toan 56 xa nam {B}")  # ghi kế hoạch thực thi
    t = tong.toPandas().iloc[0]  # một dòng kết quả
    nh = g4.set_index("nhom")  # KPI theo nhóm, tra theo tên nhóm
    dong = [  # mỗi dòng: (chỉ số, giá trị, đơn vị, loại, ghi chú)
        (f"Tổng dân 56 xã/phường năm {B} (WorldPop, ước tính)", round(t.dan), "người", "nền", "A2"),  # tổng dân
        (f"Tổng dân 60+ năm {B}", round(t.dan_60), "người", "nền", "A3"),  # dân 60+
        ("Số trạm y tế", n_tram, "trạm", "nền", "toạ độ nhập tay (A13)"),  # số trạm
        (f"Tỷ lệ dân trong {CK} đường chim bay tới trạm gần nhất", round(t[COT_TRONG], 2), "%", "KPI chính",  # KPI chính
         f"ngưỡng {CK} là giả định A1"),  # (tiếp)
        (f"Tỷ lệ dân trong {CK} theo mạng đường", round(t[COT_DUONG], 2), "%", "KPI chính (đường đi)", "A6"),  # đường
        (f"Tỷ lệ dân tới trạm trong {CP} xe máy", round(t[COT_PHUT], 2), "%", "KPI chính (thời gian)", "A6"),  # thời gian
        ("Hệ số vòng đường trung vị (mạng đường / chim bay, ô cách trạm > 500 m)", round(t.he_so_vong_trung_vi, 3), "lần",  # hệ số vòng
         "thuận tiện đường đi", "A6"),  # (tiếp)
        ("Thời gian trung vị tới trạm (xe máy)", round(t.thoi_gian_trung_vi_phut, 1), "phút", "thuận tiện đường đi", "A6"),  # thời gian
        *[(f"Tỷ lệ dân trong {chu_so(km)} km", round(t[cot], 2), "%", "độ nhạy", "A1")  # các mốc so sánh khác ngưỡng chính
          for km, cot in zip(THRESH_KM, COT_MOC) if km != MAIN_KM],  # (tiếp) mặc định 2 km và 5 km
        ("Dân bình quân mỗi trạm", round(t.dan / n_tram), "người/trạm", "KPI phụ", ""),  # dân bình quân mỗi trạm
        ("Khoảng cách trung vị (theo dân) tới trạm gần nhất", round(t.kc_trung_vi_m), "m", "KPI phụ", ""),  # p50
        (f"Dân cách trạm gần nhất trên {CW} (vùng trắng)", round(t[COT_XA]), "người", "KPI phụ", ""),  # vùng trắng
        (f"Dân 60+ cách trạm trên {CW}", round(t[COT_XA_60]), "người", "KPI phụ", ""),  # 60+ vùng trắng
        (f"Tỷ lệ dân 60+ trong {CK}", round(t[COT_TRONG_60], 2), "%", "KPI phụ", "A3"),  # 60+ trong ngưỡng chính
    ]  # hết phần đầu
    for g_ in (NHOM_PHUONG, NHOM_DONG_BANG, NHOM_MIEN_NUI):  # từng nhóm địa bàn
        if g_ in nh.index:  # nhóm có mặt
            dong.append((f"Tỷ lệ dân trong {CK} – {g_}", round(nh.loc[g_, COT_TRONG], 2), "%", "KPI phụ",  # % trong ngưỡng chính của nhóm
                         f"{int(nh.loc[g_, 'so_xa'])} đơn vị; A7"))  # (tiếp)
    dong += [  # phần sau
        (f"Chênh lệch phường – xã miền núi ({CK}, chim bay)", round(chenh_phuong_nui(nh, COT_TRONG), 2),  # chênh lệch
         "điểm %", "KPI phụ", "A7"),  # (tiếp)
        (f"Chênh lệch phường – xã miền núi ({CK}, mạng đường)", round(chenh_phuong_nui(nh, COT_DUONG), 2),  # chênh
         "điểm %", "KPI phụ", "A6, A7"),  # (tiếp)
        ("Khoảng cách p95 (theo dân) tới trạm gần nhất", round(t.kc_p95_m), "m", "KPI phụ (mới)",  # p95 chim bay
         "đuôi phân bố: 5% dân ở xa hơn mức này"),  # (tiếp)
        ("Khoảng cách p95 (theo dân) tới trạm theo mạng đường", round(t.kc_mang_duong_p95_m), "m", "KPI phụ (mới)", "A6"),  # p95 đường
        (f"Tỷ lệ dân cần trên {CLOM} xe máy tới trạm (vùng lõm)", round(t[COT_LOM], 2), "%", "KPI phụ (mới)", "A6, A18"),  # %
        (f"Dân cần trên {CLOM} xe máy tới trạm", round(t[COT_DAN_LOM]), "người", "KPI phụ (mới)", "A6, A18"),  # dân > 20 phút
        ("Khoảng cách trung vị (theo dân) tới CSKCB gần nhất", round(t.kc_cskcb_trung_vi_m), "m", "KPI phụ (mới)",  # trung vị CSKCB
         "30 CSKCB, sàn dưới (A17)"),  # (tiếp)
        ("Khoảng cách p95 (theo dân) tới CSKCB gần nhất", round(t.kc_cskcb_p95_m), "m", "KPI phụ (mới)", "A17"),  # p95 CSKCB
        (f"Tỷ lệ dân trong {CK} tới CSKCB gần nhất (chim bay)", round(t[COT_CSKCB], 2), "%", "KPI phụ (mới)", "A17"),  # %
        (f"Tỷ lệ dân trong {CK} tới CSKCB gần nhất (mạng đường)", round(t[COT_CSKCB_DUONG], 2), "%", "KPI phụ (mới)",  # %
         "A6, A17"),  # (tiếp)
    ]  # hết danh sách
    kq = pd.DataFrame(dong, columns=["chi_so", "gia_tri", "don_vi", "loai", "ghi_chu"])  # bảng KPI tổng hợp
    kq["gia_tri"] = kq.gia_tri.astype(float)  # ép kiểu số thực cho cột giá trị
    for r in kq.itertuples():  # in từng KPI
        nc.log.info("4. KPI | %s = %s %s", r.chi_so, r.gia_tri, r.don_vi)  # dòng log
    return kq  # bảng KPI tổng hợp


def xuat_kpi(nc, a, kq, g1, g2, g3, g4, g4s, g4q, g5):  # gửi các bảng KPI vào hàng chờ CSV và Gold (Bước 5 ghi)
    rd3 = {c: 3 for c in g1.columns if c.endswith("_pct")}  # làm tròn 3 chữ số cho cột %
    nc.xuat("kpi_tong_hop_spark.csv", kq, S, note=f"KPI chinh + phu nam {B} (Spark)")  # tổng hợp
    nc.xuat("kpi_theo_nam_spark.csv", g1.round(rd3).round({"kc_trung_vi_m": 1, "kc_p95_m": 1}), S,  # theo năm
            note=f"{g1.so_tram.iloc[0]} tram giu nguyen qua cac nam (A14)")  # (tiếp)
    nc.xuat("kpi_theo_xa_nam_spark.csv", g2.round(3), S, note="xa x nam = gold/fact_health_access_yearly (A14)")  # xã x năm
    nc.xuat("kpi_theo_xa_spark.csv", g3.round(3), S, note=f"theo xa nam {B}, kem mang duong va CSKCB")  # theo xã
    nc.xuat("kpi_theo_nhom_spark.csv", g4.round(3), S, note="phuong / xa dong bang / xa mien nui (A7)")  # theo nhóm
    nc.xuat("kpi_theo_nhom_spark_sql.csv", g4s.round(3), S,  # theo nhóm bằng SQL
            note="KPI theo nhom viet bang Spark SQL - doi soat voi kpi_theo_nhom_spark.csv")  # (tiếp)
    nc.xuat("kpi_theo_quan_spark.csv", g4q.round(3), S, note="7 quan/huyen truoc 2025")  # theo quận
    nc.xuat("tram_vung_phuc_vu_spark.csv", g5.round(1), S, note="dan phuc vu boi tram gan nhat (chim bay)")  # vùng phục vụ
    gold_nho = (("kpi_tong_hop", kq), ("kpi_theo_nam", g1), ("kpi_theo_xa", g3), ("kpi_theo_nhom", g4),  # các bảng Gold nhỏ
                ("kpi_theo_quan", g4q), ("tram_vung_phuc_vu", g5))  # (tiếp)
    for ten, pdf in gold_nho:  # từng bảng
        nc.gold_nho(pdf, f"gold/{ten}")  # vào hàng chờ Gold
    nc.gold(a.select("cell_id", "ma_tram", "ma_quan", "pop", "pop60", "dist_m", "tram_gan_nhat", "net_dist_m", "net_time_min",  # ma trận
                     "net_station", "kc_cskcb_m", "cskcb_gan_nhat", "kc_cskcb_duong_m", "tg_cskcb_phut"),  # (tiếp) khoảng cách ô -> cơ sở
            f"gold/fact_khoang_cach_o_{B}", "ma_quan")  # (tiếp) chia thư mục theo quận


# ======================= 4.2 CHẨN ĐOÁN: VÙNG LÕM TIẾP CẬN (A8, A18) – Bước 07a =======================
def gan_ma_cum(g):  # gom các ô liền kề (nới 2 ô = 200 m) thành cụm; thêm cột zone = mã cụm
    M = np.zeros((int(g.row.max()) + 3, int(g.col.max()) + 3), bool)  # lưới logic: True = ô thuộc loại vùng đang xét
    M[g.row + 1, g.col + 1] = True  # đánh dấu (lệch 1 ô để có viền)
    nhan_o, _ = ndimage.label(ndimage.binary_dilation(M, iterations=2), structure=np.ones((3, 3)))  # nới 2 ô rồi gom vùng liền kề
    return g.assign(zone=nhan_o[g.row + 1, g.col + 1])  # mã cụm của từng ô


def mo_ta_cum(d, nhan, ma_vung):  # một dòng mô tả cụm: dân, khoảng cách, địa hình và nguyên nhân (A8)
    w = d["pop"] + 1e-9  # trọng số dân
    hv = wquantile(d.detour, d["pop"], 0.5)  # hệ số vòng trung vị
    mat_do = d["pop"].sum() / len(d)  # dân trung bình mỗi ô
    doc_tb = np.average(d.slope_deg.fillna(0), weights=w)  # độ dốc trung bình theo dân
    cao_tb = np.average(d.elev_m.fillna(0), weights=w)  # độ cao trung bình theo dân
    dia_hinh = (doc_tb > DOC_MAX_DO) or (cao_tb > CAO_MAX_M) or (hv == hv and hv > VONG_MAX)  # quy tắc địa hình (A8); hv == hv: không rỗng
    phan_tan = mat_do < THUA_O or d["pop"].sum() < THUA_CUM  # quy tắc dân cư phân tán (A8)
    nn = " + ".join([c for c, f in (("Địa hình", dia_hinh), ("Dân cư phân tán", phan_tan)) if f]) or "Khác (xem tay)"  # nguyên nhân
    ok = np.isfinite(d.net_dist_m)  # ô có khoảng cách đường đi
    return dict(loai_vung=nhan, ma_vung=ma_vung, so_o=len(d), dan=round(d["pop"].sum()), dan_60=round(d.pop60.sum()),  # dòng cụm
                dan_tb_moi_o=round(mat_do, 1), kc_tb_toi_tram_m=round(np.average(d.dist_m, weights=w)),  # (tiếp)
                kc_mang_duong_tb_m=round(np.average(d.net_dist_m[ok], weights=w[ok])) if ok.any() else np.nan,  # (tiếp)
                he_so_vong_trung_vi=round(hv, 2) if hv == hv else np.nan,  # (tiếp)
                do_cao_tb_m=round(cao_tb), do_doc_tb_deg=round(doc_tb, 1),  # (tiếp)
                xa=", ".join(sorted(d.ten_day_du.unique())), tram_gan_nhat=", ".join(sorted(d.tram_gan_nhat.unique())),  # (tiếp)
                nguyen_nhan=nn, lon=d.lon.mean(), lat=d.lat.mean(),  # (tiếp)
                **{COT_DAN_LOM: round(d.loc[d.net_time_min > TIME_LOM_MIN, "pop"].sum())})  # (tiếp) cột mới, tên đi theo ngưỡng


def vung_lom(nc, a):  # vùng trắng (> 5 km), vùng xám (3–5 km), vùng lõm (> 20 phút) theo ngưỡng đang dùng -> white_zones.csv, Gold
    F = nc.F  # hàm cột Spark
    xa_pd = a.filter((F.col("dist_m") > MAIN_M) | (F.col("net_time_min") > TIME_LOM_MIN)).select(  # chỉ ô ngoài ngưỡng chính hoặc ngoài ngưỡng thời gian
        "row", "col", "pop", "pop60", "dist_m", "net_dist_m", "net_time_min", "detour", "slope_deg", "elev_m",  # (tiếp) cột cần
        "ten_day_du", "tram_gan_nhat", "lon", "lat").toPandas()  # (tiếp) -> pandas (rất ít ô)
    loai_vung = ((f"trang_>{WK}km", "trang", xa_pd.dist_m > WHITE_M),  # vùng trắng
                 (f"xam_{MK}-{WK}km", f"xam_{MK}", (xa_pd.dist_m > MAIN_M) & (xa_pd.dist_m <= WHITE_M)),  # vùng xám
                 (f"lom_>{MLOM}phut", f"lom{MLOM}", xa_pd.net_time_min > TIME_LOM_MIN))  # vùng lõm theo thời gian
    vung = []  # danh sách cụm
    for nhan, ma, dk in loai_vung:  # từng loại vùng
        if not dk.any():  # loại này không có ô nào
            continue  # bỏ qua
        for z, d in gan_ma_cum(xa_pd[dk]).groupby("zone"):  # từng cụm của loại này
            vung.append(mo_ta_cum(d, nhan, f"{ma}{z:03d}"))  # dòng mô tả cụm
    vz = pd.DataFrame(vung, columns=COT_VUNG).sort_values(["loai_vung", "dan"], ascending=[False, False])  # sắp như bản cũ
    nc.xuat("white_zones.csv", vz, S, note=f"vung trang > {WK} km, vung xam {MK}-{WK} km, vung lom > {MLOM} phut (A8, A18)")  # vào hàng chờ
    nc.gold_nho(vz, "gold/vung_lom_tiep_can")  # vào hàng chờ Gold (ngưỡng quá lớn thì bảng rỗng)
    for lv, d in vz.groupby("loai_vung"):  # in tóm tắt
        nc.log.info("4. %s: %d cum, %d nguoi; theo nguyen nhan %s", lv, len(d), d.dan.sum(),  # dòng log
                    d.groupby("nguyen_nhan").dan.sum().to_dict())  # (tiếp)


# ======================= 4.5 ĐỐI SOÁT VỚI BỘ SỐ ĐÃ CHỐT 19/11/2026 =======================
def doc_bang(nc, thu_muc, ten):  # đọc một bảng; thu_muc = None nghĩa là bảng mới đang chờ ghi (đọc như đọc file CSV)
    return nc.doc_cho(ten) if thu_muc is None else pd.read_csv(thu_muc / ten, encoding="utf-8-sig")  # bảng mới / bảng đã chốt


def doi_soat_tham_chieu(nc):  # so các con số chính với bộ số đã chốt 19/11/2026 của pipeline cũ
    if not THAM_CHIEU.exists():  # không có bộ tham chiếu
        nc.log.warning("CAN XEM: khong co %s -> bo qua doi soat voi bo so cu", THAM_CHIEU)  # cảnh báo
        return  # dừng hàm
    if khac_goc():  # người dùng đã đổi ngưỡng hoặc file trạm: số mới khác bộ chốt là đương nhiên, không phải lỗi
        nc.bo_qua("So voi 19/11/2026 – bo so da chot (34 phep)", "; ".join(khac_goc()))  # ghi lý do rồi bỏ qua
        return  # dừng hàm; các phép kiểm tra nội bộ vẫn phải ĐẠT
    moi_k = doc_bang(nc, None, "kpi_tong_hop_spark.csv").set_index("chi_so").gia_tri  # KPI tổng hợp mới
    cu_k = doc_bang(nc, THAM_CHIEU, "kpi_tong_hop_spark.csv").set_index("chi_so").gia_tri  # KPI tổng hợp cũ
    for ten, v_cu in cu_k.items():  # từng chỉ số cũ
        v_moi = moi_k.get(ten, np.nan)  # chỉ số tương ứng mới
        nguong = 1.0 if abs(v_cu) >= 100 else 0.011  # người/mét: lệch <= 1; tỷ lệ %: lệch <= 0,011
        nc.kiem(f"So voi 19/11/2026 – {ten}", v_moi, v_cu, bool(abs(v_moi - v_cu) <= nguong), f"nguong {nguong}")  # đối soát
    bang_chi_tiet = (("kpi_theo_nam_spark.csv", "ty_le_trong_3km_pct", ["year"], 0.001),  # (bảng, cột, khoá, ngưỡng lệch)
                     ("kpi_theo_nam_spark.csv", "dan", ["year"], 1.0),  # (tiếp)
                     ("kpi_theo_xa_spark.csv", "ty_le_trong_3km_pct", ["ma_tram"], 0.001),  # (tiếp)
                     ("kpi_theo_xa_spark.csv", "ty_le_trong_3km_mang_duong_pct", ["ma_tram"], 0.001),  # (tiếp)
                     ("tram_vung_phuc_vu_spark.csv", "dan_phuc_vu", ["ma_tram"], 0.15),  # (tiếp) làm tròn 1 chữ số
                     ("greedy_before_after.csv", "ty_le_3km", ["K"], 0.011),  # (tiếp)
                     ("greedy_before_after.csv", "ty_le_3km_mang_duong", ["K"], 0.011),  # (tiếp)
                     ("access_2030_change.csv", "ty_le_3km_2030", ["ma_tram"], 0.011),  # (tiếp)
                     ("tyt_cskcb.csv", "cskcb_2km", ["ma_tram"], 0.0),  # (tiếp)
                     ("tyt_cskcb.csv", "kc_cskcb_gan_nhat_m", ["ma_tram"], 1.0))  # (tiếp)
    for ten, cot, khoa, nguong in bang_chi_tiet:  # từng bảng chi tiết đem so
        m = doc_bang(nc, None, ten).merge(doc_bang(nc, THAM_CHIEU, ten), on=khoa, suffixes=("_moi", "_cu"))  # ghép mới và cũ theo khoá
        lech = float((m[f"{cot}_moi"] - m[f"{cot}_cu"]).abs().max())  # lệch lớn nhất
        nc.kiem(f"So voi 19/11/2026 – {ten}: {cot}, lech lon nhat", round(lech, 4), 0.0, bool(lech <= nguong),  # đối soát
                f"{len(m)} dong; nguong {nguong}")  # (tiếp)
    m = doc_bang(nc, None, "forecast_commune_2030.csv").merge(  # dự báo mới
        doc_bang(nc, THAM_CHIEU, "forecast_commune_2030.csv"), on="ma_tram", suffixes=("_moi", "_cu"))  # (tiếp) ghép với dự báo cũ
    tuong_doi = float(((m.dan_2030_moi - m.dan_2030_cu).abs() / m.dan_2030_cu * 100).max())  # lệch tương đối lớn nhất (%)
    bd = nc.bien_do.get("Dân số", 0.0)  # biên độ khoảng 80% của dự báo dân số (%)
    nc.kiem("So voi 19/11/2026 – forecast_commune_2030.csv: dan_2030, lech tuong doi lon nhat (%)", round(tuong_doi, 3), 0.0,  # đối soát
            tuong_doi <= bd, f"nguong = bien do khoang 80% ({bd:.3f}%); ETS nhay voi sai so lam tron 1e-10 nen khong lap lai dung so cu")  # (tiếp)
    uv_m, uv_c = doc_bang(nc, None, "ung_vien_gop_tram.csv"), doc_bang(nc, THAM_CHIEU, "ung_vien_gop_tram.csv")  # ứng viên A15 mới / cũ
    nc.kiem("So voi 19/11/2026 – danh sach ung vien ra soat gop tram (A15)", len(uv_m), len(uv_c),  # đối soát
            set(uv_m.ma_tram) == set(uv_c.ma_tram))  # (tiếp) cùng danh sách xã
    vz_m, vz_c = doc_bang(nc, None, "white_zones.csv"), doc_bang(nc, THAM_CHIEU, "white_zones.csv")  # vùng trắng mới / cũ
    tr_m, tr_c = vz_m[vz_m.loai_vung.str.startswith("trang")], vz_c[vz_c.loai_vung.str.startswith("trang")]  # chỉ vùng trắng
    nc.kiem("So voi 19/11/2026 – so cum vung trang > 5 km", len(tr_m), len(tr_c), len(tr_m) == len(tr_c))  # đối soát
    dh_m = int(tr_m.nguyen_nhan.str.contains("Địa hình").sum())  # số cụm vùng trắng có nguyên nhân địa hình (mới)
    dh_c = int(tr_c.nguyen_nhan.str.contains("Địa hình").sum())  # (cũ)
    nc.kiem("So voi 19/11/2026 – cum vung trang mang ca dia hinh", dh_m, dh_c, dh_m == dh_c)  # đối soát
    nc.log.info("4. Doi soat voi bo so 19/11/2026: xong (xem doi_soat_spark.csv)")  # in


# ======================= MỤC LỤC CỦA BƯỚC 4 =======================
def chay(nc, d2, d3):  # chạy Bước 4; d2 = kết quả Bước 2 (bảng sạch, tham chiếu), d3 = kết quả Bước 3 (Silver)
    a, fy, tram, xa = d3["a"], d3["fy"], d3["tram"], d3["xa"]  # bảng Silver từ Bước 3
    n_tram = len(d3["tp"])  # số trạm
    g1 = kpi_theo_nam(nc, fy, n_tram)  # 4.1 G1: toàn 56 xã theo năm
    g2 = kpi_xa_nam(nc, fy, xa)  # G2: xã x năm (+ Gold fact_health_access_yearly)
    g3 = kpi_theo_xa(nc, a, xa)  # G3: theo xã năm 2024
    g4 = kpi_theo_nhom(nc, a, "nhom")  # G4: theo nhóm địa bàn
    g4q = kpi_theo_nhom(nc, a, "quan_huyen")  # G4b: theo quận/huyện
    g4s = kpi_sql(nc, a, g4)  # G4c: theo nhóm bằng Spark SQL (đối soát)
    g5 = kpi_vung_phuc_vu(nc, tram, a)  # G5: vùng phục vụ từng trạm
    kq = kpi_tong_hop(nc, a, g4, n_tram)  # G6: KPI tổng hợp toàn 56 xã
    xuat_kpi(nc, a, kq, g1, g2, g3, g4, g4s, g4q, g5)  # các bảng KPI vào hàng chờ
    vung_lom(nc, a)  # 4.2 chẩn đoán vùng lõm
    kn = b4_khuyen_nghi.chay(nc, d2, d3, g3, g5)  # 4.3 kịch bản NQ 1251, điểm đặt mới, chấm điểm trạm, TYT – CSKCB
    db = b4_du_bao.chay(nc, d3, kn["g"])  # 4.4 dự báo 2030 và tiếp cận 2030
    doi_soat_tham_chieu(nc)  # 4.5 so trên các bảng đang chờ ghi
    return dict(g=kn["g"], g3=g3, kq=kq, sites=kn["sites"], goc=db["goc"])  # trả cho Bước 5
