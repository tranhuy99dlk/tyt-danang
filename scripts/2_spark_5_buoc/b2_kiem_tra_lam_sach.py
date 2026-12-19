# -*- coding: utf-8 -*-
"""BƯỚC 2 · KIỂM TRA & LÀM SẠCH (Validate & Clean) – khung 5 bước của pipeline Spark.

1. KIỂM TRA từng dòng của các bảng thô (Bước 1 đã đọc) theo danh sách quy tắc:
     - giá trị Null: THIEU_KHOA, THIEU_TOA_DO, THIEU_GIA_TRI, THIEU_NUT_DUONG
     - đúng kiểu dữ liệu: SAI_KIEU_HOAC_SO_COT (dòng rơi vào cột _corrupt_record khi đọc), SAI_DINH_DANG_TOA_DO
     - miền giá trị: NGOAI_HOP_BAO / SAI_TOA_DO_NGOAI_HOP_BAO, QUAN_KHONG_HOP_LE, LOAI_DV_KHONG_HOP_LE, NAM_NGOAI_PHAM_VI,
       BIEN_KHONG_HOP_LE, GIA_TRI_KHONG_DUONG, GIA_TRI_AM_NODATA
     - trùng lặp và toàn vẹn tham chiếu: TRUNG_KHOA, TRUNG_TRAM, MA_XA_KHONG_CO_TRONG_DANH_MUC, CANH_TRO_TOI_NUT_KHONG_CO…
   Một dòng có thể mang nhiều mã lý do (nối bằng ";").
2. TÁCH dòng vi phạm vào MỘT trong hai vùng của tầng Silver:
     - silver/quarantine_records : LỖI DỮ LIỆU thật (loai = LOI_DU_LIEU) – lưu NGUYÊN VĂN dòng (cột ban_ghi, dạng JSON)
                                   để người phụ trách xem và sửa ở nguồn.
     - silver/excluded_records   : dòng NGOÀI PHẠM VI, KHÔNG phải lỗi (loai = NGOAI_PHAM_VI), ví dụ mã NoData của WorldPop,
                                   pixel ngoài 56 xã (#Truthmode). Chỉ lưu KHOÁ THAM CHIẾU (nguon, khoa, ly_do); ban_ghi để
                                   trống vì bản ghi gốc nằm nguyên ở Bronze (chỉ thêm, không sửa) và tra lại được theo khoá.
                                   Lý do (tối ưu 27/11/2026): trước đây vùng này chép lại hơn 3 triệu dòng dạng JSON, chiếm
                                   56 MB / 87 MB của tầng Silver và là phần chậm nhất của bước kiểm tra.
   Dòng không vi phạm quy tắc nào là dòng sạch, trả về cho Bước 3. KHÔNG xoá điểm bất thường (ví dụ ô rất đông dân):
   quy tắc chỉ loại dòng sai kiểu, thiếu khoá, ngoài miền giá trị đã định nghĩa – không loại theo cảm tính.
3. Quy tắc TỔNG DÂN ±3% của thiết kế: so tổng dân WorldPop với số liệu chính thức NQ 1251. Vì WorldPop là ước tính
   mô hình, lệch này KHÔNG phải lỗi dữ liệu -> chỉ CẢNH BÁO ("CẦN XEM") trong qa_official_population.csv, không đưa
   vào quarantine (người dùng chốt 26/11/2026).

Đọc file này: hàm `chay` ở CUỐI file là mục lục (2.1 → 2.12). Mỗi nguồn có một hàm `kiem_...` chứa danh sách quy tắc
của nguồn đó; mọi hàm đều gọi chung `tach` để gắn mã lý do và tách dòng sạch / dòng bị loại.
"""
import pandas as pd  # bảng dữ liệu trên driver

from b1_doc import CORRUPT  # tên cột hứng dòng đọc hỏng (khai báo ở Bước 1)
from common import (BBOX, YEARS, PROJ_YEARS, AGE60_BANDS, DISTRICTS, MA_QUAN, BASE_YEAR,  # tham số dùng chung
                    POP_TOL_CANH_BAO_PCT, POP_TOL_A11_PCT, COT_LECH_HEP, COT_LECH_A11, chu_so, norm_name)  # (tiếp) ngưỡng lệch tổng dân, tên cột, hàm dùng chung
from hinh_hoc import cac_vong, trong_da_giac  # vòng toạ độ của đa giác, điểm trong đa giác

S = "b2_kiem_tra_lam_sach"  # tên bước ghi trong sổ run_manifest
RE_LATLON = r"^\s*(-?\d+(?:\.\d+)?)\s*[,;]\s*(-?\d+(?:\.\d+)?)\s*$"  # mẫu chuỗi "vĩ độ, kinh độ"
LOI, NGOAI, SACH = "LOI_DU_LIEU", "NGOAI_PHAM_VI", "SACH"  # hai loại dòng bị loại và nhãn dòng sạch
MA_NGOAI_PHAM_VI = ("GIA_TRI_AM_NODATA", "NGOAI_56_XA", "NAM_NGOAI_PHAM_VI", "KHONG_THUOC_O_CO_DAN", "TRAM_BO")  # mã lý do KHÔNG phải lỗi


# ======================= HÀM DÙNG CHUNG CHO MỌI NGUỒN =======================
def tach(nc, df, ten, cot_goc, cot_khoa, quy_tac):  # áp quy tắc, tách dòng sạch và dòng bị loại
    F = nc.F  # hàm cột Spark
    gan = df.withColumn("_ly_do", F.concat_ws(";", *[F.when(dk, F.lit(ma)) for ma, dk in quy_tac]))  # nối mã mọi quy tắc bị vi phạm
    gan = gan.withColumn("_loai", F.when(F.col("_ly_do") == "", F.lit(SACH))  # không vi phạm gì -> SẠCH
                         .when(F.exists(F.split("_ly_do", ";"), lambda x: ~x.isin(*MA_NGOAI_PHAM_VI)), F.lit(LOI))  # có mã lỗi thật -> LỖI
                         .otherwise(F.lit(NGOAI))).cache()  # chỉ mang mã ngoài phạm vi -> NGOÀI PHẠM VI; giữ trong bộ nhớ
    nc.bang_gan_ly_do.append(gan)  # nhớ để giải phóng ở cuối bước
    dem = gan.groupBy("_loai", "_ly_do").count().toPandas()  # MỘT lần quét: số dòng theo (loại, lý do)
    dem.columns = ["loai", "ly_do", "so_dong"]  # đặt tên cột dễ dùng
    n_tho = int(dem.so_dong.sum())  # tổng số dòng thô
    n_loi = int(dem.loc[dem.loai == LOI, "so_dong"].sum())  # số dòng lỗi dữ liệu
    n_ngoai = int(dem.loc[dem.loai == NGOAI, "so_dong"].sum())  # số dòng ngoài phạm vi
    for r in dem[dem.loai != SACH].itertuples():  # từng nhóm lý do của dòng bị loại
        nc.ly_do_loai_bo.append(dict(loai=r.loai, nguon=ten, ly_do=r.ly_do, so_dong=int(r.so_dong)))  # ghi vào bảng tổng hợp
    sach = gan.filter(F.col("_loai") == SACH).drop("_ly_do", "_loai", CORRUPT)  # dòng sạch: không vi phạm quy tắc nào
    bo = gan.filter(F.col("_loai") != SACH).select(  # bảng dòng bị loại
        F.lit(ten).alias("nguon"), F.col("_loai").alias("loai"), F.col("_ly_do").alias("ly_do"),  # nguồn, loại, lý do
        F.concat_ws("|", *[F.coalesce(F.col(k).cast("string"), F.lit("")) for k in cot_khoa]).alias("khoa"),  # khoá để tra lại Bronze
        F.to_json(F.struct(*[F.col(c) for c in cot_goc + [CORRUPT]])).alias("ban_ghi"))  # nguyên văn dòng dạng JSON (chỉ tính khi cần)
    nc.so_dong.append(dict(nguon=ten, so_dong_tho=n_tho, so_dong_hop_le=n_tho - n_loi - n_ngoai,  # ghi sổ số dòng
                           so_dong_cach_ly=n_loi + n_ngoai, so_dong_loi_du_lieu=n_loi, so_dong_ngoai_pham_vi=n_ngoai))  # (tiếp)
    nc.loai_bo.append(bo)  # nhớ bảng dòng bị loại để ghi một lần ở 2.9
    nc.log.info("2. %-16s tho %8d | sach %8d | loi du lieu %5d | ngoai pham vi %8d",  # in
                ten, n_tho, n_tho - n_loi - n_ngoai, n_loi, n_ngoai)  # (tiếp)
    return sach, gan  # trả bảng sạch và bảng đã gắn lý do (dùng cho đối soát)


def sai_kieu(F):  # điều kiện: dòng không đọc được theo schema (Bước 1 đã đưa nguyên văn vào cột _corrupt_record)
    return F.col(CORRUPT).isNotNull()  # cột _corrupt_record có giá trị


def trong_hop_bao(F, lon, lat):  # điều kiện: toạ độ nằm trong hộp bao Đà Nẵng cũ
    tay, nam, dong, bac = BBOX  # tách hộp bao thành Tây, Nam, Đông, Bắc
    return F.col(lon).between(tay, dong) & F.col(lat).between(nam, bac)  # cả kinh độ và vĩ độ trong khoảng


def danh_so_trung(nc, df, khoa):  # đánh số thứ tự bản ghi trong mỗi nhóm khoá: số > 1 là bản trùng
    F, W = nc.F, nc.Window  # hàm cột, cửa sổ
    return df.withColumn("_dup", F.row_number().over(W.partitionBy(*khoa).orderBy(F.lit(1))))  # hàm cửa sổ row_number


def danh_so_trung_theo_dong(nc, df, khoa):  # như trên nhưng chỉ đánh số dòng CÓ khoá, theo thứ tự dòng Excel (dòng trên được giữ)
    F, W = nc.F, nc.Window  # hàm cột, cửa sổ
    so_thu_tu = F.row_number().over(W.partitionBy(khoa).orderBy("dong_excel"))  # thứ tự trong nhóm cùng khoá
    return df.withColumn("_dup", F.when(F.col(khoa).isNotNull(), so_thu_tu).otherwise(F.lit(1)))  # dòng thiếu khoá: không coi là trùng


def tach_toa_do(nc, df, cot):  # tách chuỗi "vĩ độ, kinh độ" thành hai cột số lat, lon (sai mẫu -> rỗng)
    F, D = nc.F, nc.T.DoubleType()  # hàm cột, kiểu số thực
    return (df.withColumn("lat", F.regexp_extract(cot, RE_LATLON, 1).cast(D))  # phần thứ nhất = vĩ độ
            .withColumn("lon", F.regexp_extract(cot, RE_LATLON, 2).cast(D)))  # phần thứ hai = kinh độ


# ======================= 2.1 – 2.8 KIỂM TRA TỪNG NGUỒN =======================
def kiem_danh_muc(nc, tho):  # 2.1 danh mục 56 trạm / xã
    F = nc.F  # hàm cột Spark
    dm_tho = tho["dm_56_tram"]  # bảng thô từ Bước 1
    dm, _ = tach(nc, danh_so_trung(nc, dm_tho, ["ma_tram"]), "dm_56_tram", dm_tho.columns[:-1], ["ma_tram"], [  # tách theo quy tắc
        ("SAI_KIEU_HOAC_SO_COT", sai_kieu(F)),  # đọc không được
        ("THIEU_KHOA", F.col("ma_tram").isNull() | F.col("ten_xa_phuong").isNull()),  # thiếu mã hoặc tên xã
        ("TRUNG_KHOA", F.col("_dup") > 1),  # trùng mã xã
        ("QUAN_KHONG_HOP_LE", ~F.col("quan_huyen").isin(*DISTRICTS)),  # quận/huyện không thuộc 7 quận/huyện cũ
        ("LOAI_DV_KHONG_HOP_LE", ~F.col("loai_dv").isin("Phường", "Xã"))])  # loại đơn vị không phải Phường/Xã
    ban_do_quan = F.create_map(*[F.lit(x) for kv in MA_QUAN.items() for x in kv])  # bảng tra tên quận -> mã quận không dấu
    return dm.drop("_dup").withColumn("ma_quan", ban_do_quan[F.col("quan_huyen")]).cache()  # thêm cột ma_quan (district_id)


def kiem_o_luoi(nc, tho, dm):  # 2.2 pixel 100 m (bảng tra cứu không gian)
    F = nc.F  # hàm cột Spark
    o_tho = tho["o_luoi_100m"]  # bảng thô
    ma_dm = F.broadcast(dm.select(F.col("ma_tram").alias("_ma_dm")))  # danh sách mã xã hợp lệ, gửi tới mọi executor (broadcast)
    o_p = danh_so_trung(nc, o_tho, ["row", "col"]).join(ma_dm, F.col("ma_tram") == F.col("_ma_dm"), "left")  # nối danh mục để kiểm mã xã
    o_luoi, _ = tach(nc, o_p, "o_luoi_100m", o_tho.columns[:-1], ["row", "col"], [  # tách theo quy tắc
        ("SAI_KIEU_HOAC_SO_COT", sai_kieu(F)),  # đọc không được
        ("THIEU_KHOA", F.col("row").isNull() | F.col("col").isNull() | F.col("cell_id").isNull()),  # thiếu khoá
        ("THIEU_TOA_DO", F.col("lon").isNull() | F.col("lat").isNull() | F.col("x_m").isNull() | F.col("y_m").isNull()),  # thiếu toạ độ
        ("SAI_TOA_DO_NGOAI_HOP_BAO", ~trong_hop_bao(F, "lon", "lat")),  # toạ độ ngoài hộp bao
        ("THIEU_NUT_DUONG", F.col("nut_duong").isNull() | F.col("kc_ra_duong_m").isNull()),  # chưa gắn được nút đường
        ("TRUNG_KHOA", F.col("_dup") > 1),  # trùng pixel
        ("NGOAI_56_XA", F.col("ma_tram").isNull()),  # pixel ngoài 56 xã -> ngoài phạm vi, không phải lỗi
        ("MA_XA_KHONG_CO_TRONG_DANH_MUC", F.col("ma_tram").isNotNull() & F.col("_ma_dm").isNull())])  # mã xã lạ
    return o_luoi.drop("_dup", "_ma_dm").cache()  # bỏ cột phụ, giữ trong bộ nhớ


def kiem_dan_so(nc, tho, o_luoi):  # 2.3 dân số 100 m x năm (khoảng 3 triệu dòng)
    F = nc.F  # hàm cột Spark
    o_tho, pop_tho = tho["o_luoi_100m"], tho["pop_100m_raw"]  # bảng pixel thô, bảng dân số thô
    moi_o = F.broadcast(o_tho.dropDuplicates(["row", "col"])  # mọi pixel có trong bảng tra cứu (kể cả pixel ngoài 56 xã)
                        .select("row", "col", F.lit(1).alias("_co_o"), F.col("ma_tram").alias("_ma")))  # (tiếp)
    o_sach = F.broadcast(o_luoi.select("row", "col", F.lit(1).alias("_o_ok")))  # pixel đã qua kiểm tra ở 2.2
    pop_p = (danh_so_trung(nc, pop_tho, ["year", "row", "col"])  # đánh số trùng khoá
             .join(moi_o, ["row", "col"], "left").join(o_sach, ["row", "col"], "left"))  # nối để biết pixel thuộc đâu
    pop, pop_gan = tach(nc, pop_p, "pop_100m_raw", pop_tho.columns[:-1], ["year", "row", "col"], [  # tách theo quy tắc
        ("SAI_KIEU_HOAC_SO_COT", sai_kieu(F)),  # đọc không được
        ("THIEU_KHOA", F.col("year").isNull() | F.col("row").isNull() | F.col("col").isNull()),  # thiếu khoá
        ("NAM_NGOAI_PHAM_VI", ~F.col("year").between(YEARS[0], YEARS[-1])),  # năm ngoài 2015–2024 -> ngoài phạm vi
        ("THIEU_GIA_TRI", F.col("pop_raw").isNull() & ~sai_kieu(F)),  # ô giá trị rỗng
        ("GIA_TRI_AM_NODATA", F.col("pop_raw") < 0),  # mã NoData -99999 của WorldPop -> ngoài phạm vi, không phải lỗi
        ("TRUNG_KHOA", F.col("_dup") > 1),  # trùng khoá
        ("KHONG_CO_O_LUOI", F.col("_co_o").isNull()),  # pixel không có trong bảng tra cứu
        ("NGOAI_56_XA", F.col("_co_o").isNotNull() & F.col("_ma").isNull()),  # pixel ngoài 56 xã
        ("O_LUOI_BI_CACH_LY", F.col("_ma").isNotNull() & F.col("_o_ok").isNull())])  # pixel thuộc ô bị loại vì lỗi
    pop = pop.select("year", "row", "col", F.col("pop_raw").alias("pop")).cache()  # giữ cột cần thiết, đổi tên pop_raw -> pop
    return pop, pop_gan  # bảng sạch; bảng đã gắn lý do (cho đối soát tổng dân ở 2.10)


def kiem_luoi_1km(nc, tho):  # 2.4 lưới 1 km: tổng dân + 7 nhóm tuổi (2015–2024 và số chiếu 2025–2030)
    F = nc.F  # hàm cột Spark
    bien_ok = ["pop"] + [f"t_{b}" for b in AGE60_BANDS]  # 8 tên biến hợp lệ
    k1_tho = tho["pop_1km_raw"]  # lưới 1 km thô
    khoa = ["year", "k1_row", "k1_col", "bien"]  # khoá của bảng
    k1, _ = tach(nc, danh_so_trung(nc, k1_tho, khoa), "pop_1km_raw", k1_tho.columns[:-1], khoa, [  # tách theo quy tắc
        ("SAI_KIEU_HOAC_SO_COT", sai_kieu(F)),  # đọc không được
        ("THIEU_KHOA", F.col("year").isNull() | F.col("k1_row").isNull() | F.col("k1_col").isNull() | F.col("bien").isNull()),  # thiếu khoá
        ("NAM_NGOAI_PHAM_VI", ~F.col("year").between(YEARS[0], PROJ_YEARS[-1])),  # năm ngoài 2015–2030
        ("BIEN_KHONG_HOP_LE", ~F.col("bien").isin(bien_ok)),  # tên biến lạ
        ("THIEU_GIA_TRI", F.col("gia_tri").isNull() & ~sai_kieu(F)),  # thiếu giá trị
        ("GIA_TRI_AM_NODATA", F.col("gia_tri") < 0),  # NoData -> ngoài phạm vi
        ("TRUNG_KHOA", F.col("_dup") > 1)])  # trùng khoá
    return k1.drop("_dup").cache()  # bỏ cột phụ


def tram_them_moi(nc, tyt_p, dm, ranh_gioi):  # trạm ngoài danh mục 56 (tên bắt đầu bằng "Trạm mới"): cấp mã TYT57, TYT58... và tìm xã chứa nó
    F = nc.F  # hàm cột
    dong = (tyt_p.filter(F.col("_k").startswith("trạm mới") & F.col("lat").isNotNull())  # các dòng trạm thêm mới có toạ độ
            .select("dong_excel", "cot2", "lon", "lat").orderBy("dong_excel").collect())  # (tiếp) -> driver (thường không có dòng nào)
    if not dong:  # không thêm trạm nào
        return tyt_p.withColumn("ma_xa", F.col("ma_tram"))  # mỗi trạm thuộc đúng xã cùng mã (A13)
    xa = dm.toPandas().set_index("ma_tram")  # thông tin 56 xã theo mã
    vong = {f["properties"]["ma_tram"]: cac_vong(f["geometry"]) for f in ranh_gioi["features"]}  # ranh giới 56 xã
    moi = []  # thông tin từng trạm mới
    for i, r in enumerate(dong, len(xa) + 1):  # đánh số tiếp theo danh mục: 57, 58...
        ma = next((k for k, v in vong.items() if trong_da_giac(r.lon, r.lat, v)), None)  # xã chứa toạ độ; None = ngoài 56 xã
        tt = xa.loc[ma] if ma else None  # thông tin xã đó
        moi.append((r.dong_excel, f"TYT{i:02d}", ma, r.cot2.strip(), *(tt[c] if ma else None for c in ("quan_huyen", "loai_dv", "ten_day_du"))))  # một trạm
        nc.log.info("2. Tram them moi: TYT%02d %s -> %s", i, r.cot2.strip(), tt.ten_day_du if ma else "NGOAI 56 XA")  # in
    cot = ["ma_tram", "ma_xa", "ten_tram", "quan_huyen", "loai_dv", "ten_day_du"]  # cột cần điền cho trạm mới
    kieu = "dong_excel int, " + ", ".join(f"_{c} string" for c in cot)  # kiểu dữ liệu
    tyt_p = tyt_p.withColumn("ma_xa", F.col("ma_tram")).join(F.broadcast(nc.spark.createDataFrame(moi, kieu)), "dong_excel", "left")  # nối theo dòng Excel
    for c in cot:  # từng cột
        tyt_p = tyt_p.withColumn(c, F.coalesce(F.col(f"_{c}"), F.col(c))).drop(f"_{c}")  # trạm mới lấy giá trị mới, trạm cũ giữ nguyên
    return tyt_p  # bảng trạm đã có mã cho trạm mới


def kiem_toa_do_tram(nc, tho, dm, ranh_gioi):  # 2.5 toạ độ trạm y tế nhập tay (nguyên văn Excel); trạm thêm mới; trạm ghi BỎ
    F, W = nc.F, nc.Window  # hàm cột, cửa sổ
    f_chuan = F.udf(norm_name, nc.T.StringType())  # hàm chuẩn hoá tên (Python) dùng được trong Spark (UDF)
    tyt_tho = tho["tyt_raw"]  # nguyên văn file Excel
    khoa_dm = F.broadcast(dm.select(f_chuan("ten_xa_phuong").alias("_k"),  # danh mục theo tên chuẩn hoá
                                    "ma_tram", "ten_tram", "quan_huyen", "loai_dv", "ten_day_du"))  # (tiếp)
    la_quan = F.lower(F.col("cot1")).rlike(r"^\s*(quận|huyện)\s")  # dòng nhóm "Quận ..."/"Huyện ..." trong Excel
    luy_ke = W.orderBy("dong_excel").rowsBetween(W.unboundedPreceding, 0)  # cửa sổ luỹ kế theo thứ tự dòng Excel
    tyt_p = (tach_toa_do(nc, tyt_tho, "cot3")  # tách "vĩ độ, kinh độ"
             .withColumn("_quan_excel", F.last(F.when(la_quan, F.trim("cot1")), ignorenulls=True).over(luy_ke))  # quận của dòng nhóm gần nhất phía trên
             .withColumn("_k", f_chuan("cot2")).join(khoa_dm, "_k", "left"))  # chuẩn hoá tên xã và nối với danh mục
    tyt_p = tram_them_moi(nc, tyt_p, dm, ranh_gioi).withColumn("_bo", f_chuan("cot3") == "bỏ")  # trạm mới; ô toạ độ ghi BỎ = không tính trạm này
    tyt_p = danh_so_trung_theo_dong(nc, tyt_p.withColumn("_khoa", F.when(~F.col("_bo"), F.col("ma_tram"))), "_khoa")  # trạm ghi hai lần -> dòng dưới là bản trùng
    la_ban_ghi = F.col("cot2").isNotNull() & F.col("cot3").isNotNull()  # dòng có tên xã và ô toạ độ = bản ghi trạm
    la_moi, co_toa_do = F.col("_k").startswith("trạm mới"), F.col("lat").isNotNull()  # trạm thêm mới; ô toạ độ đọc được
    tyt, gan = tach(nc, tyt_p, "tyt_raw", tyt_tho.columns[:-1], ["dong_excel"], [  # tách theo quy tắc
        ("SAI_KIEU_HOAC_SO_COT", sai_kieu(F)),  # đọc không được
        ("KHONG_PHAI_BAN_GHI_TRAM", ~la_ban_ghi),  # dòng tiêu đề / dòng tên quận
        ("TRAM_BO", la_ban_ghi & F.col("_bo")),  # người dùng ghi BỎ: loại có chủ ý, không phải lỗi
        ("SAI_DINH_DANG_TOA_DO", la_ban_ghi & ~co_toa_do & ~F.col("_bo")),  # ô toạ độ không đúng mẫu "lat, lon"
        ("NGOAI_HOP_BAO", co_toa_do & ~trong_hop_bao(F, "lon", "lat")),  # toạ độ ngoài hộp bao
        ("TEN_KHONG_KHOP_DANH_MUC", la_ban_ghi & (co_toa_do | F.col("_bo")) & ~la_moi & F.col("ma_tram").isNull()),  # tên xã lạ
        ("TRAM_MOI_NGOAI_56_XA", la_moi & co_toa_do & F.col("ma_xa").isNull()),  # trạm thêm mới nằm ngoài 56 xã
        ("TRUNG_TRAM", F.col("_dup") > 1)])  # một trạm xuất hiện hai lần
    lech_quan = (tyt.filter((f_chuan("_quan_excel") != f_chuan("quan_huyen")) & ~la_moi)  # dòng nằm dưới nhóm quận khác danh mục (trừ trạm mới)
                 .select("dong_excel", "cot2", "_quan_excel").collect())  # (tiếp) -> driver
    for r in lech_quan:  # báo từng dòng (chỉ cảnh báo, không loại)
        nc.log.warning("CAN XEM dong %d: %s nam duoi '%s' trong file nhap tay, danh muc ghi quan khac",  # in cảnh báo
                       r.dong_excel, r.cot2, r._quan_excel)  # (tiếp)
    bo = {r.ma_tram for r in gan.filter(F.col("_bo") & F.col("ma_tram").isNotNull()).select("ma_tram").collect()}  # trạm người dùng ghi BỎ
    tyt = tyt.select("ma_tram", "ma_xa", "ten_tram", "quan_huyen", "loai_dv", "ten_day_du", "lon", "lat", "dong_excel").cache()  # cột cần thiết
    if bo:  # có trạm ghi BỎ: nếu chính trạm đó còn một dòng khác có toạ độ hợp lệ thì là dời trạm, không phải bỏ
        bo -= {r.ma_tram for r in tyt.select("ma_tram").collect()}  # trừ các trạm vẫn còn toạ độ hợp lệ
    return tyt, sorted(bo)  # trạm hợp lệ; mã các trạm bị bỏ (Bước 3 không ước lượng vị trí thay cho chúng)


def kiem_cskcb(nc, tho):  # 2.6 danh sách cơ sở khám chữa bệnh
    F, D = nc.F, nc.T.DoubleType()  # hàm cột, kiểu số thực
    cs_tho = tho["cskcb_raw"]  # nguyên văn
    cs_p = danh_so_trung_theo_dong(nc, tach_toa_do(nc, cs_tho, "toa_do"), "ma_cs")  # tách toạ độ, đánh số trùng mã cơ sở
    cskcb, _ = tach(nc, cs_p, "cskcb_raw", cs_tho.columns[:-1], ["dong_excel"], [  # tách theo quy tắc
        ("SAI_KIEU_HOAC_SO_COT", sai_kieu(F)),  # đọc không được
        ("THIEU_KHOA", F.col("ten_cs").isNull()),  # thiếu tên cơ sở
        ("THIEU_TOA_DO", F.col("toa_do").isNull()),  # thiếu ô toạ độ
        ("SAI_DINH_DANG_TOA_DO", F.col("toa_do").isNotNull() & F.col("lat").isNull()),  # toạ độ sai mẫu
        ("NGOAI_HOP_BAO", F.col("lat").isNotNull() & ~trong_hop_bao(F, "lon", "lat")),  # ngoài hộp bao
        ("TRUNG_KHOA", F.col("_dup") > 1)])  # trùng mã cơ sở
    return cskcb.select("ma_cs", "ten_cs", "tuyen", "hang", "cap", F.col("diem").cast(D).alias("diem"),  # cột cần thiết
                        "dia_chi", "lat", "lon").cache()  # (tiếp)


def kiem_do_thi_duong(nc, tho):  # 2.7 đồ thị đường: nút và cạnh
    F = nc.F  # hàm cột Spark
    nut_tho, canh_tho = tho["duong_nut"], tho["duong_canh"]  # bảng thô
    nut, _ = tach(nc, danh_so_trung(nc, nut_tho, ["nut"]), "duong_nut", nut_tho.columns[:-1], ["nut"], [  # tách
        ("SAI_KIEU_HOAC_SO_COT", sai_kieu(F)),  # đọc không được
        ("THIEU_KHOA", F.col("nut").isNull()),  # thiếu mã nút
        ("THIEU_TOA_DO", F.col("x_m").isNull() | F.col("y_m").isNull()),  # thiếu toạ độ
        ("TRUNG_KHOA", F.col("_dup") > 1)])  # trùng nút
    nut = nut.drop("_dup").cache()  # bỏ cột phụ
    nut_ok = F.broadcast(nut.select("nut"))  # danh sách nút hợp lệ
    canh_p = (canh_tho.join(nut_ok.withColumnRenamed("nut", "_ni"), F.col("i") == F.col("_ni"), "left")  # nút đầu có tồn tại?
              .join(nut_ok.withColumnRenamed("nut", "_nj"), F.col("j") == F.col("_nj"), "left"))  # nút cuối có tồn tại?
    co_hai_dau = F.col("i").isNotNull() & F.col("j").isNotNull()  # cạnh có đủ hai đầu
    canh, _ = tach(nc, canh_p, "duong_canh", canh_tho.columns[:-1], ["i", "j"], [  # tách
        ("SAI_KIEU_HOAC_SO_COT", sai_kieu(F)),  # đọc không được
        ("THIEU_KHOA", F.col("i").isNull() | F.col("j").isNull()),  # thiếu nút
        ("CANH_TRO_TOI_NUT_KHONG_CO", co_hai_dau & (F.col("_ni").isNull() | F.col("_nj").isNull())),  # cạnh trỏ tới nút lạ
        ("GIA_TRI_KHONG_DUONG", ~((F.col("dai_m") > 0) & (F.col("phut") > 0)))])  # độ dài / thời gian không dương
    return nut, canh.select("i", "j", "dai_m", "phut").cache()  # bảng nút, bảng cạnh sạch


def kiem_tham_chieu(nc, tham_chieu, ten, khoa):  # 2.8 bảng tham chiếu nhỏ: chỉ kiểm tra có khoá
    d = tham_chieu[ten]  # bảng đã đọc ở Bước 1 (mọi cột là chuỗi)
    sach, _ = tach(nc, d, ten, d.columns[:-1], [khoa], [("THIEU_KHOA", nc.F.col(khoa).isNull())])  # quy tắc duy nhất: có khoá
    return sach.toPandas()  # bảng nhỏ -> đưa về pandas trên driver


# ======================= 2.9 – 2.12 GHI BẢNG CÁCH LY, ĐỐI SOÁT, CẢNH BÁO =======================
def ghi_bang_cach_ly(nc):  # 2.9a ghi quarantine (lỗi thật, nguyên văn) và excluded (ngoài phạm vi, chỉ khoá tham chiếu)
    F = nc.F  # hàm cột Spark
    tat_ca = nc.loai_bo[0]  # bảng dòng bị loại của nguồn đầu tiên
    for b in nc.loai_bo[1:]:  # các nguồn còn lại
        tat_ca = tat_ca.unionByName(b)  # ghép theo tên cột (KHÔNG cache: cột JSON chỉ tính cho dòng thật sự cần)
    nc.ghi(tat_ca.filter(F.col("loai") == LOI), "silver/quarantine_records", "nguon", "static")  # lỗi thật -> quarantine
    excluded = tat_ca.filter(F.col("loai") == NGOAI).withColumn("ban_ghi", F.lit(None).cast(nc.T.StringType()))  # bỏ bản sao JSON
    nc.ghi(excluded, "silver/excluded_records", "nguon", "static")  # ngoài phạm vi -> excluded, chia thư mục theo nguồn
    n_loi = sum(d["so_dong_loi_du_lieu"] for d in nc.so_dong)  # tổng lỗi dữ liệu các nguồn (theo lần đếm ở tach)
    n_ngoai = sum(d["so_dong_ngoai_pham_vi"] for d in nc.so_dong)  # tổng dòng ngoài phạm vi các nguồn
    n_q = nc.doc("silver/quarantine_records", tat_ca.schema).count()  # đọc lại để đếm (theo schema: vẫn đọc được khi rỗng)
    n_e = nc.doc("silver/excluded_records", tat_ca.schema).count()  # đọc lại vùng excluded
    nc.kiem("So dong quarantine doc lai = tong loi du lieu cac nguon", n_q, n_loi, n_q == n_loi)  # đối soát
    nc.kiem("So dong excluded doc lai = tong ngoai pham vi cac nguon", n_e, n_ngoai, n_e == n_ngoai,  # đối soát
            "NoData cua WorldPop, ngoai 56 xa - khong phai loi")  # (tiếp) ghi chú
    return tat_ca  # mọi dòng bị loại (để lấy dòng mẫu)


def bao_cao_loai_bo(nc, tat_ca):  # 2.9b ba bảng báo cáo: số dòng theo nguồn, tổng hợp theo lý do, dòng mẫu
    F = nc.F  # hàm cột Spark
    so = pd.DataFrame(nc.so_dong)  # bảng số dòng theo nguồn
    so["ty_le_cach_ly_pct"] = (100 * so.so_dong_cach_ly / so.so_dong_tho).round(3)  # tỷ lệ dòng không vào bảng sạch
    so["ty_le_loi_du_lieu_pct"] = (100 * so.so_dong_loi_du_lieu / so.so_dong_tho).round(3)  # tỷ lệ lỗi thật
    nc.xuat("spark_so_dong_theo_nguon.csv", so, S, note="so dong tho / sach / loi du lieu / ngoai pham vi tung nguon Bronze")  # hàng chờ
    th = pd.DataFrame(nc.ly_do_loai_bo).sort_values(["loai", "nguon", "ly_do"]).reset_index(drop=True)  # tổng hợp theo lý do
    nc.xuat("spark_quarantine_tong_hop.csv", th, S, note="dong bi loai theo loai (LOI_DU_LIEU / NGOAI_PHAM_VI), nguon, ly do")  # hàng chờ
    mau = None  # bảng dòng mẫu
    for r in th.itertuples():  # từng nhóm (loại, nguồn, lý do): lấy 10 dòng có khoá nhỏ nhất
        cung_nhom = (F.col("loai") == r.loai) & (F.col("nguon") == r.nguon) & (F.col("ly_do") == r.ly_do)  # điều kiện cùng nhóm
        m = tat_ca.filter(cung_nhom).orderBy("khoa").limit(10)  # 10 dòng đầu theo khoá (Spark giữ top-10, không sắp xếp toàn bộ)
        mau = m if mau is None else mau.unionByName(m)  # ghép các nhóm
    mau = mau.orderBy("loai", "nguon", "ly_do", "khoa").toPandas()  # sắp và đưa về pandas
    nc.xuat("spark_quarantine_mau.csv", mau, S, note="toi da 10 dong mau moi (loai, nguon, ly do)")  # hàng chờ
    return so  # bảng số dòng theo nguồn


def doi_soat_tong_dan(nc, tho, pop_gan):  # 2.10 bảo toàn tổng dân: thô = sạch + bị loại
    F = nc.F  # hàm cột Spark
    t = (pop_gan.filter("pop_raw >= 0").groupBy((F.col("_ly_do") == "").alias("sach"))  # tổng dân pixel >= 0 theo sạch / không sạch
         .agg(F.sum("pop_raw").alias("s")).toPandas())  # (tiếp)
    s_sach, s_bo = float(t.loc[t.sach, "s"].sum()), float(t.loc[~t.sach, "s"].sum())  # tổng dân dòng sạch, dòng bị loại
    s_tho = float(tho["pop_100m_raw"].filter("pop_raw >= 0").agg(F.sum("pop_raw")).first()[0])  # tổng dân thô (pixel >= 0)
    nc.kiem("Tong dan tho (pixel >= 0) = sach + bi loai", round(s_sach + s_bo), round(s_tho),  # đối soát
            abs(s_sach + s_bo - s_tho) <= 1e-6 * s_tho, f"sach {s_sach:.0f}; ngoai 56 xa {s_bo:.0f}")  # (tiếp)
    return s_sach  # tổng dân sạch (Bước 3 đối soát tiếp)


def canh_bao_lech_tong_dan(nc, pop, o_luoi, dm, nq_ds):  # 2.11 quy tắc ±3% so với số liệu chính thức NQ 1251 (chỉ cảnh báo)
    F = nc.F  # hàm cột Spark
    hep, rong = f"±{chu_so(POP_TOL_CANH_BAO_PCT)}%", f"±{chu_so(POP_TOL_A11_PCT)}%"  # nhãn của hai ngưỡng
    xa_nam = (pop.filter(F.col("year").isin(BASE_YEAR - 1, BASE_YEAR))  # dân 2023, 2024
              .join(o_luoi.select("row", "col", "ma_tram"), ["row", "col"])  # nối với xã
              .groupBy("ma_tram", "year").agg(F.sum("pop").alias("pop")).toPandas())  # tổng theo xã x năm -> pandas
    k2m = {norm_name(r.ten_xa_phuong): r.ma_tram for r in dm.select("ten_xa_phuong", "ma_tram").collect()}  # tên chuẩn hoá -> mã xã
    dong = []  # các dòng so sánh
    for nam in (BASE_YEAR - 1, BASE_YEAR):  # hai năm gần mốc số liệu NQ 1251
        cy = xa_nam[xa_nam.year == nam].set_index("ma_tram")["pop"]  # dân theo xã của năm đó
        for _, r in nq_ds.iterrows():  # từng đơn vị / nhóm có số liệu chính thức
            mas = [k2m.get(norm_name(x)) for x in str(r.thanh_phan).split(";")]  # các xã thành phần
            if None in mas:  # có xã không khớp danh mục
                continue  # bỏ qua dòng này
            wp = float(cy.reindex(mas).sum())  # tổng dân WorldPop của các xã thành phần
            ct = float(r.dan_so)  # dân số chính thức
            lech = 100 * (wp / ct - 1)  # độ lệch phần trăm
            dat_hep = abs(lech) <= POP_TOL_CANH_BAO_PCT  # trong ±3% (quy tắc thiết kế)
            dong.append(dict(nam_worldpop=nam, doi_tuong=r.doi_tuong, loai=r.loai, dan_chinh_thuc=round(ct), dan_worldpop=round(wp),  # dòng
                             lech_pct=round(lech, 1), nguon=r.nguon_url,  # (tiếp) độ lệch, nguồn
                             **{COT_LECH_HEP: dat_hep, COT_LECH_A11: abs(lech) <= POP_TOL_A11_PCT},  # (tiếp) trong ±3%, trong ±20% (A11); tên cột ở common.py
                             canh_bao="" if dat_hep else "CẦN XEM (chỉ cảnh báo, không cách ly)"))  # (tiếp) nhãn cảnh báo
    oc = pd.DataFrame(dong)  # bảng so sánh
    nc.xuat("qa_official_population.csv", oc, S,  # vào hàng chờ
            note=f"quy tac +-{POP_TOL_CANH_BAO_PCT:g}% chi canh bao (WorldPop la uoc tinh mo hinh); moc so lieu NQ 1251 chua xac dinh nam")  # (tiếp)
    for nam, d in oc.groupby("nam_worldpop"):  # tổng hợp theo năm
        n3 = int(d[COT_LECH_HEP].sum())  # số bản ghi trong ±3%
        mape = d.lech_pct.abs().mean()  # sai số tuyệt đối trung bình (%)
        nc.qa_them("Lệch tổng", f"WorldPop {nam}: bản ghi lệch số liệu NQ 1251 trong {hep} (quy tắc thiết kế)", f"{n3}/{len(d)}",  # QA
                   n3 == len(d), "chỉ cảnh báo, không cách ly: WorldPop là ước tính mô hình (#Truthmode)")  # (tiếp)
        nc.qa_them("Lệch tổng", f"WorldPop {nam} so với số liệu NQ 1251 ({len(d)} đơn vị/nhóm): MAPE (%)", round(mape, 1),  # QA ±20%
                   mape < POP_TOL_A11_PCT, f"ngưỡng chấp nhận {rong} (A11)")  # (tiếp)
        nc.log.info("2. WorldPop %d vs NQ 1251: %d/%d ban ghi trong %s, MAPE %.1f%%", nam, n3, len(d), hep, mape)  # in


def giai_phong_bang_tho(nc, tho, bang_sach):  # 2.12 giải phóng bộ nhớ đệm của bảng thô (bảng sạch vẫn giữ)
    for df in bang_sach:  # bảo đảm mọi bảng sạch đã nạp bộ nhớ đệm trước khi bỏ bảng thô
        df.count()  # hành động nhỏ trên bảng đã cache: nạp nốt phần chưa nạp
    for df in list(tho.values()) + nc.bang_gan_ly_do:  # bảng thô (Bước 1) và bảng đã gắn lý do
        df.unpersist()  # giải phóng: các bước sau chỉ dùng bảng sạch -> bớt RAM (quan trọng khi chạy YARN với executor 1 GB)


# ======================= MỤC LỤC CỦA BƯỚC 2 =======================
def chay(nc, d1):  # chạy Bước 2; nc là đối tượng NguCanh, d1 = kết quả Bước 1 (bảng thô)
    tho, tham_chieu = d1["tho"], d1["tham_chieu"]  # các bảng thô đã nạp bộ nhớ đệm; bảng tham chiếu nhỏ
    dm = kiem_danh_muc(nc, tho)  # 2.1 danh mục 56 trạm / xã
    o_luoi = kiem_o_luoi(nc, tho, dm)  # 2.2 pixel 100 m
    pop, pop_gan = kiem_dan_so(nc, tho, o_luoi)  # 2.3 dân số 100 m x năm
    k1 = kiem_luoi_1km(nc, tho)  # 2.4 lưới 1 km
    tyt, tram_bo = kiem_toa_do_tram(nc, tho, dm, d1["ranh_gioi"])  # 2.5 toạ độ trạm nhập tay, trạm thêm mới, trạm bỏ
    cskcb = kiem_cskcb(nc, tho)  # 2.6 danh sách CSKCB
    nut, canh = kiem_do_thi_duong(nc, tho)  # 2.7 đồ thị đường
    nq_ds = kiem_tham_chieu(nc, tham_chieu, "dan_so_nq1251", "doi_tuong")  # 2.8 số liệu dân số chính thức NQ 1251
    nq_sx = kiem_tham_chieu(nc, tham_chieu, "nq1251_sap_xep", "don_vi_moi")  # danh sách đơn vị sắp xếp NQ 1251
    kiem_tham_chieu(nc, tham_chieu, "tt30_goi_dich_vu", "ten_goi_dich_vu")  # 15 gói dịch vụ TT 30/2024 (chỉ kiểm tra, dùng trong báo cáo)
    tat_ca = ghi_bang_cach_ly(nc)  # 2.9 ghi quarantine / excluded và đối soát số dòng
    so = bao_cao_loai_bo(nc, tat_ca)  # bảng số dòng, tổng hợp lý do, dòng mẫu
    s_sach = doi_soat_tong_dan(nc, tho, pop_gan)  # 2.10 bảo toàn tổng dân
    canh_bao_lech_tong_dan(nc, pop, o_luoi, dm, nq_ds)  # 2.11 quy tắc ±3% (chỉ cảnh báo)
    giai_phong_bang_tho(nc, tho, (dm, o_luoi, pop, k1, tyt, cskcb, nut, canh))  # 2.12 giải phóng bộ nhớ
    n_pop_sach = int(so.set_index("nguon").loc["pop_100m_raw", "so_dong_hop_le"])  # số dòng dân số sạch (Bước 3 đối soát)
    return dict(dm=dm, o_luoi=o_luoi, pop=pop, k1=k1, tyt=tyt, tram_bo=tram_bo, cskcb=cskcb, nut=nut, canh=canh,  # bảng sạch cho Bước 3
                nq_sx=nq_sx, s_sach=s_sach, n_pop_sach=n_pop_sach, ranh_gioi=d1["ranh_gioi"])  # (tiếp) tham chiếu, số đối soát
