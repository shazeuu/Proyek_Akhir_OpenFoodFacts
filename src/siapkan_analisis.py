from pyspark.sql import DataFrame, functions as F


TAG_MAKANAN = ("en:biscuits", "en:breakfast-cereals", "en:chocolates")
TAG_MINUMAN = "en:beverages"
SATUAN_VOLUME = ("ml", "cl", "dl", "l", "fl oz", "floz")
UKURAN_VOLUME = r"(?i)\d+(?:[.,]\d+)?\s*(?:ml|cl|dl|l|fl\s*oz)\b"


def profil_produk(produk: DataFrame) -> DataFrame:
    profil = produk.select(
        F.col("code").cast("string").alias("kode_produk"),
        "categories_tags",
        F.col("nutriments.sugars_100g").alias("gula_asli"),
        F.col("nutriments.sugars_unit").alias("satuan_gula"),
        "nutrition_data_per",
        "product_quantity_unit",
        "serving_quantity_unit",
        "serving_size",
    ).withColumn("gula_100g", F.expr("try_cast(gula_asli AS double)"))

    gula_teks = F.trim(F.col("gula_asli").cast("string"))
    gula = F.col("gula_100g")
    status_gula = (
        F.when(gula_teks.isNull() | (gula_teks == ""), "kosong")
        .when(gula.isNull(), "gagal dikonversi")
        .when(F.isnan(gula) | ~gula.between(0, 100), "di luar rentang 0-100")
        .when(gula == 0, "nol")
        .otherwise("angka dalam rentang")
    )
    return profil.withColumn("status_gula", status_gula)


def klasifikasikan_produk(profil: DataFrame) -> DataFrame:
    tag = F.coalesce(F.col("categories_tags"), F.array().cast("array<string>"))
    tag_makanan = F.array(*(F.lit(kategori) for kategori in TAG_MAKANAN))
    kategori_target = F.array_intersect(tag, tag_makanan)
    produk_minuman = F.array_contains(tag, TAG_MINUMAN)
    satuan_produk = F.lower(F.trim(F.coalesce(F.col("product_quantity_unit"), F.lit(""))))
    satuan_porsi = F.lower(F.trim(F.coalesce(F.col("serving_quantity_unit"), F.lit(""))))
    ukuran_porsi = F.coalesce(F.col("serving_size"), F.lit(""))
    berbasis_volume = (
        satuan_produk.isin(*SATUAN_VOLUME)
        | satuan_porsi.isin(*SATUAN_VOLUME)
        | ukuran_porsi.rlike(UKURAN_VOLUME)
    )
    basis_gizi = F.lower(F.trim(F.coalesce(F.col("nutrition_data_per"), F.lit(""))))
    satuan_gula = F.lower(F.trim(F.coalesce(F.col("satuan_gula"), F.lit(""))))

    keputusan = (
        F.when(produk_minuman, "produk bertag minuman")
        .when(F.size(kategori_target) == 0, "di luar kategori target")
        .when(
            ~F.col("status_gula").isin("angka dalam rentang", "nol"),
            F.concat(F.lit("gula "), F.col("status_gula")),
        )
        .when(berbasis_volume, "satuan volume")
        .when(basis_gizi != "100g", "basis gizi selain 100g atau kosong")
        .when(satuan_gula != "g", "satuan gula selain g atau kosong")
        .otherwise("lolos")
    )
    return profil.withColumn("kategori_target", kategori_target).withColumn("keputusan", keputusan)


def bentuk_data_analisis(pemeriksaan: DataFrame) -> DataFrame:
    return pemeriksaan.where(F.col("keputusan") == "lolos").select(
        "kode_produk",
        F.explode("kategori_target").alias("kategori"),
        "gula_100g",
    )


def agregasi_gula(data_analisis: DataFrame) -> DataFrame:
    return data_analisis.groupBy("kategori").agg(
        F.count("*").alias("jumlah_produk_valid"),
        F.avg("gula_100g").alias("rata_rata_gula_100g"),
    )
