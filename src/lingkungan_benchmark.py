import os
from pathlib import Path
import sys

from pyspark.sql import SparkSession


PROYEK = Path(__file__).resolve().parents[1]
SEMENTARA = PROYEK / "data" / "spark_tmp" / "tahap_06"
SKEMA_PRODUK = (
    "code string, categories_tags array<string>, nutrition_data_per string, "
    "product_quantity_unit string, serving_quantity_unit string, serving_size string, "
    "nutriments struct<sugars_100g:string,sugars_unit:string>"
)
KONFIGURASI = {
    "spark.driver.host": "127.0.0.1",
    "spark.driver.bindAddress": "127.0.0.1",
    "spark.driver.memory": "1g",
    "spark.sql.files.maxPartitionBytes": "134217728",
    "spark.sql.files.openCostInBytes": "4194304",
    "spark.sql.files.minPartitionNum": "1",
    "spark.sql.shuffle.partitions": "4",
    "spark.sql.adaptive.enabled": "false",
}


def mulai_spark(nama, thread, *, ui=False):
    jdk = PROYEK / ".venv" / "jdk-17"
    if (jdk / "bin" / "java.exe").is_file():
        os.environ["JAVA_HOME"] = str(jdk)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

    SEMENTARA.mkdir(parents=True, exist_ok=True)
    if sys.platform == "win32":
        os.environ["TEMP"] = str(SEMENTARA)
        os.environ["TMP"] = str(SEMENTARA)

    master = f"local[{thread}]"
    builder = SparkSession.builder.appName(nama).master(master)
    for kunci, nilai in KONFIGURASI.items():
        builder.config(kunci, nilai)
    spark = (
        builder.config("spark.local.dir", str(SEMENTARA))
        .config("spark.ui.enabled", str(ui).lower())
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    if spark.sparkContext.master != master:
        master_aktif = spark.sparkContext.master
        spark.stop()
        raise RuntimeError(f"Master aktif {master_aktif}, seharusnya {master}.")
    return spark


def baca_produk(spark, berkas):
    return spark.read.schema(SKEMA_PRODUK).option("mode", "FAILFAST").json(
        [path.as_uri() for path in berkas]
    )
