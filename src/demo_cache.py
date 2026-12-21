import argparse
from datetime import datetime
import json
from pathlib import Path
import time
from urllib.parse import quote
from urllib.request import urlopen

from pyspark import StorageLevel

from src.lingkungan_benchmark import PROYEK, baca_produk, mulai_spark
from src.siapkan_analisis import bentuk_data_analisis, klasifikasikan_produk, profil_produk


def demo_cache(folder_hasil, waktu_tahan):
    sumber = PROYEK / "data" / "raw" / "openfoodfacts_001.jsonl"
    ukuran_byte = sumber.stat().st_size
    folder_hasil.mkdir(parents=True, exist_ok=True)
    if (folder_hasil / "tahap_06b_benchmark.csv").exists():
        raise FileExistsError("Bukti demo sudah terkait dengan benchmark. Gunakan folder hasil baru untuk pengulangan.")
    spark = mulai_spark("Open Food Facts Tahap 06A", thread=2, ui=True)
    try:
        produk = baca_produk(spark, [sumber])
        dataframe = bentuk_data_analisis(klasifikasikan_produk(profil_produk(produk)))
        cache = dataframe.persist(StorageLevel.MEMORY_ONLY)
        jumlah_baris = cache.count()
        level = cache.storageLevel
        if jumlah_baris == 0 or not level.useMemory or level.useDisk or level.useOffHeap:
            raise RuntimeError("DataFrame demo harus berisi baris dan memakai cache RAM saja.")

        konteks = spark.sparkContext
        url_ui = konteks.uiWebUrl
        url_storage = f"{url_ui}/storage/"
        print(f"Storage Spark UI: {url_storage}", flush=True)
        with urlopen(url_storage, timeout=15) as halaman:
            html_storage = halaman.read()
        url_api = f"{url_ui}/api/v1/applications/{quote(konteks.applicationId)}/storage/rdd"
        with urlopen(url_api, timeout=15) as respons:
            storage = json.load(respons)
        if len(storage) != 1:
            raise RuntimeError(f"Spark UI melaporkan {len(storage)} entri cache, diharapkan satu.")

        rdd = storage[0]
        if rdd["memoryUsed"] <= 0 or rdd["diskUsed"] != 0 or rdd["numCachedPartitions"] <= 0:
            raise RuntimeError(f"Cache RAM belum terbukti: {rdd}")
        if b"Storage" not in html_storage or f'id={rdd["id"]}'.encode() not in html_storage:
            raise RuntimeError("Entri cache dari REST API tidak ditemukan di tab Storage.")

        (folder_hasil / "tahap_06a_storage.html").write_bytes(html_storage)
        bukti = {
            "waktu_pengambilan": datetime.now().astimezone().isoformat(timespec="seconds"),
            "aplikasi": konteks.applicationId,
            "spark": spark.version,
            "master": konteks.master,
            "file_input": sumber.relative_to(PROYEK).as_posix(),
            "ukuran_input_byte": ukuran_byte,
            "baris_produk_kategori": jumlah_baris,
            "pengaturan_cache": "MEMORY_ONLY",
            "url_tab_storage_saat_demo": url_storage,
            "salinan_tab_storage": "tahap_06a_storage.html",
            "rdd_storage": rdd,
        }
        print(
            f"RAM cache: {rdd['memoryUsed']} byte, "
            f"partisi tersimpan: {rdd['numCachedPartitions']}/{rdd['numPartitions']}, "
            f"cache disk: {rdd['diskUsed']} byte.", flush=True,
        )
        if waktu_tahan:
            time.sleep(waktu_tahan)
        cache.unpersist(blocking=True)
    finally:
        spark.stop()

    bukti["sesi_demo_ditutup"] = True
    (folder_hasil / "tahap_06a_cache.json").write_text(json.dumps(bukti, indent=2) + "\n", encoding="utf-8")
    print("Tahap 06A lulus. Bukti Storage disimpan dan sesi demo ditutup.", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Tunjukkan cache RAM DataFrame di Spark UI.")
    parser.add_argument("--hasil", type=Path, default=PROYEK / "hasil")
    parser.add_argument("--tahan-detik", type=int, choices=range(0, 61), metavar="0..60", default=0)
    args = parser.parse_args()
    demo_cache(args.hasil, args.tahan_detik)


if __name__ == "__main__":
    main()
