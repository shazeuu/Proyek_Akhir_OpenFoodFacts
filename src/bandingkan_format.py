import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime
import hashlib
from itertools import islice
import json
import math
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import perf_counter

import pyspark

from src.benchmark_utama import agregasi_sama, baca_csv, input_skenario, satu_benchmark
from src.lingkungan_benchmark import PROYEK, baca_produk, mulai_spark
from src.siapkan_analisis import agregasi_gula, bentuk_data_analisis, klasifikasikan_produk, profil_produk


DATA_TAHAP_07 = PROYEK / "data" / "spark_tmp" / "tahap_07"
HASIL = PROYEK / "hasil"
KOLOM = ("kode_produk", "kategori", "gula_100g")
TIPE_KOLOM = ("string", "string", "double")
SKEMA_CSV = "kode_produk string, kategori string, gula_100g double"
FORMAT = ("csv", "parquet")
URUTAN_UJI = (FORMAT, FORMAT[::-1], FORMAT, FORMAT[::-1])
JUMLAH_BAGIAN = 4
BATAS_PARTISI_BYTE = 4 * 1024**2
BATAS_PROSES_DETIK = 180


def berkas_format(folder, nama_format):
    return sorted((folder / nama_format).glob(f"part-*.{nama_format}"))


def baca_format(spark, folder, nama_format):
    berkas = berkas_format(folder, nama_format)
    if len(berkas) != JUMLAH_BAGIAN:
        raise ValueError(f"Format {nama_format} harus memuat {JUMLAH_BAGIAN} berkas.")
    lokasi = [path.as_uri() for path in berkas]
    if nama_format == "csv":
        data = (
            spark.read.schema(SKEMA_CSV).option("header", "true").option("enforceSchema", "false")
            .option("mode", "FAILFAST").option("escape", '"').csv(lokasi)
        )
    else:
        data = spark.read.parquet(*lokasi)
    skema = tuple((field.name, field.dataType.simpleString()) for field in data.schema)
    if skema != tuple(zip(KOLOM, TIPE_KOLOM)):
        raise ValueError(f"Skema {nama_format} tidak sesuai: {skema}")
    return data


def ringkasan_manual(baris):
    per_kategori = defaultdict(list)
    for _, kategori, gula in baris:
        per_kategori[kategori].append(gula)
    return [
        {"kategori": kategori, "jumlah_produk_valid": len(gula), "rata_rata_gula_100g": math.fsum(gula) / len(gula)}
        for kategori, gula in sorted(per_kategori.items())
    ]


def statistik_berkas(folder, nama_format):
    hasil = []
    for path in berkas_format(folder, nama_format):
        with path.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        hasil.append({"nama": path.name, "byte": path.stat().st_size, "sha256": checksum})
    return hasil


def tulis_format(folder, bagian):
    (folder / "csv").mkdir()
    (folder / "parquet").mkdir()
    mulai = perf_counter()
    for urutan, baris in enumerate(bagian, 1):
        with (folder / "csv" / f"part-{urutan:03d}.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(KOLOM)
            writer.writerows(baris)
    durasi_csv = perf_counter() - mulai

    mulai = perf_counter()
    with TemporaryDirectory(prefix="antara_", dir=DATA_TAHAP_07) as temp:
        perantara = Path(temp)
        for urutan, baris in enumerate(bagian, 1):
            with (perantara / f"part-{urutan:03d}.jsonl").open("w", encoding="utf-8", newline="\n") as stream:
                for item in baris:
                    stream.write(json.dumps(item, ensure_ascii=False, allow_nan=False) + "\n")
        java = Path(os.environ["JAVA_HOME"]) / "bin" / ("java.exe" if sys.platform == "win32" else "java")
        classpath = Path(pyspark.__file__).parent / "jars" / "*"
        subprocess.run([
            str(java), "-cp", str(classpath), str(PROYEK / "src" / "TulisParquetLokal.java"),
            str(perantara), str(folder / "parquet"),
        ], cwd=PROYEK, check=True, timeout=BATAS_PROSES_DETIK)
    return {"csv": round(durasi_csv, 6), "parquet": round(perf_counter() - mulai, 6)}


def codec_parquet(spark, folder):
    jvm = spark.sparkContext._jvm
    hadoop = spark.sparkContext._jsc.hadoopConfiguration()
    codecs = set()
    for path in berkas_format(folder, "parquet"):
        input_file = jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
            jvm.org.apache.hadoop.fs.Path(path.as_uri()), hadoop,
        )
        reader = jvm.org.apache.parquet.hadoop.ParquetFileReader.open(input_file)
        try:
            codecs.update(
                column.getCodec().name()
                for group in reader.getFooter().getBlocks()
                for column in group.getColumns()
            )
        finally:
            reader.close()
    return codecs


def siapkan_format(lingkup):
    tujuan = DATA_TAHAP_07 / lingkup
    if tujuan.exists():
        metadata = json.loads((tujuan / "penyiapan.json").read_text(encoding="utf-8"))
        for nama in FORMAT:
            if statistik_berkas(tujuan, nama) != metadata["format"][nama]["berkas"]:
                raise ValueError(f"Berkas {lingkup}/{nama} berbeda dari penyiapan yang terverifikasi.")
        return metadata

    with TemporaryDirectory(prefix=f"siapkan_{lingkup}_", dir=DATA_TAHAP_07) as temp:
        folder = Path(temp) / "format"
        folder.mkdir()
        if lingkup == "kecil":
            sampel = Path(temp) / "sampel_1000.jsonl"
            potongan = PROYEK / "data" / "raw" / "openfoodfacts_001.jsonl"
            with potongan.open("rb") as sumber, sampel.open("wb") as tujuan_sampel:
                tujuan_sampel.writelines(islice(sumber, 1000))
            berkas = [sampel]
            byte_sumber = sampel.stat().st_size
        else:
            berkas, byte_sumber = input_skenario(6)

        spark = mulai_spark(f"Open Food Facts Tahap 07 - Siapkan {lingkup}", thread=4)
        try:
            mulai = perf_counter()
            data = bentuk_data_analisis(klasifikasikan_produk(profil_produk(baca_produk(spark, berkas))))
            baris = [tuple(row) for row in data.orderBy(*KOLOM).collect()]
            durasi_filter = perf_counter() - mulai
            if len(baris) < JUMLAH_BAGIAN:
                raise RuntimeError(f"Baris valid pada uji {lingkup} terlalu sedikit.")

            referensi = ringkasan_manual(baris)
            if lingkup == "penuh":
                benchmark = next(
                    row for row in baca_csv(HASIL / "tahap_06b_benchmark.csv")
                    if row["skenario_gb"] == "6" and row["status"] == "berhasil"
                )
                if not agregasi_sama(benchmark["agregasi_json"], json.dumps(referensi)):
                    raise RuntimeError("Data yang akan ditulis menghasilkan agregasi berbeda dari Tahap 06B.")

            bagian = [baris[index::JUMLAH_BAGIAN] for index in range(JUMLAH_BAGIAN)]
            durasi_tulis = tulis_format(folder, bagian)
            if codec_parquet(spark, folder) != {"UNCOMPRESSED"}:
                raise RuntimeError("Metadata Parquet menunjukkan kompresi aktif.")

            ukuran_format = {}
            for nama in FORMAT:
                dibaca = baca_format(spark, folder, nama)
                if Counter(tuple(row) for row in dibaca.collect()) != Counter(baris):
                    raise RuntimeError(f"Isi {nama} pada uji {lingkup} berbeda dari baris sumber.")
                agregat = [row.asDict() for row in agregasi_gula(dibaca).orderBy("kategori").collect()]
                if not agregasi_sama(json.dumps(referensi), json.dumps(agregat)):
                    raise RuntimeError(f"Hasil agregasi {nama} pada uji {lingkup} berbeda dari referensi.")
                daftar = statistik_berkas(folder, nama)
                ukuran_format[nama] = {
                    "jumlah_baris": len(baris),
                    "ukuran_byte": sum(item["byte"] for item in daftar),
                    "durasi_konversi_detik": durasi_tulis[nama],
                    "berkas": daftar,
                }

            metadata = {
                "sumber": "1.000 baris pertama potongan 001" if lingkup == "kecil" else "manifest input 6 GB Tahap 03",
                "byte_sumber_jsonl": byte_sumber,
                "setelah_penyaringan": True,
                "isi_kedua_format_identik": True,
                "jumlah_baris_valid": len(baris),
                "kolom_dan_tipe": list(zip(KOLOM, TIPE_KOLOM)),
                "codec_parquet": "UNCOMPRESSED",
                "kompresi_csv": "none",
                "jumlah_berkas_per_format": JUMLAH_BAGIAN,
                "durasi_penyaringan_detik": round(durasi_filter, 6),
                "agregasi_referensi": referensi,
                "format": ukuran_format,
            }
            (folder / "penyiapan.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
        finally:
            spark.stop()
        folder.rename(tujuan)
    return metadata


def pekerja_uji(nama, file_hasil):
    folder = DATA_TAHAP_07 / "penuh"
    spark = mulai_spark(f"Open Food Facts Tahap 07 - Baca {nama}", thread=4)
    try:
        spark.conf.set("spark.sql.files.maxPartitionBytes", str(BATAS_PARTISI_BYTE))
        spark.range(1, numPartitions=1).count()
        mulai = perf_counter()
        data = baca_format(spark, folder, nama)
        hasil = [row.asDict() for row in agregasi_gula(data).orderBy("kategori").collect()]
        durasi = perf_counter() - mulai
        metrik = {
            "master": spark.sparkContext.master,
            "durasi_detik": round(durasi, 9),
            "partisi_input": data.rdd.getNumPartitions(),
            "pid_python": os.getpid(),
            "id_aplikasi": spark.sparkContext.applicationId,
            "agregasi_json": json.dumps(hasil, ensure_ascii=False),
        }
    finally:
        spark.stop()
    file_hasil.write_text(json.dumps(metrik), encoding="utf-8")


def simpan_csv(path, catatan):
    with NamedTemporaryFile(mode="w", dir=path.parent, encoding="utf-8", newline="", delete=False) as stream:
        sementara = Path(stream.name)
        writer = csv.DictWriter(stream, fieldnames=catatan[0].keys())
        writer.writeheader()
        writer.writerows(catatan)
    try:
        sementara.replace(path)
    finally:
        sementara.unlink(missing_ok=True)


def jalankan_uji_format(metadata):
    path_log = HASIL / "tahap_07_percobaan.csv"
    catatan = baca_csv(path_log) if path_log.exists() else []
    jadwal = [(putaran, urutan, nama) for putaran, pasangan in enumerate(URUTAN_UJI, 1)
              for urutan, nama in enumerate(pasangan, 1)]
    if [(int(row["putaran"]), int(row["urutan"]), row["format"]) for row in catatan] != jadwal[:len(catatan)]:
        raise RuntimeError("Urutan catatan yang ada berbeda dari jadwal Tahap 07.")

    referensi = json.dumps(metadata["agregasi_referensi"])
    for putaran, urutan, nama in jadwal[len(catatan):]:
        print(f"Mulai uji {len(catatan) + 1}/8: putaran {putaran}, {nama.upper()}", flush=True)
        with TemporaryDirectory(prefix="ukur_", dir=DATA_TAHAP_07) as temp:
            file_hasil = Path(temp) / "hasil.json"
            log = DATA_TAHAP_07 / f"putaran_{putaran}_{nama}.log"
            with log.open("w", encoding="utf-8") as stream:
                try:
                    subprocess.run(
                        [sys.executable, "-u", "-m", "src.bandingkan_format", "--pekerja", nama, str(file_hasil)],
                        cwd=PROYEK, stdout=stream, stderr=subprocess.STDOUT,
                        timeout=BATAS_PROSES_DETIK, check=True,
                    )
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
                    raise RuntimeError(f"Uji {nama} putaran {putaran} gagal. Lihat {log}.") from error
            hasil = json.loads(file_hasil.read_text(encoding="utf-8"))
        if hasil["master"] != "local[4]" or not agregasi_sama(referensi, hasil["agregasi_json"]):
            raise RuntimeError(f"Master atau hasil agregasi {nama} berbeda dari referensi.")
        jumlah_baris = metadata["format"][nama]["jumlah_baris"]
        ukuran_byte = metadata["format"][nama]["ukuran_byte"]
        catatan.append({
            "putaran": putaran, "urutan": urutan, "format": nama, "thread": 4,
            "jumlah_baris": jumlah_baris, "ukuran_byte": ukuran_byte, **hasil,
            "log_proses": log.relative_to(PROYEK).as_posix(),
        })
        simpan_csv(path_log, catatan)
        print(f"Hasil cocok, durasi {hasil['durasi_detik']:.6f} detik.", flush=True)

    ringkasan = []
    for nama in FORMAT:
        percobaan = [row for row in catatan if row["format"] == nama]
        if len(percobaan) != 4 or any(
            row["master"] != "local[4]"
            or int(row["jumlah_baris"]) != metadata["format"][nama]["jumlah_baris"]
            or int(row["ukuran_byte"]) != metadata["format"][nama]["ukuran_byte"]
            or int(row["partisi_input"]) != JUMLAH_BAGIAN
            or not agregasi_sama(referensi, row["agregasi_json"])
            for row in percobaan
        ):
            raise RuntimeError(f"Empat percobaan {nama} belum memenuhi protokol.")
        ringkasan.append({
            "format": nama,
            "jumlah_percobaan": len(percobaan),
            "jumlah_baris": metadata["format"][nama]["jumlah_baris"],
            "ukuran_byte": metadata["format"][nama]["ukuran_byte"],
            "median_detik": round(median(float(row["durasi_detik"]) for row in percobaan), 9),
        })
    simpan_csv(HASIL / "tahap_07_ringkasan.csv", ringkasan)
    print("Tahap 07 lulus. Ukuran dan median tercatat di hasil/tahap_07_ringkasan.csv.", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Bandingkan CSV dan Parquet dari data hasil penyaringan.")
    parser.add_argument("--uji-kecil", action="store_true")
    parser.add_argument("--pekerja", nargs=2, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.pekerja:
        nama, file_hasil = args.pekerja
        pekerja_uji(nama, Path(file_hasil))
        return

    with satu_benchmark():
        DATA_TAHAP_07.mkdir(parents=True, exist_ok=True)
        HASIL.mkdir(parents=True, exist_ok=True)
        kecil = siapkan_format("kecil")
        print(f"Uji kecil cocok pada kedua format: {kecil['jumlah_baris_valid']} baris valid.", flush=True)
        if args.uji_kecil:
            return

        penuh = siapkan_format("penuh")
        bukti = {
            "waktu": datetime.now().astimezone().isoformat(timespec="seconds"),
            "uji_kecil": kecil,
            "uji_penuh": penuh,
            "thread": 4,
            "urutan_per_putaran": URUTAN_UJI,
            "batas_partisi_byte": BATAS_PARTISI_BYTE,
            "pemanasan": "Spark range(1).count() sebelum timer, cache sistem operasi alami",
            "interval_pengukuran": "Dari pembacaan format sampai hasil agregasi terkumpul",
            "penulis": "Python csv dan Apache Parquet Java dengan output file lokal",
        }
        (HASIL / "tahap_07_penyiapan.json").write_text(json.dumps(bukti, indent=2) + "\n", encoding="utf-8")
        print(f"Kedua format penuh identik: {penuh['jumlah_baris_valid']} baris valid.", flush=True)
        jalankan_uji_format(penuh)


if __name__ == "__main__":
    main()
