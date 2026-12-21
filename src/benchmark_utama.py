import argparse
from contextlib import contextmanager
import csv
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import sys
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Event, Thread
from time import perf_counter
from urllib.parse import urlsplit
from urllib.request import url2pathname

import psutil
import pyspark

from src.lingkungan_benchmark import KONFIGURASI, PROYEK, SEMENTARA, baca_produk, mulai_spark
from src.siapkan_analisis import agregasi_gula, bentuk_data_analisis, klasifikasikan_produk, profil_produk


UKURAN = {1: 4, 3: 12, 6: 24}
URUTAN_THREAD = ((1, 2, 4), (2, 4, 1), (4, 1, 2))
INTERVAL_RAM_DETIK = 0.2
BATAS_PROSES_DETIK = 480
KOLOM_LOG = (
    "skenario_gb", "input_byte", "pengulangan", "urutan_thread", "thread", "master",
    "upaya", "status", "mulai", "cache_os", "durasi_detik", "ram_awal_byte",
    "ram_minimum_byte", "partisi_input", "pid_python", "pid_jvm", "id_aplikasi",
    "agregasi_json", "pesan_gagal", "log_proses",
)


def baca_csv(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def input_skenario(ukuran_gb):
    manifest = PROYEK / "data" / "manifest" / f"input_{ukuran_gb}gb.csv"
    folder_raw = (PROYEK / "data" / "raw").resolve()
    baris = baca_csv(manifest)
    if [int(item["urutan"]) for item in baris] != list(range(1, UKURAN[ukuran_gb] + 1)):
        raise ValueError(f"Urutan atau jumlah potongan di {manifest.name} tidak sesuai.")

    berkas = []
    total = 0
    for item in baris:
        path = (PROYEK / item["file"]).resolve()
        if path.parent != folder_raw or path in berkas:
            raise ValueError(f"Berkas manifest tidak sesuai: {item['file']}.")
        ukuran = path.stat().st_size
        if ukuran != int(item["ukuran_byte"]):
            raise ValueError(f"Ukuran aktual {path.name} berubah dibanding manifest.")
        berkas.append(path)
        total += ukuran
    return berkas, total


def pengukuran(spark, berkas):
    selesai = Event()
    ram = [psutil.virtual_memory().available]

    def pantau_ram():
        while not selesai.wait(INTERVAL_RAM_DETIK):
            ram.append(psutil.virtual_memory().available)

    pemantau = Thread(target=pantau_ram, daemon=True)
    pemantau.start()
    try:
        mulai = perf_counter()
        produk = baca_produk(spark, berkas)
        data = bentuk_data_analisis(klasifikasikan_produk(profil_produk(produk)))
        ringkasan = agregasi_gula(data).orderBy("kategori").collect()
        durasi = perf_counter() - mulai
    finally:
        ram.append(psutil.virtual_memory().available)
        selesai.set()
        pemantau.join()

    dibaca = {Path(url2pathname(urlsplit(uri).path)).resolve() for uri in produk.inputFiles()}
    if dibaca != set(berkas) or not ringkasan:
        raise RuntimeError("Berkas yang dibaca Spark berbeda dari manifest atau hasil agregasi kosong.")

    return {
        "durasi_detik": round(durasi, 6),
        "ram_awal_byte": ram[0],
        "ram_minimum_byte": min(ram),
        "partisi_input": produk.rdd.getNumPartitions(),
        "agregasi_json": json.dumps([row.asDict() for row in ringkasan], ensure_ascii=False),
    }


def jalankan_pekerja(ukuran_gb, thread, tujuan):
    berkas, ukuran_byte = input_skenario(ukuran_gb)
    spark = mulai_spark(f"Open Food Facts Tahap 06B {ukuran_gb}GB-{thread}T", thread)
    try:
        konteks = spark.sparkContext
        spark.range(1, numPartitions=1).count()
        hasil = pengukuran(spark, berkas)
        hasil.update({
            "input_byte": ukuran_byte,
            "master": konteks.master,
            "pid_python": os.getpid(),
            "pid_jvm": konteks._jvm.java.lang.ProcessHandle.current().pid(),
            "id_aplikasi": konteks.applicationId,
        })
    finally:
        spark.stop()
    tujuan.write_text(json.dumps(hasil), encoding="utf-8")


def agregasi_sama(referensi, hasil):
    awal = json.loads(referensi)
    kini = json.loads(hasil)
    return len(awal) == len(kini) and all(
        a["kategori"] == b["kategori"]
        and a["jumlah_produk_valid"] == b["jumlah_produk_valid"]
        and math.isclose(a["rata_rata_gula_100g"], b["rata_rata_gula_100g"], rel_tol=1e-10, abs_tol=1e-9)
        for a, b in zip(awal, kini)
    )


def simpan_log(path, catatan):
    with NamedTemporaryFile(mode="w", dir=path.parent, encoding="utf-8", newline="", delete=False) as stream:
        sementara = Path(stream.name)
        writer = csv.DictWriter(stream, fieldnames=KOLOM_LOG)
        writer.writeheader()
        writer.writerows(catatan)
    try:
        sementara.replace(path)
    finally:
        sementara.unlink(missing_ok=True)


def simpan_protokol(folder_hasil):
    input_rencana = {}
    semua_berkas = []
    for ukuran in UKURAN:
        berkas, ukuran_byte = input_skenario(ukuran)
        if berkas[:len(semua_berkas)] != semua_berkas:
            raise ValueError("Skenario besar harus memuat semua potongan skenario sebelumnya.")
        semua_berkas = berkas
        input_rencana[str(ukuran)] = {"input_byte": ukuran_byte, "jumlah_file": len(berkas)}
    if input_rencana["6"]["input_byte"] <= 5_000_000_000:
        raise ValueError("Skenario terbesar harus melebihi 5.000.000.000 byte.")

    protokol = {
        "model_pemrosesan": "paralelisme lokal pada satu laptop",
        "sistem_operasi": platform.platform(),
        "prosesor_logis": psutil.cpu_count(),
        "ram_total_byte": psutil.virtual_memory().total,
        "drive_input": PROYEK.drive,
        "python": platform.python_version(),
        "pyspark": pyspark.__version__,
        "konfigurasi_spark": {**KONFIGURASI, "spark.ui.enabled": "false"},
        "input": input_rencana,
        "urutan_thread_per_ukuran": URUTAN_THREAD,
        "pemanasan": "Spark range(1) satu partisi di luar timer dan tanpa membaca file input",
        "cache_os": "Cache sistem operasi alami pada laptop. Akses terdahulu dan urutan pengulangan dicatat.",
        "durasi": "Dari sebelum pembacaan JSONL sampai collect tabel agregasi yang sudah difilter dan diurutkan",
        "interval_ram_detik": INTERVAL_RAM_DETIK,
        "batas_proses_detik": BATAS_PROSES_DETIK,
        "sha256_kode_pengolahan": hashlib.sha256(
            Path(__file__).with_name("siapkan_analisis.py").read_text(encoding="utf-8").encode()
        ).hexdigest(),
    }
    path = folder_hasil / "tahap_06b_protokol.json"
    isi = json.dumps(protokol, ensure_ascii=False, indent=2) + "\n"
    if path.exists() and path.read_text(encoding="utf-8") != isi:
        raise ValueError("Protokol berubah. Gunakan direktori hasil baru untuk rangkaian yang sebanding.")
    path.write_text(isi, encoding="utf-8")
    return input_rencana


@contextmanager
def satu_benchmark():
    SEMENTARA.mkdir(parents=True, exist_ok=True)
    kunci = SEMENTARA / "benchmark_utama.lock"
    with kunci.open("x", encoding="utf-8") as stream:
        stream.write(str(os.getpid()))
    try:
        yield
    finally:
        kunci.unlink(missing_ok=True)


def satu_percobaan(ukuran, thread, log):
    with TemporaryDirectory(prefix="percobaan_", dir=SEMENTARA) as folder:
        hasil = Path(folder) / "hasil.json"
        with log.open("w", encoding="utf-8") as stream:
            proses = subprocess.run(
                [sys.executable, "-u", "-m", "src.benchmark_utama", "--pekerja", str(ukuran), str(thread), str(hasil)],
                cwd=PROYEK,
                stdout=stream,
                stderr=subprocess.STDOUT,
                timeout=BATAS_PROSES_DETIK,
            )
        if proses.returncode != 0 or not hasil.is_file():
            pesan = log.read_text(encoding="utf-8", errors="replace").strip().splitlines()
            detail = next((line for line in reversed(pesan) if "Exception" in line or "Error:" in line), "")
            raise RuntimeError(f"Proses keluar dengan kode {proses.returncode}. {detail}".strip())
        metrik = json.loads(hasil.read_text(encoding="utf-8"))
        try:
            psutil.Process(metrik["pid_jvm"]).wait(timeout=15)
        except psutil.NoSuchProcess:
            pass
        return metrik


def jalankan_benchmark(folder_hasil):
    demo = json.loads((folder_hasil / "tahap_06a_cache.json").read_text(encoding="utf-8"))
    if demo.get("sesi_demo_ditutup") is not True:
        raise RuntimeError("Catatan penutupan sesi demo Tahap 06A belum tersedia.")
    input_rencana = simpan_protokol(folder_hasil)
    log_csv = folder_hasil / "tahap_06b_benchmark.csv"
    catatan = baca_csv(log_csv) if log_csv.exists() else []
    folder_log = SEMENTARA / "log"
    folder_log.mkdir(parents=True, exist_ok=True)

    for ukuran in UKURAN:
        for pengulangan, jadwal in enumerate(URUTAN_THREAD, start=1):
            for posisi, thread in enumerate(jadwal, start=1):
                sebelumnya = [
                    baris for baris in catatan
                    if (int(baris["skenario_gb"]), int(baris["pengulangan"]), int(baris["thread"]))
                    == (ukuran, pengulangan, thread)
                ]
                if any(baris["status"] == "berhasil" for baris in sebelumnya):
                    continue
                referensi = next((
                    baris for baris in catatan
                    if int(baris["skenario_gb"]) == ukuran and baris["status"] == "berhasil"
                ), None)

                for upaya in range(len(sebelumnya) + 1, len(sebelumnya) + 3):
                    log = folder_log / f"{ukuran}gb_r{pengulangan}_t{thread}_a{upaya}.log"
                    akses = sum(int(baris["skenario_gb"]) == ukuran for baris in catatan) + 1
                    entri = {
                        "skenario_gb": ukuran,
                        "input_byte": input_rencana[str(ukuran)]["input_byte"],
                        "pengulangan": pengulangan,
                        "urutan_thread": posisi,
                        "thread": thread,
                        "master": f"local[{thread}]",
                        "upaya": upaya,
                        "mulai": datetime.now().astimezone().isoformat(timespec="seconds"),
                        "cache_os": f"alami, akses benchmark ke-{akses} pada ukuran ini",
                        "log_proses": log.relative_to(PROYEK).as_posix(),
                    }
                    print(f"Mulai {ukuran} GB, ronde {pengulangan}, {thread} thread, upaya {upaya}", flush=True)
                    lewat_batas = False
                    try:
                        metrik = satu_percobaan(ukuran, thread, log)
                        if entri["input_byte"] != metrik["input_byte"] or entri["master"] != metrik["master"]:
                            raise RuntimeError("Byte input atau master proses berbeda dari rencana.")
                        entri.update(metrik)
                        if referensi and (
                            int(referensi["partisi_input"]) != metrik["partisi_input"]
                            or not agregasi_sama(referensi["agregasi_json"], metrik["agregasi_json"])
                        ):
                            raise RuntimeError("Partisi input atau hasil agregasi berbeda dari referensi ukuran ini.")
                        entri["status"] = "berhasil"
                        print(f"Berhasil dalam {metrik['durasi_detik']:.3f} detik.", flush=True)
                    except (RuntimeError, subprocess.TimeoutExpired, psutil.TimeoutExpired) as error:
                        entri["status"] = "gagal"
                        entri["pesan_gagal"] = str(error)
                        lewat_batas = isinstance(error, (subprocess.TimeoutExpired, psutil.TimeoutExpired))
                        print(f"Gagal: {error}", flush=True)

                    catatan.append(entri)
                    simpan_log(log_csv, catatan)
                    if entri["status"] == "berhasil":
                        break
                    if lewat_batas:
                        raise RuntimeError(f"Periksa proses yang melewati batas waktu: {log}")
                else:
                    raise RuntimeError(f"Percobaan gagal dua kali dalam kondisi yang sama. Periksa {log}.")

    berhasil = [baris for baris in catatan if baris["status"] == "berhasil"]
    kunci_hasil = {(int(b["skenario_gb"]), int(b["pengulangan"]), int(b["thread"])) for b in berhasil}
    if len(berhasil) != len(kunci_hasil) or len(kunci_hasil) != 27:
        raise RuntimeError("Log belum memiliki 27 kombinasi percobaan berhasil yang unik.")
    print(f"Tahap 06B lulus. {len(berhasil)} percobaan berhasil tercatat di {log_csv}.")


def main():
    parser = argparse.ArgumentParser(description="Jalankan benchmark utama Open Food Facts.")
    parser.add_argument("--hasil", type=Path, default=PROYEK / "hasil")
    parser.add_argument("--pekerja", nargs=3, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.pekerja:
        ukuran, thread, tujuan = args.pekerja
        jalankan_pekerja(int(ukuran), int(thread), Path(tujuan))
    else:
        with satu_benchmark():
            jalankan_benchmark(args.hasil)


if __name__ == "__main__":
    main()
