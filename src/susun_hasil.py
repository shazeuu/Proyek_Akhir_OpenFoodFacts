from collections import defaultdict
import math
from statistics import median

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure

from src.benchmark_utama import agregasi_sama, baca_csv


def ringkas_benchmark(folder_hasil, manifest_skenario):
    ukuran = {int(row["target_gb"]): int(row["ukuran_aktual_byte"]) for row in baca_csv(manifest_skenario)}
    grup = defaultdict(list)
    for row in baca_csv(folder_hasil / "tahap_06b_benchmark.csv"):
        if row["status"] == "berhasil":
            grup[int(row["skenario_gb"]), int(row["thread"])].append(row)

    kombinasi = {(gb, thread) for gb in (1, 3, 6) for thread in (1, 2, 4)}
    if grup.keys() != kombinasi or ukuran.keys() != {1, 3, 6}:
        raise ValueError("Tahap 06B harus berisi sembilan kombinasi ukuran dan thread.")

    ringkasan = []
    for gb, thread in sorted(kombinasi):
        ulangan = grup[gb, thread]
        if len(ulangan) != 3 or {int(row["pengulangan"]) for row in ulangan} != {1, 2, 3}:
            raise ValueError(f"Pengulangan tidak lengkap untuk {gb} GB dan {thread} thread.")
        bagian = {int(row["partisi_input"]) for n in (1, 2, 4) for row in grup[gb, n]}
        if len(bagian) != 1 or any(int(row["input_byte"]) != ukuran[gb] for row in ulangan):
            raise ValueError(f"Ukuran input atau jumlah partisi tidak konsisten pada {gb} GB.")
        durasi = [float(row["durasi_detik"]) for row in ulangan]
        ram = [int(row["ram_minimum_byte"]) for row in ulangan]
        if any(not math.isfinite(det) or det <= 0 for det in durasi) or min(ram) <= 0:
            raise ValueError(f"Durasi atau RAM tidak valid untuk {gb} GB dan {thread} thread.")

        median_detik = median(durasi)
        acuan = median(float(row["durasi_detik"]) for row in grup[gb, 1])
        ringkasan.append({
            "skenario_gb": gb,
            "input_byte": ukuran[gb],
            "thread": thread,
            "median_detik": median_detik,
            "ram_tersedia_terendah_byte": min(ram),
            "percepatan_vs_1_thread": acuan / median_detik,
            "partisi_input": bagian.pop(),
        })
    return ringkasan


def periksa_perbandingan_format(folder_hasil):
    log = baca_csv(folder_hasil / "tahap_07_percobaan.csv")
    ringkasan = baca_csv(folder_hasil / "tahap_07_ringkasan.csv")
    format_diuji = {"csv", "parquet"}
    if len(log) != 8 or len(ringkasan) != 2 or {row["format"] for row in ringkasan} != format_diuji:
        raise ValueError("Tahap 07 harus berisi delapan percobaan dan dua baris ringkasan.")

    acuan = log[0]["agregasi_json"]
    for item in ringkasan:
        nama_format = item["format"]
        catatan = [row for row in log if row["format"] == nama_format]
        if len(catatan) != int(item["jumlah_percobaan"]) or len(catatan) != 4:
            raise ValueError(f"Jumlah percobaan {nama_format} tidak cocok.")
        median_log = median(float(row["durasi_detik"]) for row in catatan)
        if not math.isclose(median_log, float(item["median_detik"]), abs_tol=1e-9):
            raise ValueError(f"Median {nama_format} tidak cocok dengan durasi di log.")
        for row in catatan:
            if (
                row["master"] != "local[4]"
                or int(row["jumlah_baris"]) != int(item["jumlah_baris"])
                or int(row["ukuran_byte"]) != int(item["ukuran_byte"])
                or not agregasi_sama(acuan, row["agregasi_json"])
            ):
                raise ValueError(f"Ukuran, jumlah baris, atau agregasi {nama_format} tidak cocok.")
    if len({int(item["jumlah_baris"]) for item in ringkasan}) != 1:
        raise ValueError("CSV dan Parquet harus memuat jumlah baris yang sama.")
    return ringkasan


def simpan_grafik_median(ringkasan, tujuan):
    fig = Figure(figsize=(8.4, 4.9), facecolor="white", layout="constrained")
    FigureCanvasAgg(fig)
    ax = fig.subplots()
    gaya = ((1, "#176B91", "o", "-"), (3, "#A75215", "s", "--"), (6, "#29775B", "^", "-."))
    for gb, warna, tanda, garis in gaya:
        data = sorted((row for row in ringkasan if row["skenario_gb"] == gb), key=lambda row: row["thread"])
        ax.plot(
            [row["thread"] for row in data],
            [row["median_detik"] for row in data],
            color=warna, marker=tanda, linestyle=garis, linewidth=2.1, markersize=6.5,
            label=f"Sekitar {gb} GB",
        )

    ax.set_title("Median waktu benchmark Spark lokal", loc="left", fontsize=16, fontweight="bold", pad=12)
    ax.set_xlabel("Jumlah thread")
    ax.set_ylabel("Median durasi (detik)")
    ax.set_xticks([1, 2, 4])
    ax.set_ylim(bottom=0)
    ax.set_axisbelow(True)
    ax.grid(axis="y", color="#D8E0E5", linewidth=0.7)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(title="Ukuran input", loc="upper right", frameon=False)
    fig.supxlabel("Sumber data adalah log Tahap 06B. Setiap titik merangkum tiga pengulangan.",
                  fontsize=9, color="#42545D", x=0.02, ha="left")
    fig.savefig(tujuan, dpi=300, facecolor="white")
